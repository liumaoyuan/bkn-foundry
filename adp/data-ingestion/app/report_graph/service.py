from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from hashlib import sha256
import json
import logging
import os
import re
import time
from pathlib import Path
from threading import BoundedSemaphore
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlalchemy import delete, func, select
from sqlalchemy.orm import Session

from ..models import utc_now
from ..config import REPORT_GRAPH_EXTRACTION_WORKERS_TOTAL
from ..runtime_metrics import increment, observe_ms, observe_throughput
from ..storage import storage
from ..upload_names import safe_upload_filename
from .alignment import (
    EntityReranker,
    align_entity,
    align_event,
    align_relation,
    clear_alignment_cache,
    ensure_alias,
)
from .adapter_rules import compile_adapter_rule_metadata
from .cache import (
    CHUNK_CACHE,
    DOCUMENT_CACHE,
    EXTRACTION_CACHE,
    TEMPORAL_CACHE,
)
from .document import (
    MAX_REPORT_CHUNKS,
    REPORT_PARSER_VERSION,
    ParsedDocument,
    ReportParseError,
    parse_report_file,
    report_parser_cache_key,
    segment_document,
)
from .deterministic import IMAGE_SUFFIXES, build_deterministic_bundle
from .extractor import (
    ExtractionBundle,
    RuleBasedExtractor,
    StructuredModelExtractor,
    StructuredModelRunner,
    _canonicalize_bundle,
    _find_time_text,
    apply_structured_rule_pack,
    combine_model_and_rules,
)
from .graph_projection import (
    alias_projection_payload,
    assertion_projection_payload,
    chunk_projection_payload,
    current_projection_version,
    entity_projection_payload,
    evidence_projection_payload,
    outbox_event,
    report_projection_payload,
    time_point_projection_payload,
)
from .lexicon import (
    DEFAULT_LEXICON_VERSION,
    LexiconTerm,
    active_terms,
    is_derived_state_predicate,
    resolve_predicate,
    seed_default_lexicon,
)
from .models import (
    Assertion,
    AssertionEvidence,
    AssertionRelationMention,
    AssertionRole,
    Entity,
    EntityAlias,
    EntityMention,
    EntityMentionEvidence,
    Evidence,
    ExtractionRuleProfile,
    ExtractionRun,
    FactRevision,
    GraphOutbox,
    LexiconVersion,
    ModelVersion,
    OntologyVersion,
    PipelineVersion,
    Predicate,
    PromptVersion,
    RelationMention,
    RelationMentionEvidence,
    Report,
    ReportChunk,
    ReportEvent,
    ReportVersion,
)
from .schemas import ReportIngestOptions
from .repository import record_graph_ingest_version
from ..query_safety import ordered_models
from .security import Viewer, audit, initial_acl
from .rules import compile_rule_metadata, execution_plan_for_metadata
from .revisions import record_fact_revision
from .review_policy import identity_signature
from .temporal_coalescing import (
    coalesce_graph_assertions,
    resolve_current_assertion,
)
from .temporal import parse_temporal_expression
from .template import PIPELINE_VERSION
from .validation import validate_bundle, validate_chunks
from .warning_policy import report_status_for_warnings


REPORT_PIPE_CODE = "report_graph_standard"
logger = logging.getLogger(__name__)
ATTRIBUTE_EVIDENCE_PER_ATTRIBUTE_LIMIT = 20
EXTRACTION_WORKERS = max(
    1,
    min(16, int(os.getenv("REPORT_GRAPH_EXTRACTION_WORKERS", "4"))),
)
_EXTRACTION_SLOTS = BoundedSemaphore(REPORT_GRAPH_EXTRACTION_WORKERS_TOTAL)
EXTRACTION_BATCH_SIZE = max(
    1,
    min(
        256,
        int(os.getenv("REPORT_GRAPH_EXTRACTION_BATCH_SIZE", "32")),
    ),
)


@dataclass(frozen=True)
class ReportRunResult:
    report: Report
    run: ExtractionRun
    reused: bool
    counts: dict[str, int]


class ExtractionCancelled(RuntimeError):
    pass


def _cancellation_requested(db: Session, run: ExtractionRun) -> bool:
    row = db.execute(
        select(ExtractionRun.status, ExtractionRun.stage_status).where(
            ExtractionRun.id == run.id
        )
    ).first()
    if row is None:
        return False
    stored_status, stored_metadata = row
    metadata = (stored_metadata or {}).get("cancellation") or {}
    return stored_status == "cancelling" or bool(metadata.get("requested"))


def _raise_if_cancelled(db: Session, run: ExtractionRun) -> None:
    if _cancellation_requested(db, run):
        raise ExtractionCancelled("抽取已按请求取消")


def repair_informational_report_statuses(db: Session) -> int:
    repaired = repair_spurious_chunk_limit_warnings(db)
    repaired += repair_spurious_ocr_success_warnings(db)
    runs = db.scalars(
        select(ExtractionRun).where(ExtractionRun.status == "success_with_warnings")
    ).all()
    for run in runs:
        if report_status_for_warnings(run.warnings or []) == "success":
            run.status = "success"
            repaired += 1
    reports = db.scalars(select(Report).where(Report.parse_status == "warning")).all()
    for report in reports:
        run_rows = ordered_models(
            db,
            select(ExtractionRun).where(ExtractionRun.report_id == report.id),
            model=ExtractionRun,
            order_by=(
                ExtractionRun.created_at.desc(),
                ExtractionRun.id.desc(),
            ),
            limit=1,
        )
        run = run_rows[0] if run_rows else None
        if run is None:
            continue
        if report_status_for_warnings(run.warnings or []) == "success":
            report.parse_status = "success"
            repaired += 1
    if repaired:
        db.commit()
    return repaired


def repair_spurious_chunk_limit_warnings(db: Session) -> int:
    repaired = 0
    runs = db.scalars(select(ExtractionRun)).all()
    for run in runs:
        warnings = list(run.warnings or [])
        if not any(
            isinstance(item, dict) and item.get("code") == "chunk_limit"
            for item in warnings
        ):
            continue
        stage_status = dict(run.stage_status or {})
        segment_stage = dict(stage_status.get("segment") or {})
        max_chunks = max(
            1,
            int(segment_stage.get("max_chunks") or MAX_REPORT_CHUNKS),
        )
        chunk_count = int(
            db.scalar(
                select(func.count(ReportChunk.id)).where(
                    ReportChunk.extraction_run_id == run.id
                )
            )
            or 0
        )
        if chunk_count >= max_chunks:
            continue
        filtered = [
            item
            for item in warnings
            if not (isinstance(item, dict) and item.get("code") == "chunk_limit")
        ]
        run.warnings = filtered
        segment_stage["truncated"] = False
        segment_stage["warnings"] = [
            item
            for item in list(segment_stage.get("warnings") or [])
            if not (isinstance(item, dict) and item.get("code") == "chunk_limit")
        ]
        stage_status["segment"] = segment_stage
        run.stage_status = stage_status
        if report_status_for_warnings(filtered) == "success":
            run.status = "success"
        repaired += 1
    return repaired


def repair_spurious_ocr_success_warnings(db: Session) -> int:
    repaired = 0
    success_prefix = "PDF 无文本层页面已通过 OCR 识别："
    versions = db.scalars(select(ReportVersion)).all()
    for version in versions:
        warnings = list(version.parse_warnings or [])
        filtered = [
            item
            for item in warnings
            if not (
                isinstance(item, dict)
                and item.get("code") == "pdf_ocr"
                and str(item.get("message") or "").startswith(success_prefix)
            )
        ]
        if len(filtered) != len(warnings):
            version.parse_warnings = filtered
            repaired += 1
    runs = db.scalars(select(ExtractionRun)).all()
    for run in runs:
        warnings = list(run.warnings or [])
        filtered = [
            item
            for item in warnings
            if not (
                isinstance(item, dict)
                and item.get("code") == "pdf_ocr"
                and str(item.get("message") or "").startswith(success_prefix)
            )
        ]
        if len(filtered) == len(warnings):
            continue
        run.warnings = filtered
        stage_status = dict(run.stage_status or {})
        validate_stage = dict(stage_status.get("validate") or {})
        validate_stage["warnings"] = [
            item
            for item in list(validate_stage.get("warnings") or [])
            if not (
                isinstance(item, dict)
                and item.get("code") == "pdf_ocr"
                and str(item.get("message") or "").startswith(success_prefix)
            )
        ]
        stage_status["validate"] = validate_stage
        run.stage_status = stage_status
        if report_status_for_warnings(filtered) == "success":
            run.status = "success"
        repaired += 1
    return repaired


def repair_legacy_iso_range_assertion_times(db: Session) -> int:
    """Repair assertions saved by the legacy ISO datetime-range parser.

    The old parser treated the hyphens inside an ISO date as a date-range
    separator. This rewrites only rows that carry an ISO ``T`` timestamp and
    were classified by that buggy path, then re-parses their original text.
    The operation is idempotent because already-correct rows are skipped.
    """

    candidates = list(
        db.scalars(
            select(Assertion).where(
                Assertion.time_raw_text != "",
                Assertion.time_raw_text.like("%T%"),
                Assertion.time_inferred_by.in_(
                    ("reversed_date_range", "explicit_date_range")
                ),
            )
        ).all()
    )
    repaired = 0
    for assertion in candidates:
        parsed = parse_temporal_expression(
            assertion.time_raw_text,
            assertion.reported_at
            or assertion.observed_at
            or assertion.processed_at
            or assertion.asserted_at,
            timezone=assertion.timezone or "Asia/Shanghai",
        )
        if parsed.time_precision == "unknown" or parsed.valid_from is None:
            continue

        def same_time(left: datetime | None, right: datetime | None) -> bool:
            if left is None or right is None:
                return left is right
            return left.astimezone(UTC) == right.astimezone(UTC)

        next_values = {
            "valid_from": parsed.valid_from,
            "valid_to": parsed.valid_to,
            "occurred_at": parsed.occurred_at,
            "lower_bound": parsed.lower_bound,
            "upper_bound": parsed.upper_bound,
            "validity_state": parsed.validity_state,
            "time_precision": parsed.time_precision,
            "time_granularity": parsed.granularity,
            "time_inferred_by": parsed.inferred_by,
        }
        changed = False
        for field in (
            "valid_from",
            "valid_to",
            "occurred_at",
            "lower_bound",
            "upper_bound",
        ):
            if not same_time(getattr(assertion, field), next_values[field]):
                setattr(assertion, field, next_values[field])
                changed = True
        for field in (
            "validity_state",
            "time_precision",
            "time_granularity",
            "time_inferred_by",
        ):
            if getattr(assertion, field) != next_values[field]:
                setattr(assertion, field, next_values[field])
                changed = True
        if changed:
            repaired += 1
    if repaired:
        db.commit()
    return repaired


def _media_type(filename: str) -> str:
    suffix = Path(filename).suffix.lower()
    return {
        ".txt": "text/plain",
        ".md": "text/markdown",
        ".pdf": "application/pdf",
        ".docx": (
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
        ),
        ".csv": "text/csv",
        ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        ".xlsm": "application/vnd.ms-excel.sheet.macroEnabled.12",
        ".zip": "application/zip",
        ".jpg": "image/jpeg",
        ".jpeg": "image/jpeg",
        ".png": "image/png",
        ".webp": "image/webp",
        ".bmp": "image/bmp",
        ".tif": "image/tiff",
        ".tiff": "image/tiff",
    }.get(suffix, "application/octet-stream")


_REPORT_DATETIME_HINT = re.compile(
    r"(?:签发|发布|发文|报文)(?:时间|日期)?\s*[：:]\s*"
    r"(?P<timestamp>(?:19|20)\d{2}\s*[年./-]\s*\d{1,2}\s*[月./-]\s*\d{1,2}\s*日?"
    r"(?:\s*T?\s*\d{1,2}:\d{2}(?::\d{2})?)?)"
    r"(?:\s*[（(]\s*(?P<timezone>[A-Za-z][A-Za-z0-9_+./:-]*)\s*[）)])?"
)
_CLOCK_ONLY_EXPRESSION = re.compile(
    r"^\s*(?:[01]?\d|2[0-3]):[0-5]\d(?::[0-5]\d)?\s*$"
)
_CONTEXT_DATE_PATTERN = re.compile(
    r"(?:19|20)\d{2}\s*[年./-]\s*(?:1[0-2]|0?[1-9])\s*[月./-]\s*"
    r"(?:3[01]|[12]\d|0?[1-9])\s*日?"
    r"|(?<!\d)(?:1[0-2]|0?[1-9])\s*月\s*"
    r"(?:3[01]|[12]\d|0?[1-9])\s*日?"
    r"|(?<!\d)(?:1[0-2]|0?[1-9])[-/.](?:3[01]|[12]\d|0?[1-9])(?!\d)"
)


def _declared_timezone(value: str, fallback: str) -> str:
    candidate = (value or "").strip()
    if not candidate:
        return fallback
    try:
        ZoneInfo(candidate)
        return candidate
    except (KeyError, ValueError, ZoneInfoNotFoundError):
        return fallback


def _infer_report_timezone(
    text: str,
    *,
    timezone: str,
) -> str:
    match = _REPORT_DATETIME_HINT.search(text or "")
    if match is None:
        return timezone
    return _declared_timezone(match.group("timezone") or "", timezone)


def _infer_report_datetime(
    text: str,
    *,
    timezone: str,
) -> datetime | None:
    match = _REPORT_DATETIME_HINT.search(text or "")
    if match is None:
        return None
    parsed = parse_temporal_expression(
        match.group("timestamp"),
        datetime.now(UTC),
        timezone=_infer_report_timezone(text, timezone=timezone),
    )
    return parsed.normalized_start


def _parse_time_cached(
    expression: str,
    anchor: datetime | None,
    *,
    timezone: str,
):
    key = (
        "temporal-v2",
        expression,
        anchor.isoformat() if anchor is not None else "",
        timezone,
    )
    return TEMPORAL_CACHE.get_or_create(
        key,
        lambda: parse_temporal_expression(
            expression,
            anchor,
            timezone=timezone,
        ),
    )


def _relation_time_expression(
    relation: Any,
    chunk_text: str,
) -> str:
    explicit = str(getattr(relation, "time_expression", "") or "").strip()
    if explicit:
        return explicit
    evidence = getattr(relation, "evidence", None)
    if evidence is None:
        return ""
    quote = str(getattr(evidence, "quote", "") or "")
    time_text = _find_time_text(quote)
    if time_text:
        return time_text
    start = max(0, int(evidence.char_start))
    end = min(len(chunk_text), int(evidence.char_end))
    line_start = max(
        chunk_text.rfind("\n", 0, start),
        chunk_text.rfind("\r", 0, start),
    ) + 1
    next_newline = [
        position
        for position in (
            chunk_text.find("\n", end),
            chunk_text.find("\r", end),
        )
        if position >= 0
    ]
    line_end = min(next_newline) if next_newline else len(chunk_text)
    return _find_time_text(chunk_text[line_start:line_end])


def _contextual_time_expression(
    expression: str,
    evidence: Any,
    chunk_text: str,
) -> str:
    if not expression or not _CLOCK_ONLY_EXPRESSION.fullmatch(expression):
        return expression
    char_start = max(0, int(getattr(evidence, "char_start", 0) or 0))
    line_start = max(
        chunk_text.rfind("\n", 0, char_start),
        chunk_text.rfind("\r", 0, char_start),
    )
    window_start = max(line_start + 1, char_start - 800)
    prefix = chunk_text[window_start:char_start]
    date_matches = list(_CONTEXT_DATE_PATTERN.finditer(prefix))
    if not date_matches:
        return expression
    date_text = date_matches[-1].group(0).strip()
    return f"{date_text} {expression.strip()}"


def _ensure_version(
    db: Session,
    model,
    version: str,
    description: str,
) -> None:
    if db.scalar(select(model.id).where(model.version == version).limit(1)):
        return
    db.add(
        model(
            version=version,
            checksum=sha256(version.encode("utf-8")).hexdigest(),
            description=description,
            metadata_json={"pipeline": REPORT_PIPE_CODE},
        )
    )


def _dedupe_key(
    *,
    owner_subject: str,
    fingerprint: str,
    parser_version: str,
    model_version: str,
    prompt_version: str,
    lexicon_version: str,
    ontology_version: str,
    rule_version: str,
    rule_checksum: str,
    classification: str,
    security_scope: str,
    timezone: str,
    issued_at: str,
    graph_id: str,
) -> str:
    return sha256(
        "\0".join(
            (
                owner_subject,
                fingerprint,
                parser_version,
                PIPELINE_VERSION,
                model_version,
                prompt_version,
                lexicon_version,
                ontology_version,
                rule_version,
                rule_checksum,
                classification,
                security_scope,
                timezone,
                issued_at,
                graph_id,
            )
        ).encode("utf-8")
    ).hexdigest()


def report_document_key(
    *,
    owner_subject: str,
    graph_id: str,
    filename: str,
    classification: str,
    security_scope: str,
    explicit_key: str = "",
) -> str:
    return sha256(
        "\0".join(
            (
                owner_subject,
                graph_id,
                classification,
                security_scope,
                explicit_key.strip() or f"upload:{uuid4().hex}",
            )
        ).encode("utf-8")
    ).hexdigest()


def _remember_report_source_alias(
    version: ReportVersion,
    filename: str,
) -> None:
    normalized = Path(filename or "unnamed").name
    metadata = dict(version.parse_metadata or {})
    aliases = [
        str(item)
        for item in (metadata.get("source_aliases") or [])
        if isinstance(item, str) and item.strip()
    ]
    if normalized and normalized not in aliases:
        aliases.append(normalized)
    metadata["source_aliases"] = aliases
    version.parse_metadata = metadata


def backfill_report_document_keys(db: Session) -> int:
    reports = list(
        db.scalars(
            select(Report)
            .where(Report.deleted_at.is_(None))
            .order_by(Report.created_at.asc())
        ).all()
    )
    changed = 0
    for report in reports:
        versions = ordered_models(
            db,
            select(ReportVersion).where(ReportVersion.report_id == report.id),
            model=ReportVersion,
            order_by=(ReportVersion.version_number.desc(),),
        )
        if not report.document_key:
            report.document_key = report_document_key(
                owner_subject=report.owner_subject,
                graph_id=report.graph_id,
                filename=f"legacy-report:{report.id}",
                classification=report.classification,
                security_scope=report.security_scope,
            )
            changed += 1
        for version in versions:
            expected_status = (
                "active" if version.id == report.current_version_id else "superseded"
            )
            if version.status in {"active", "superseded"} and (
                version.status != expected_status
            ):
                version.status = expected_status
                changed += 1
            if version.status == "active" and version.activated_at is None:
                version.activated_at = version.created_at
    if changed:
        db.commit()
    return changed


def create_report_run(
    db: Session,
    *,
    space_id: str,
    filename: str,
    content: bytes,
    options: ReportIngestOptions,
    viewer: Viewer,
    source_uri: str = "",
    model_runner: StructuredModelRunner | None = None,
) -> ReportRunResult:
    seed_default_lexicon(
        db,
        space_id,
        version=options.lexicon_version or DEFAULT_LEXICON_VERSION,
    )
    db.flush()
    effective_model_version = (
        options.model_id
        if options.model_resolution != "rules" and options.model_id
        else options.model_version
    )
    fingerprint = sha256(content).hexdigest()
    rule_snapshot: dict[str, Any] = {}
    if options.rule_source == "user" and options.rule_profile_id:
        rule_profile = db.get(ExtractionRuleProfile, options.rule_profile_id)
        if rule_profile is not None and rule_profile.space_id == space_id:
            rule_snapshot = {
                "content": rule_profile.content,
                "file_name": rule_profile.file_name,
                "media_type": rule_profile.media_type,
            }
    rule_profile_stage = {
        "source": options.rule_source,
        "profile_id": options.rule_profile_id,
        "rule_mode": options.rule_mode,
        "table_type": options.table_type,
        "version": options.rule_version,
        "checksum": options.rule_checksum,
        "rule_format": options.rule_format,
        "adapter": options.rule_adapter,
        "application_mode": options.rule_application_mode,
        "fallback_reason": options.rule_fallback_reason,
        **rule_snapshot,
    }
    rule_profile_stage["execution_plan"] = execution_plan_for_metadata(
        db,
        space_id=space_id,
        rule_metadata=rule_profile_stage,
    ).as_dict()
    document_key = report_document_key(
        owner_subject=viewer.subject,
        graph_id=options.graph_id,
        filename=filename,
        classification=options.classification,
        security_scope=options.security_scope,
        explicit_key=options.document_key,
    )
    dedupe_key = _dedupe_key(
        owner_subject=viewer.subject,
        fingerprint=fingerprint,
        parser_version=REPORT_PARSER_VERSION,
        model_version=effective_model_version,
        prompt_version=options.prompt_version,
        lexicon_version=options.lexicon_version,
        ontology_version=options.ontology_version,
        rule_version=options.rule_version,
        rule_checksum=options.rule_checksum,
        classification=options.classification,
        security_scope=options.security_scope,
        timezone=options.timezone,
        issued_at=(
            options.issued_at.isoformat() if options.issued_at is not None else ""
        ),
        graph_id=options.graph_id,
    )
    existing_run_rows = ordered_models(
        db,
        select(ExtractionRun).where(
            ExtractionRun.space_id == space_id,
            ExtractionRun.dedupe_key == dedupe_key,
        ),
        model=ExtractionRun,
        order_by=(ExtractionRun.created_at.desc(),),
        limit=1,
    )
    existing_run = existing_run_rows[0] if existing_run_rows else None
    if existing_run is not None:
        report = db.get(Report, existing_run.report_id)
        if report is not None:
            existing_version = db.get(ReportVersion, existing_run.report_version_id)
            if existing_version is not None:
                _remember_report_source_alias(existing_version, filename)
                if report.current_version_id == "":
                    report.current_version_id = existing_version.id
                    existing_version.status = "active"
                    existing_version.activated_at = (
                        existing_version.activated_at or existing_run.created_at
                    )
            if existing_run.status in {"queued", "running"}:
                db.commit()
                db.refresh(existing_run)
                db.refresh(report)
                return ReportRunResult(
                    report=report,
                    run=existing_run,
                    reused=True,
                    counts=existing_run.counts or {},
                )
            if existing_run.status not in {"success", "success_with_warnings"}:
                existing_run.status = "queued"
                existing_run.current_stage = "queued"
                existing_run.stage_status = {
                    "rule_profile": rule_profile_stage,
                    **(
                        {
                            "model_resolution": {
                                "model_id": options.model_id,
                                "model_name": options.model_name,
                                "resolution": options.model_resolution,
                            }
                        }
                        if options.model_resolution != "rules"
                        else {}
                    ),
                }
                existing_run.model_version = effective_model_version
                existing_run.error_message = ""
                existing_run.retry_count += 1
                existing_run.started_at = None
                existing_run.finished_at = None
                report.parse_status = "queued"
                report.parse_error = ""
                db.commit()
                db.refresh(existing_run)
                db.refresh(report)
                return ReportRunResult(
                    report=report,
                    run=existing_run,
                    reused=False,
                    counts={},
                )
            record_graph_ingest_version(
                db,
                space_id=space_id,
                graph_id=options.graph_id,
                viewer=viewer,
                filename=filename,
                report_id=report.id,
                report_version_id=existing_run.report_version_id,
                run_id=existing_run.id,
                operation_type="ingest_reingest",
            )
            db.commit()
            db.refresh(existing_run)
            db.refresh(report)
            return ReportRunResult(
                report=report,
                run=existing_run,
                reused=True,
                counts=existing_run.counts or {},
            )

    report = None
    if options.target_report_id:
        report = db.scalar(
            select(Report)
            .where(
                Report.id == options.target_report_id,
                Report.space_id == space_id,
                Report.graph_id == options.graph_id,
                Report.deleted_at.is_(None),
            )
            .limit(1)
        )
        if report is None:
            raise LookupError("要更新的报文不存在或不属于当前图谱库")
        if not viewer.is_admin and report.owner_subject != viewer.subject:
            raise PermissionError("只能更新自己拥有的报文")
        if (
            report.classification != options.classification
            or report.security_scope != options.security_scope
        ):
            raise ValueError("更新报文版本不能同时修改密级或安全作用域")
    if report is None:
        report = db.scalar(
            select(Report)
            .where(
                Report.space_id == space_id,
                Report.graph_id == options.graph_id,
                Report.document_key == document_key,
                Report.owner_subject == viewer.subject,
                Report.deleted_at.is_(None),
            )
            .order_by(Report.created_at.desc())
            .limit(1)
        )
    if report is None:
        report = db.scalar(
            select(Report)
            .where(
                Report.space_id == space_id,
                Report.graph_id == options.graph_id,
                Report.file_fingerprint == fingerprint,
                Report.owner_subject == viewer.subject,
                Report.classification == options.classification,
                Report.security_scope == options.security_scope,
                Report.deleted_at.is_(None),
            )
            .order_by(Report.created_at.desc())
            .limit(1)
        )
    if report is None:
        report = Report(
            space_id=space_id,
            graph_id=options.graph_id,
            title=options.title.strip() or Path(filename).stem,
            document_key=document_key,
            report_type=options.report_type,
            issuer=options.issuer,
            receiver=options.receiver,
            issued_at=options.issued_at or utc_now(),
            received_at=options.received_at or utc_now(),
            source_uri=source_uri,
            file_fingerprint=fingerprint,
            media_type=_media_type(filename),
            classification=options.classification,
            security_scope=options.security_scope,
            parse_status="queued",
            extraction_model=effective_model_version,
            extraction_version=PIPELINE_VERSION,
            prompt_version=options.prompt_version,
            lexicon_version=options.lexicon_version,
            ontology_version=options.ontology_version,
            owner_subject=viewer.subject,
        )
        db.add(report)
        db.flush()
        db.add(
            initial_acl(
                space_id=space_id,
                report_id=report.id,
                viewer=viewer,
            )
        )
    else:
        report.classification = options.classification
        report.security_scope = options.security_scope
        if not report.document_key:
            report.document_key = document_key
        report.extraction_model = effective_model_version
        report.prompt_version = options.prompt_version
        report.lexicon_version = options.lexicon_version
        report.ontology_version = options.ontology_version
        report.parse_status = "queued"
        report.parse_error = ""

    version_rows = ordered_models(
        db,
        select(ReportVersion).where(
            ReportVersion.report_id == report.id,
            ReportVersion.file_fingerprint == fingerprint,
        ),
        model=ReportVersion,
        order_by=(ReportVersion.version_number.desc(),),
        limit=1,
    )
    version = version_rows[0] if version_rows else None
    created_version = version is None
    if version is None:
        version_number = (
            db.scalar(
                select(ReportVersion.version_number)
                .where(ReportVersion.report_id == report.id)
                .order_by(ReportVersion.version_number.desc())
                .limit(1)
            )
            or 0
        ) + 1
        version = ReportVersion(
            report_id=report.id,
            version_number=version_number,
            original_name=filename,
            source_uri=source_uri,
            file_fingerprint=fingerprint,
            media_type=_media_type(filename),
            file_size=len(content),
            parser_version=REPORT_PARSER_VERSION,
            pipeline_version=PIPELINE_VERSION,
            model_version=effective_model_version,
            prompt_version=options.prompt_version,
            lexicon_version=options.lexicon_version,
            ontology_version=options.ontology_version,
            status="queued",
            parse_metadata={
                "extraction_rules": {
                    "source": options.rule_source,
                    "profile_id": options.rule_profile_id,
                    "rule_mode": options.rule_mode,
                    "table_type": options.table_type,
                    "version": options.rule_version,
                    "checksum": options.rule_checksum,
                    "rule_format": options.rule_format,
                    "adapter": options.rule_adapter,
                    "application_mode": options.rule_application_mode,
                },
                "report_metadata": {
                    "title": options.title.strip() or Path(filename).stem,
                    "report_type": options.report_type,
                    "issuer": options.issuer,
                    "receiver": options.receiver,
                    "issued_at": (
                        options.issued_at.isoformat()
                        if options.issued_at is not None
                        else ""
                    ),
                    "received_at": (
                        options.received_at.isoformat()
                        if options.received_at is not None
                        else ""
                    ),
                    "classification": options.classification,
                    "security_scope": options.security_scope,
                },
            },
        )
        db.add(version)
        db.flush()
    _remember_report_source_alias(version, filename)
    run = ExtractionRun(
        space_id=space_id,
        report_id=report.id,
        report_version_id=version.id,
        pipeline_code=REPORT_PIPE_CODE,
        pipeline_version=PIPELINE_VERSION,
        parser_version=REPORT_PARSER_VERSION,
        model_version=effective_model_version,
        prompt_version=options.prompt_version,
        lexicon_version=options.lexicon_version,
        ontology_version=options.ontology_version,
        timezone=options.timezone,
        dedupe_key=dedupe_key,
        status="queued",
        current_stage="queued",
        stage_status={
            "rule_profile": rule_profile_stage,
            **(
                {
                    "model_resolution": {
                        "model_id": options.model_id,
                        "model_name": options.model_name,
                        "resolution": options.model_resolution,
                    }
                }
                if options.model_resolution != "rules"
                else {}
            ),
        },
        counts={},
        warnings=[],
    )
    db.add(run)
    _ensure_version(
        db,
        PipelineVersion,
        PIPELINE_VERSION,
        "报文图谱抽取标准管线",
    )
    _ensure_version(
        db,
        ModelVersion,
        effective_model_version,
        "报文实体、关系、事件和时间抽取版本",
    )
    _ensure_version(
        db,
        PromptVersion,
        options.prompt_version,
        "报文抽取提示词版本",
    )
    _ensure_version(
        db,
        LexiconVersion,
        options.lexicon_version,
        "报文术语和关系词典版本",
    )
    _ensure_version(
        db,
        OntologyVersion,
        options.ontology_version,
        "报文实体和关系白名单版本",
    )
    db.flush()
    if created_version:
        stored_uri = storage.save_bytes(
            "report-graph",
            report.id,
            f"v{version.version_number}-{Path(filename).name}",
            content,
        )
        version.source_uri = stored_uri
    else:
        stored_uri = version.source_uri
    if not report.current_version_id:
        report.current_version_id = version.id
    if not report.source_uri:
        report.source_uri = stored_uri
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.ingest.queued",
        target_type="report",
        target_id=report.id,
        detail={
            "filename": filename,
            "fingerprint": fingerprint,
            "report_version_id": version.id,
            "report_version_number": version.version_number,
            "extraction_run_id": run.id,
        },
    )
    db.commit()
    db.refresh(report)
    db.refresh(run)
    return ReportRunResult(report=report, run=run, reused=False, counts={})


def _set_stage(
    run: ExtractionRun,
    stage: str,
    status: str,
    **detail: Any,
) -> None:
    now = utc_now()
    run.current_stage = stage
    stages = dict(run.stage_status or {})
    current = dict(stages.get(stage) or {})
    current.update(detail)
    current["status"] = status
    if status == "running":
        current["started_at"] = current.get("started_at") or now.isoformat()
    if status in {"success", "failed", "skipped", "cancelled"}:
        current["finished_at"] = now.isoformat()
        started_raw = str(current.get("started_at") or "")
        if started_raw:
            try:
                started = datetime.fromisoformat(started_raw)
                duration_ms = max(0, int((now - started).total_seconds() * 1000))
                current["duration_ms"] = duration_ms
                observe_ms(f"report_stage_{stage}_ms", duration_ms)
            except ValueError:
                pass
        increment(f"report_stage_{stage}_{status}")
        logger.info(
            "report_stage run_id=%s space_id=%s stage=%s status=%s duration_ms=%s",
            run.id,
            run.space_id,
            stage,
            status,
            current.get("duration_ms", ""),
        )
    stages[stage] = current
    run.stage_status = stages


def _apply_report_version_metadata(
    report: Report,
    version: ReportVersion,
) -> None:
    metadata = dict((version.parse_metadata or {}).get("report_metadata") or {})
    report.title = str(metadata.get("title") or report.title)
    report.report_type = str(metadata.get("report_type") or report.report_type)
    report.issuer = str(metadata.get("issuer") or "")
    report.receiver = str(metadata.get("receiver") or "")
    issued_at = str(metadata.get("issued_at") or "")
    received_at = str(metadata.get("received_at") or "")
    if issued_at:
        report.issued_at = datetime.fromisoformat(issued_at)
    if received_at:
        report.received_at = datetime.fromisoformat(received_at)
    report.classification = str(metadata.get("classification") or report.classification)
    report.security_scope = str(metadata.get("security_scope") or report.security_scope)


def _activate_report_version(
    db: Session,
    *,
    report: Report,
    version: ReportVersion,
    run: ExtractionRun,
) -> None:
    _apply_report_version_metadata(report, version)
    report.source_uri = version.source_uri
    report.file_fingerprint = version.file_fingerprint
    report.media_type = version.media_type
    report.extraction_model = run.model_version
    report.extraction_version = run.pipeline_version
    report.prompt_version = run.prompt_version
    report.lexicon_version = run.lexicon_version
    report.ontology_version = run.ontology_version
    report.current_version_id = version.id
    now = utc_now()
    for item in db.scalars(
        select(ReportVersion).where(ReportVersion.report_id == report.id)
    ).all():
        if item.id == version.id:
            item.status = "active"
        elif item.status in {"active", "superseded", "ready"}:
            item.status = "superseded"
    version.status = "active"
    version.activated_at = now


def _retire_previous_report_version_facts(
    db: Session,
    *,
    space_id: str,
    report: Report,
    current_version_id: str,
    projection_version: str,
) -> None:
    previous_versions = list(
        db.scalars(
            select(ReportVersion).where(
                ReportVersion.report_id == report.id,
                ReportVersion.id != current_version_id,
            )
        ).all()
    )
    previous_version_ids = {item.id for item in previous_versions}
    if not previous_version_ids:
        return
    previous_evidence_ids = set(
        db.scalars(
            select(Evidence.id)
            .join(ReportChunk, ReportChunk.id == Evidence.chunk_id)
            .where(
                Evidence.report_id == report.id,
                ReportChunk.report_version_id.in_(previous_version_ids),
            )
        ).all()
    )
    previous_relation_mention_ids = set(
        db.scalars(
            select(RelationMention.id)
            .join(ReportChunk, ReportChunk.id == RelationMention.chunk_id)
            .where(
                RelationMention.report_id == report.id,
                ReportChunk.report_version_id.in_(previous_version_ids),
            )
        ).all()
    )
    assertions = list(
        db.scalars(
            select(Assertion).where(
                Assertion.space_id == space_id,
                Assertion.graph_id == report.graph_id,
                Assertion.report_version_id.in_(previous_version_ids),
                Assertion.deleted_at.is_(None),
            )
        ).all()
    )
    if assertions and previous_evidence_ids:
        db.execute(
            delete(AssertionEvidence).where(
                AssertionEvidence.assertion_id.in_([item.id for item in assertions]),
                AssertionEvidence.evidence_id.in_(previous_evidence_ids),
            )
        )
    if assertions and previous_relation_mention_ids:
        db.execute(
            delete(AssertionRelationMention).where(
                AssertionRelationMention.assertion_id.in_(
                    [item.id for item in assertions]
                ),
                AssertionRelationMention.relation_mention_id.in_(
                    previous_relation_mention_ids
                ),
            )
        )
    for assertion in assertions:
        remaining_evidence_count = int(
            db.scalar(
                select(func.count(AssertionEvidence.evidence_id)).where(
                    AssertionEvidence.assertion_id == assertion.id
                )
            )
            or 0
        )
        if remaining_evidence_count == 0:
            assertion.status = "withdrawn"
            assertion.superseded_at = utc_now()
            assertion.version += 1
            assertion.graph_sync_status = "pending"
            _queue_delete(
                db,
                space_id=space_id,
                graph_id=report.graph_id,
                aggregate_type="assertion",
                aggregate_id=assertion.id,
                version=assertion.version,
                projection_version=projection_version,
            )
            record_fact_revision(
                db,
                target=assertion,
                change_type="withdraw",
                changed_fields=("status", "superseded_at"),
                changed_by="system:report-version",
                change_reason="文档新版本不再包含该关系",
            )
            continue
        remaining_relations = list(
            db.scalars(
                select(RelationMention)
                .join(
                    AssertionRelationMention,
                    AssertionRelationMention.relation_mention_id == RelationMention.id,
                )
                .where(AssertionRelationMention.assertion_id == assertion.id)
            ).all()
        )
        assertion.evidence_count = remaining_evidence_count
        assertion.support_count = sum(
            1 for item in remaining_relations if item.modality != "denied"
        )
        assertion.contradict_count = sum(
            1 for item in remaining_relations if item.modality == "denied"
        )
        assertion.version += 1
        assertion.graph_sync_status = "pending"
        if assertion.status == "published":
            _queue_assertion(
                db,
                assertion,
                space_id=space_id,
                projection_version=projection_version,
            )

    old_event_ids = set(
        db.scalars(
            select(FactRevision.target_id).where(
                FactRevision.space_id == space_id,
                FactRevision.target_type == "event",
                FactRevision.report_version_id.in_(previous_version_ids),
            )
        ).all()
    )
    for event_id in old_event_ids:
        event = db.get(ReportEvent, event_id)
        if event is None or event.deleted_at is not None:
            continue
        still_used = int(
            db.scalar(
                select(func.count(Assertion.id)).where(
                    Assertion.event_id == event.id,
                    Assertion.deleted_at.is_(None),
                    Assertion.status.notin_(("withdrawn", "rejected")),
                )
            )
            or 0
        )
        other_sources = int(
            db.scalar(
                select(func.count(FactRevision.id)).where(
                    FactRevision.space_id == space_id,
                    FactRevision.target_type == "event",
                    FactRevision.target_id == event.id,
                    FactRevision.report_version_id.notin_(previous_version_ids),
                )
            )
            or 0
        )
        if still_used or other_sources:
            continue
        event.status = "superseded"
        event.superseded_at = utc_now()
        event.version += 1
        _queue_delete(
            db,
            space_id=space_id,
            graph_id=report.graph_id,
            aggregate_type="event",
            aggregate_id=event.id,
            version=event.version,
            projection_version=projection_version,
        )
        record_fact_revision(
            db,
            target=event,
            change_type="supersede",
            changed_fields=("status", "superseded_at"),
            changed_by="system:report-version",
            change_reason="文档新版本不再包含该事件",
            report_version_id=current_version_id,
        )


def _report_version_has_newer_inflight(
    db: Session,
    *,
    report_id: str,
    version_number: int,
) -> bool:
    return bool(
        db.scalar(
            select(func.count(ReportVersion.id)).where(
                ReportVersion.report_id == report_id,
                ReportVersion.version_number > version_number,
                ReportVersion.status.in_(("queued", "running")),
            )
        )
        or 0
    )


def _promote_report_version(
    db: Session,
    *,
    space_id: str,
    report: Report,
    version: ReportVersion,
    run: ExtractionRun,
) -> None:
    previous_version_id = report.current_version_id
    if previous_version_id != version.id:
        _retire_previous_report_version_facts(
            db,
            space_id=space_id,
            report=report,
            current_version_id=version.id,
            projection_version=current_projection_version(
                db,
                space_id=space_id,
                graph_id=report.graph_id,
            ),
        )
    _activate_report_version(
        db,
        report=report,
        version=version,
        run=run,
    )
    report.parse_status = (
        "warning" if run.status == "success_with_warnings" else "success"
    )
    report.parse_error = ""


def _activate_latest_successful_version(
    db: Session,
    *,
    space_id: str,
    report: Report,
) -> None:
    versions = ordered_models(
        db,
        select(ReportVersion).where(ReportVersion.report_id == report.id),
        model=ReportVersion,
        order_by=(ReportVersion.version_number.desc(),),
    )
    for version in versions:
        latest_run_rows = ordered_models(
            db,
            select(ExtractionRun).where(
                ExtractionRun.report_id == report.id,
                ExtractionRun.report_version_id == version.id,
            ),
            model=ExtractionRun,
            order_by=(ExtractionRun.created_at.desc(),),
            limit=1,
        )
        latest_run = latest_run_rows[0] if latest_run_rows else None
        if latest_run is not None and (
            version.status in {"active", "ready"}
            or latest_run.status in {"success", "success_with_warnings"}
        ):
            _promote_report_version(
                db,
                space_id=space_id,
                report=report,
                version=version,
                run=latest_run,
            )
            return


def process_extraction_run(
    db: Session,
    *,
    run_id: str,
    space_id: str,
    model_runner: StructuredModelRunner | None = None,
    reranker: EntityReranker | None = None,
    timezone: str = "Asia/Shanghai",
    graph_version_operation: str | None = None,
    graph_version_actor: Viewer | None = None,
) -> ReportRunResult:
    return _process_extraction_run_impl(
        db,
        run_id=run_id,
        space_id=space_id,
        model_runner=model_runner,
        reranker=reranker,
        timezone=timezone,
        graph_version_operation=graph_version_operation,
        graph_version_actor=graph_version_actor,
    )


def _process_extraction_run_impl(
    db: Session,
    *,
    run_id: str,
    space_id: str,
    model_runner: StructuredModelRunner | None = None,
    reranker: EntityReranker | None = None,
    timezone: str = "Asia/Shanghai",
    graph_version_operation: str | None = None,
    graph_version_actor: Viewer | None = None,
) -> ReportRunResult:
    run = db.get(ExtractionRun, run_id)
    if run is None or run.space_id != space_id:
        raise LookupError("抽取运行不存在")
    report = db.get(Report, run.report_id)
    version = db.get(ReportVersion, run.report_version_id)
    if report is None or version is None:
        raise LookupError("报文版本不存在")
    if run.status in {"success", "success_with_warnings"}:
        return ReportRunResult(report, run, True, run.counts or {})
    if run.status == "cancelling":
        raise ExtractionCancelled("抽取已按请求取消")

    timezone = run.timezone or timezone
    effective_timezone = timezone
    prior_current_version_id = report.current_version_id
    if prior_current_version_id != version.id:
        version.status = "running"
    run.status = "running"
    run.started_at = run.started_at or utc_now()
    run.error_message = ""
    report.parse_status = "parsing"
    _set_stage(
        run,
        "receive",
        "success",
        stored_uri=version.source_uri,
        file_size=version.file_size,
        media_type=version.media_type,
        original_name=version.original_name,
    )
    _set_stage(run, "fingerprint", "success", sha256=version.file_fingerprint)
    _set_stage(run, "validate", "running")
    db.commit()

    try:
        _apply_report_version_metadata(report, version)
        rule_profile_for_parse = (run.stage_status or {}).get("rule_profile") or {}
        adapter_rule = compile_adapter_rule_metadata(
            db,
            space_id=space_id,
            rule_metadata=rule_profile_for_parse,
        )
        content = storage.read_bytes(version.source_uri)
        filename = safe_upload_filename(
            version.original_name or Path(version.source_uri).name,
            "report",
        )
        parsed = DOCUMENT_CACHE.get_or_create(
            report_parser_cache_key(
                filename=filename,
                file_fingerprint=version.file_fingerprint,
                parser_version=version.parser_version,
                adapter_rule_checksum=(
                    adapter_rule.checksum if adapter_rule is not None else ""
                ),
            ),
            lambda: parse_report_file(
                filename,
                content,
                adapter_rule=adapter_rule,
            ),
        )
        assert isinstance(parsed, ParsedDocument)
        _set_stage(
            run,
            "validate",
            "success",
            warnings=parsed.warnings,
        )
        _set_stage(
            run,
            "parse",
            "success",
            page_count=parsed.page_count,
            metadata=parsed.metadata,
        )
        if not parsed.text.strip() and any(
            item.get("code") == "ocr_required" for item in parsed.warnings
        ):
            raise ReportParseError(
                "OCR_REQUIRED",
                "PDF 无可用文本层，OCR 未返回可抽取文字；"
                "请检查 Tesseract 和语言包配置。",
            )
        report.page_count = parsed.page_count
        version.parse_metadata = {
            **(version.parse_metadata or {}),
            **parsed.metadata,
        }
        version.parse_warnings = parsed.warnings
        report_metadata = dict(
            (version.parse_metadata or {}).get("report_metadata") or {}
        )
        effective_timezone = _infer_report_timezone(
            parsed.text,
            timezone=timezone,
        )
        if report_metadata.get("timezone") != effective_timezone:
            report_metadata["timezone"] = effective_timezone
            version.parse_metadata = {
                **(version.parse_metadata or {}),
                "report_metadata": report_metadata,
            }
        if not str(report_metadata.get("issued_at") or "").strip():
            inferred_issued_at = _infer_report_datetime(
                parsed.text,
                timezone=timezone,
            )
            if inferred_issued_at is not None:
                report.issued_at = inferred_issued_at
                report_metadata["issued_at"] = inferred_issued_at.isoformat()
                version.parse_metadata = {
                    **(version.parse_metadata or {}),
                    "report_metadata": report_metadata,
                }
        chunks = CHUNK_CACHE.get_or_create(
            (
                "chunks",
                version.file_fingerprint,
                sha256(parsed.text.encode("utf-8")).hexdigest(),
                version.parser_version,
                PIPELINE_VERSION,
                *report_parser_cache_key(
                    filename=filename,
                    file_fingerprint=version.file_fingerprint,
                    parser_version=version.parser_version,
                )[4:],
            ),
            lambda: segment_document(parsed),
        )
        assert isinstance(chunks, list)
        no_data_image = (
            not chunks
            and Path(filename).suffix.lower() in IMAGE_SUFFIXES
            and any(
                item.get("code") == "image_annotations_not_found"
                for item in parsed.warnings
            )
        )
        chunk_issues = [] if no_data_image else validate_chunks(chunks)
        if chunk_issues:
            raise ValueError(
                "报文分段校验失败：" + "；".join(item.message for item in chunk_issues)
            )
        chunk_truncated = len(chunks) >= MAX_REPORT_CHUNKS and any(
            bool((item.metadata or {}).get("document_truncated")) for item in chunks
        )
        segment_warnings = (
            [
                {
                    "code": "chunk_limit",
                    "message": (
                        f"报文超过 {MAX_REPORT_CHUNKS} 个分块，"
                        "本次仅处理前部分内容；请拆分大报文后重试。"
                    ),
                }
            ]
            if chunk_truncated
            else [
                {
                    "code": "image_no_extractable_data",
                    "message": (
                        "图片中没有可关联的舰船标注文字，已保留为无数据结果。"
                    ),
                    "severity": "info",
                }
            ]
            if no_data_image
            else []
        )
        _set_stage(
            run,
            "segment",
            "success",
            chunk_count=len(chunks),
            overlap_chars=180,
            max_chunks=MAX_REPORT_CHUNKS,
            truncated=chunk_truncated,
            no_data=no_data_image,
            warnings=segment_warnings,
        )
        _raise_if_cancelled(db, run)
        with ExitStack() as lock_stack:
            counts, warnings = _persist_extraction(
                db,
                space_id=space_id,
                report=report,
                version=version,
                run=run,
                parsed=parsed,
                chunks=chunks,
                model_runner=model_runner,
                reranker=reranker,
                timezone=effective_timezone,
                adapter_rule=adapter_rule,
                lock_stack=lock_stack,
            )
        report.parse_status = report_status_for_warnings(
            [
                *parsed.warnings,
                *warnings,
            ]
        )
        report.parse_error = ""
        all_warnings = [*parsed.warnings, *warnings]
        run.status = (
            "success_with_warnings"
            if report_status_for_warnings(all_warnings) == "warning"
            else "success"
        )
        run.counts = counts
        run.warnings = all_warnings
        run.error_message = ""
        run.finished_at = utc_now()
        _set_stage(run, "verify", "success", counts=counts)
        if prior_current_version_id == version.id:
            _activate_report_version(
                db,
                report=report,
                version=version,
                run=run,
            )
        elif _report_version_has_newer_inflight(
            db,
            report_id=report.id,
            version_number=version.version_number,
        ):
            version.status = "ready"
        else:
            _promote_report_version(
                db,
                space_id=space_id,
                report=report,
                version=version,
                run=run,
            )
        audit(
            db,
            space_id=space_id,
            viewer=Viewer(subject=report.owner_subject or "system", is_admin=True),
            action="report.extraction.completed",
            target_type="extraction_run",
            target_id=run.id,
            detail=counts,
        )
        operation_type = graph_version_operation or (
            "ingest_retry"
            if int(run.retry_count or 0) > 0
            else "ingest_report"
        )
        record_graph_ingest_version(
            db,
            space_id=space_id,
            graph_id=report.graph_id,
            viewer=graph_version_actor
            or Viewer(subject=report.owner_subject or "system"),
            filename=version.original_name or filename,
            report_id=report.id,
            report_version_id=version.id,
            run_id=run.id,
            operation_type=operation_type,
        )
        db.commit()
        db.refresh(run)
        db.refresh(report)
        return ReportRunResult(report, run, False, counts)
    except ReportParseError as error:
        db.rollback()
        run = db.get(ExtractionRun, run_id)
        report = db.get(Report, run.report_id) if run else None
        if run is None or report is None:
            raise
        terminal_status = "ocr_required" if error.code == "OCR_REQUIRED" else "failed"
        run.status = terminal_status
        run.error_message = f"{error.code}: {error}"
        run.finished_at = utc_now()
        if report.current_version_id != version.id:
            version.status = terminal_status
        report.parse_status = terminal_status
        report.parse_error = run.error_message
        _set_stage(run, run.current_stage or "parse", "failed", error=run.error_message)
        if not _report_version_has_newer_inflight(
            db,
            report_id=report.id,
            version_number=version.version_number,
        ):
            _activate_latest_successful_version(
                db,
                space_id=space_id,
                report=report,
            )
        db.commit()
        return ReportRunResult(report, run, False, {})
    except ExtractionCancelled:
        db.rollback()
        run = db.get(ExtractionRun, run_id)
        report = db.get(Report, run.report_id) if run else None
        if run is None or report is None:
            raise
        run.status = "cancelled"
        run.error_message = "抽取已按请求取消，可重新排队完整执行"
        run.finished_at = utc_now()
        if report.current_version_id != version.id:
            version.status = "cancelled"
        report.parse_status = "cancelled"
        report.parse_error = run.error_message
        _set_stage(
            run,
            run.current_stage or "extract_relations_events",
            "cancelled",
            error=run.error_message,
            execution_mode="full_restart",
            checkpoint_resume=False,
        )
        if not _report_version_has_newer_inflight(
            db,
            report_id=report.id,
            version_number=version.version_number,
        ):
            _activate_latest_successful_version(
                db,
                space_id=space_id,
                report=report,
            )
        db.commit()
        return ReportRunResult(report, run, False, {})
    except Exception as error:
        db.rollback()
        run = db.get(ExtractionRun, run_id)
        report = db.get(Report, run.report_id) if run else None
        if run is None or report is None:
            raise
        run.status = "failed"
        run.error_message = f"{type(error).__name__}: {error}"
        run.finished_at = utc_now()
        if report.current_version_id != version.id:
            version.status = "failed"
        report.parse_status = "failed"
        report.parse_error = run.error_message
        _set_stage(
            run, run.current_stage or "persist", "failed", error=run.error_message
        )
        if not _report_version_has_newer_inflight(
            db,
            report_id=report.id,
            version_number=version.version_number,
        ):
            _activate_latest_successful_version(
                db,
                space_id=space_id,
                report=report,
            )
        db.commit()
        return ReportRunResult(report, run, False, {})
    finally:
        from .locks import release_graph_write_lock
        from .cache import invalidate_graph_query_cache

        release_graph_write_lock(run_id)
        if report is not None:
            invalidate_graph_query_cache(space_id, report.graph_id)


def retry_extraction_run(
    db: Session,
    *,
    run_id: str,
    space_id: str,
    model_runner: StructuredModelRunner | None = None,
    reranker: EntityReranker | None = None,
    timezone: str = "Asia/Shanghai",
    viewer: Viewer | None = None,
) -> ReportRunResult:
    run = db.get(ExtractionRun, run_id)
    if run is None or run.space_id != space_id:
        raise LookupError("抽取运行不存在")
    report = db.get(Report, run.report_id)
    if report is None:
        raise LookupError("报文不存在")
    viewer = viewer or Viewer(subject="system:report-retry")
    if run.status in {"queued", "running"}:
        raise ValueError("抽取运行仍在执行")
    if run.status == "success":
        return ReportRunResult(report, run, True, run.counts or {})
    current_model_version = str(
        getattr(model_runner, "model_name", "") or run.model_version
    )
    if run.status == "success_with_warnings":
        retry_run = ExtractionRun(
            space_id=space_id,
            report_id=run.report_id,
            report_version_id=run.report_version_id,
            pipeline_code=run.pipeline_code,
            pipeline_version=run.pipeline_version,
            parser_version=run.parser_version,
            model_version=current_model_version,
            prompt_version=run.prompt_version,
            lexicon_version=run.lexicon_version,
            ontology_version=run.ontology_version,
            timezone=run.timezone or timezone,
            dedupe_key=sha256(
                f"{run.dedupe_key}:{run.id}:{utc_now().isoformat()}".encode("utf-8")
            ).hexdigest(),
            status="queued",
            current_stage="queued",
            stage_status={
                key: value
                for key, value in (run.stage_status or {}).items()
                if key in {"rule_profile", "model_resolution"}
            },
            counts={},
            warnings=[],
        )
        report.extraction_model = current_model_version
        db.add(retry_run)
        db.commit()
        db.refresh(retry_run)
        return process_extraction_run(
            db,
            run_id=retry_run.id,
            space_id=space_id,
            model_runner=model_runner,
            reranker=reranker,
            timezone=retry_run.timezone,
            graph_version_operation="ingest_retry",
            graph_version_actor=viewer,
        )
    timezone = run.timezone or timezone
    previous_stage_status = dict(run.stage_status or {})
    run.status = "queued"
    run.current_stage = "queued"
    run.stage_status = {
        key: value
        for key, value in previous_stage_status.items()
        if key in {"rule_profile", "model_resolution"}
    }
    run.error_message = ""
    run.model_version = current_model_version
    run.retry_count += 1
    run.started_at = None
    run.finished_at = None
    db.commit()
    return process_extraction_run(
        db,
        run_id=run.id,
        space_id=space_id,
        model_runner=model_runner,
        reranker=reranker,
        timezone=timezone,
        graph_version_operation="ingest_retry",
        graph_version_actor=viewer,
    )


def recover_interrupted_extraction_runs(db: Session) -> int:
    """Release extraction runs whose in-process workers were lost on restart."""
    runs = db.scalars(
        select(ExtractionRun).where(ExtractionRun.status.in_(("queued", "running")))
    ).all()
    if not runs:
        return 0
    message = (
        "服务重启导致报文抽取中断；重试会从报文接收阶段完整重新执行，"
        "不支持从已处理分块断点续跑。"
    )
    finished_at = utc_now()
    for run in runs:
        run.status = "failed"
        run.error_message = message
        run.finished_at = finished_at
        stage_status = dict(run.stage_status or {})
        stage = dict(stage_status.get(run.current_stage) or {})
        stage["status"] = "failed"
        stage["error"] = message
        stage["execution_mode"] = "full_restart"
        stage["checkpoint_resume"] = False
        stage_status[run.current_stage] = stage
        run.stage_status = stage_status
        run.error_message = message
        report = db.get(Report, run.report_id)
        if report is not None:
            version = db.get(ReportVersion, run.report_version_id)
            if version is not None and report.current_version_id != version.id:
                version.status = "failed"
            report.parse_status = "failed"
            report.parse_error = message
    db.commit()
    return len(runs)


def _persist_extraction(
    db: Session,
    *,
    space_id: str,
    report: Report,
    version: ReportVersion,
    run: ExtractionRun,
    parsed: ParsedDocument,
    chunks,
    model_runner: StructuredModelRunner | None,
    reranker: EntityReranker | None,
    timezone: str,
    adapter_rule=None,
    lock_stack: ExitStack,
) -> tuple[dict[str, int], list[dict[str, Any]]]:
    projection_version = current_projection_version(
        db,
        space_id=space_id,
        graph_id=report.graph_id,
    )
    report_version_owners = {
        item.id: item.report_id
        for item in db.scalars(
            select(ReportVersion).where(ReportVersion.report_id == report.id)
        ).all()
    }
    rule_profile = (run.stage_status or {}).get("rule_profile") or {}
    extraction_warnings: list[dict[str, Any]] = []
    extraction_warnings.extend(
        (run.stage_status or {}).get("segment", {}).get("warnings") or []
    )
    ocr_requires_review = bool(parsed.metadata.get("ocr_used"))
    from ..task_executors import (
        db_work_slot,
        db_write_slot,
        llm_call_slot,
        pause_db_slots,
    )
    fallback_reason = str(rule_profile.get("fallback_reason") or "").strip()
    if fallback_reason:
        extraction_warnings.append(
            {
                "code": "model_rule_fallback",
                "message": fallback_reason,
            }
        )
    terms = [
        LexiconTerm(
            surface_form=item.surface_form,
            canonical_meaning=item.canonical_meaning,
            entity_type=item.entity_type,
            aliases=tuple(item.aliases or []),
            abbreviations=tuple(item.abbreviations or []),
            scope=item.scope,
        )
        for item in active_terms(db, space_id, scope=report.security_scope)
    ]
    structured_rule_pack = compile_rule_metadata(
        db,
        space_id=space_id,
        rule_metadata=rule_profile,
    )
    rule_extractor = RuleBasedExtractor(terms)
    model_extractor = (
        StructuredModelExtractor(model_runner) if model_runner is not None else None
    )
    if model_extractor is not None:
        if report.classification == "top_secret" and os.getenv(
            "REPORT_GRAPH_ALLOW_TOP_SECRET_MODEL", "false"
        ).lower() not in {"1", "true", "yes"}:
            raise PermissionError("绝密报文默认禁止调用外部模型")
        audit(
            db,
            space_id=space_id,
            viewer=Viewer(
                subject=report.owner_subject or "system:report-graph",
                is_admin=True,
            ),
            action="report.model.call",
            target_type="report",
            target_id=report.id,
            detail={
                "model_version": run.model_version,
                "prompt_version": run.prompt_version,
                "classification": report.classification,
                "chunks": len(chunks),
            },
        )

    def model_extract_with_slot(chunk) -> ExtractionBundle:
        assert model_extractor is not None
        last_error: Exception | None = None
        for attempt in range(3):
            try:
                with llm_call_slot():
                    result = model_extractor.extract(chunk)
                increment("llm_call_success")
                return result
            except (PermissionError, ValueError):
                increment("llm_call_failed")
                raise
            except Exception as error:
                last_error = error
                increment("llm_call_retry" if attempt < 2 else "llm_call_failed")
                if attempt < 2:
                    time.sleep(0.3 * (2**attempt))
        assert last_error is not None
        raise last_error

    def extract_chunk(chunk) -> ExtractionBundle:
        if parsed.deterministic_records:
            deterministic_bundle = build_deterministic_bundle(
                chunk,
                parsed.deterministic_records,
            )
            if adapter_rule is not None and adapter_rule.structured_pack is not None:
                return apply_structured_rule_pack(
                    deterministic_bundle,
                    chunk,
                    adapter_rule.structured_pack,
                    preserve_base=True,
                )
            return deterministic_bundle

        def extract_rules() -> ExtractionBundle:
            with _EXTRACTION_SLOTS:
                base_bundle = (
                    ExtractionBundle()
                    if structured_rule_pack is not None
                    and structured_rule_pack.application_mode == "replace"
                    else rule_extractor.extract(chunk)
                )
                if structured_rule_pack is None:
                    return base_bundle
                return apply_structured_rule_pack(
                    base_bundle,
                    chunk,
                    structured_rule_pack,
                )

        bundle = EXTRACTION_CACHE.get_or_create(
            (
                "rules",
                chunk.text_hash,
                version.lexicon_version,
                version.ontology_version,
                rule_extractor.version,
                str(rule_profile.get("checksum") or ""),
                str(rule_profile.get("version") or ""),
                structured_rule_pack.application_mode
                if structured_rule_pack is not None
                else "",
            ),
            extract_rules,
        )
        assert isinstance(bundle, ExtractionBundle)
        if model_extractor is not None:
            try:
                rule_bundle = bundle
                bundle = EXTRACTION_CACHE.get_or_create(
                    (
                        "model",
                        chunk.text_hash,
                        version.model_version,
                        version.prompt_version,
                        version.lexicon_version,
                        version.ontology_version,
                        rule_extractor.version,
                        str(rule_profile.get("checksum") or ""),
                        str(rule_profile.get("version") or ""),
                    ),
                    lambda: combine_model_and_rules(
                        rule_bundle,
                        model_extract_with_slot(chunk),
                    ),
                )
                assert isinstance(bundle, ExtractionBundle)
            except Exception as error:
                if rule_profile.get("source") == "user":
                    raise RuntimeError(
                        "用户规则必须由模型执行，当前分块模型抽取失败；"
                        "为避免错误改用内置规则，本次运行已终止。"
                        f"{type(error).__name__}: {error}"
                    ) from error
                extraction_warnings.append(
                    {
                        "code": "model_extraction_fallback",
                        "chunk_index": chunk.chunk_index,
                        "message": (
                            "模型抽取失败，当前分块已回退到平台内置规则："
                            f"{type(error).__name__}: {error}"
                        ),
                    }
                )
        bundle, dropped_non_entities = _canonicalize_bundle(bundle)
        if dropped_non_entities:
            extraction_warnings.append(
                {
                    "code": "non_canonical_entities_filtered",
                    "chunk_index": chunk.chunk_index,
                    "count": dropped_non_entities,
                    "message": (
                        "已过滤时间、航速、方位、原文短语等非规范实体；"
                        "这些内容继续作为事实属性或证据保留。"
                    ),
                }
            )
        issues = validate_bundle(bundle)
        errors = [item for item in issues if item.severity == "error"]
        if errors:
            raise ValueError(
                "抽取候选校验失败：" + "；".join(item.message for item in errors)
            )
        return bundle

    _set_stage(
        run,
        "extract_relations_events",
        "running",
        completed_chunks=0,
        total_chunks=len(chunks),
        workers=min(EXTRACTION_WORKERS, max(1, len(chunks))),
        global_worker_limit=REPORT_GRAPH_EXTRACTION_WORKERS_TOTAL,
        batch_size=EXTRACTION_BATCH_SIZE,
    )
    _raise_if_cancelled(db, run)
    with pause_db_slots():
        with ThreadPoolExecutor(
            max_workers=min(EXTRACTION_WORKERS, max(1, len(chunks))),
            thread_name_prefix="report-graph-extract",
        ) as executor:
            extracted: list[ExtractionBundle] = []
            for batch_start in range(0, len(chunks), EXTRACTION_BATCH_SIZE):
                _raise_if_cancelled(db, run)
                batch = chunks[batch_start : batch_start + EXTRACTION_BATCH_SIZE]
                extracted.extend(executor.map(extract_chunk, batch))
                completed = len(extracted)
                _set_stage(
                    run,
                    "extract_relations_events",
                    "running",
                    completed_chunks=completed,
                    total_chunks=len(chunks),
                    progress=round(completed / max(1, len(chunks)), 4),
                )
                db.commit()
    _raise_if_cancelled(db, run)
    bundles = {
        chunk.chunk_index: bundle
        for chunk, bundle in zip(chunks, extracted, strict=True)
    }
    from .locks import acquire_graph_write_lock

    with pause_db_slots():
        acquire_graph_write_lock(
            db,
            space_id=space_id,
            graph_id=report.graph_id,
            owner_key=run.id,
        )
    # Keep one global lock order: graph write lock, then database write
    # slots. Entering the slots before the graph lock lets four workers hold
    # every write slot while the fifth owns the graph lock and waits for a
    # slot, which deadlocks the batch.
    lock_stack.enter_context(db_work_slot())
    lock_stack.enter_context(db_write_slot())
    # End any earlier transaction so MySQL REPEATABLE READ does not keep a
    # stale entity snapshot while this graph writer waited on the lock.
    db.commit()
    clear_alignment_cache(db, space_id=space_id, graph_id=report.graph_id)
    chunk_rows: dict[int, ReportChunk] = {}
    for chunk in chunks:
        _raise_if_cancelled(db, run)
        row = ReportChunk(
            space_id=space_id,
            report_id=report.id,
            report_version_id=version.id,
            extraction_run_id=run.id,
            chunk_index=chunk.chunk_index,
            page_start=chunk.page_start,
            page_end=chunk.page_end,
            paragraph_start=chunk.paragraph_start,
            paragraph_end=chunk.paragraph_end,
            char_start=chunk.char_start,
            char_end=chunk.char_end,
            text=chunk.text,
            text_hash=chunk.text_hash,
            chunk_metadata=chunk.metadata,
        )
        db.add(row)
        db.flush()
        chunk_rows[chunk.chunk_index] = row
        _queue_projection(
            db,
            outbox_event(
                space_id=space_id,
                projection_version=projection_version,
                aggregate_type="report_chunk",
                aggregate_id=row.id,
                operation="upsert",
                version=1,
                payload=chunk_projection_payload(
                    row,
                    graph_id=report.graph_id,
                ),
            ),
            known_new=True,
        )
    _queue_projection(
        db,
        outbox_event(
            space_id=space_id,
            projection_version=projection_version,
            aggregate_type="report",
            aggregate_id=report.id,
            operation="upsert",
            version=version.version_number,
            payload=report_projection_payload(
                report,
                version_number=version.version_number,
            ),
        ),
    )
    _set_stage(run, "extract_mentions", "success", chunks=len(chunks))
    _set_stage(
        run,
        "extract_relations_events",
        "success",
        chunk_count=len(chunks),
    )

    mention_map: dict[tuple[int, str], tuple[EntityMention, Entity, Evidence]] = {}
    entity_alignment_cache: dict[tuple[str, str, str], Any] = {}
    seen_aliases: set[tuple[str, str]] = set()
    seen_entities: set[str] = set()
    aligned_entity_ids: set[str] = set()
    evidence_count = 0
    for chunk in chunks:
        _raise_if_cancelled(db, run)
        chunk_row = chunk_rows[chunk.chunk_index]
        for mention in bundles[chunk.chunk_index].mentions:
            evidence = _create_evidence(
                db,
                space_id=space_id,
                report=report,
                version=version,
                run=run,
                chunk=chunk_row,
                quote=mention.evidence.quote,
                local_start=mention.evidence.char_start,
                local_end=mention.evidence.char_end,
                page_number=mention.evidence.page_number,
                paragraph_number=mention.evidence.paragraph_number,
            )
            evidence_count += 1
            _queue_projection(
                db,
                outbox_event(
                    space_id=space_id,
                    projection_version=projection_version,
                    aggregate_type="evidence",
                    aggregate_id=evidence.id,
                    operation="upsert",
                    version=1,
                    payload=evidence_projection_payload(
                        evidence,
                        graph_id=report.graph_id,
                    ),
                ),
                known_new=True,
            )
            alignment_surface = str(
                mention.attributes.get("canonical_surface") or mention.surface
            )
            alignment_key = (
                mention.candidate_type,
                alignment_surface,
                identity_signature(
                    attributes=mention.attributes,
                    entity_type=mention.candidate_type,
                ),
            )
            alignment = entity_alignment_cache.get(alignment_key)
            if alignment is None:
                alignment = align_entity(
                    db,
                    space_id=space_id,
                    graph_id=report.graph_id,
                    surface=alignment_surface,
                    entity_type=mention.candidate_type,
                    extraction_confidence=mention.confidence,
                    reranker=reranker,
                    attributes=mention.attributes,
                )
                entity_alignment_cache[alignment_key] = alignment
            entity = alignment.entity
            if mention.attributes.get("deterministic"):
                entity.status = "active"
                entity.review_status = "approved"
            public_attributes = {
                key: value
                for key, value in mention.attributes.items()
                if key
                not in {
                    "normalized",
                    "lexicon",
                    "canonical_surface",
                    "lexicon_alternatives",
                }
            }
            if public_attributes:
                merged_attributes = dict(entity.attributes_json or {})
                for key, value in public_attributes.items():
                    if key == "extracted_attributes" and isinstance(value, dict):
                        extracted = dict(merged_attributes.get(key) or {})
                        for attribute_key, entries in value.items():
                            existing = extracted.get(attribute_key)
                            current_entries = (
                                list(existing)
                                if isinstance(existing, list)
                                else [existing]
                                if existing
                                else []
                            )
                            incoming_entries = (
                                entries
                                if isinstance(entries, list)
                                else [entries]
                                if entries
                                else []
                            )
                            for entry in incoming_entries:
                                if entry not in current_entries:
                                    current_entries.append(entry)
                            extracted[attribute_key] = current_entries
                        merged_attributes[key] = extracted
                    else:
                        merged_attributes[key] = value
                stored_attribute_evidence = merged_attributes.get(
                    "_attribute_evidence"
                )
                attribute_evidence: dict[str, list[Any]] = {}
                if isinstance(stored_attribute_evidence, dict):
                    for attribute_name, entries in stored_attribute_evidence.items():
                        if isinstance(entries, list):
                            attribute_evidence[str(attribute_name)] = entries[
                                -ATTRIBUTE_EVIDENCE_PER_ATTRIBUTE_LIMIT:
                            ]
                for attribute_name in public_attributes:
                    if attribute_name in {
                        "_attribute_evidence",
                        "extracted_attributes",
                    }:
                        continue
                    entries = list(attribute_evidence.get(attribute_name) or [])[
                        -ATTRIBUTE_EVIDENCE_PER_ATTRIBUTE_LIMIT:
                    ]
                    if not any(
                        entry.get("evidence_id") == evidence.id
                        for entry in entries
                        if isinstance(entry, dict)
                    ):
                        entries.append(
                            {
                                "evidence_id": evidence.id,
                                "quote": evidence.quote,
                                "char_start": evidence.char_start,
                                "char_end": evidence.char_end,
                                "page_number": evidence.page_number,
                                "paragraph_number": evidence.paragraph_number,
                            }
                        )
                    if len(entries) > ATTRIBUTE_EVIDENCE_PER_ATTRIBUTE_LIMIT:
                        entries = entries[-ATTRIBUTE_EVIDENCE_PER_ATTRIBUTE_LIMIT:]
                    attribute_evidence[attribute_name] = entries
                if attribute_evidence:
                    merged_attributes["_attribute_evidence"] = attribute_evidence
                entity.attributes_json = merged_attributes
            alias_key = (entity.id, mention.surface)
            if alias_key not in seen_aliases:
                ensure_alias(
                    db,
                    space_id=space_id,
                    graph_id=report.graph_id,
                    entity=entity,
                    surface=mention.surface,
                    confidence=alignment.confidence or mention.confidence,
                    lexicon_version=version.lexicon_version,
                )
                seen_aliases.add(alias_key)
            mention_status = (
                "approved" if entity.review_status == "approved" else "review"
            )
            mention_row = EntityMention(
                space_id=space_id,
                report_id=report.id,
                report_version_id=version.id,
                extraction_run_id=run.id,
                chunk_id=chunk_row.id,
                surface_form=mention.surface,
                candidate_types=list(mention.candidate_types),
                normalized_form=str(
                    mention.attributes.get("normalized") or mention.surface
                ),
                attributes_json=mention.attributes,
                entity_id=entity.id,
                alignment_method=alignment.method,
                alignment_confidence=alignment.confidence,
                confidence=mention.confidence,
                evidence_id=evidence.id,
                status=mention_status,
            )
            db.add(mention_row)
            db.flush()
            db.add(
                EntityMentionEvidence(
                    mention_id=mention_row.id,
                    evidence_id=evidence.id,
                )
            )
            mention_map[(chunk.chunk_index, mention.mention_id)] = (
                mention_row,
                entity,
                evidence,
            )
            aligned_entity_ids.add(entity.id)
            if (
                entity.id not in seen_entities
                and entity.status == "active"
                and entity.review_status == "approved"
            ):
                _queue_entity(
                    db,
                    entity,
                    space_id=space_id,
                    projection_version=projection_version,
                )
                seen_entities.add(entity.id)

    _set_stage(
        run,
        "align_entities",
        "success",
        entities=len(aligned_entity_ids),
    )
    for alias in db.scalars(
        select(EntityAlias).where(
            EntityAlias.space_id == space_id,
            EntityAlias.entity_id.in_(seen_entities),
            EntityAlias.review_status == "approved",
        )
    ).all():
        _queue_projection(
            db,
            outbox_event(
                space_id=space_id,
                projection_version=projection_version,
                aggregate_type="alias",
                aggregate_id=alias.id,
                operation="upsert",
                version=1,
                payload=alias_projection_payload(alias),
            ),
        )
    event_by_relation: dict[tuple[int, str], ReportEvent] = {}
    aligned_event_ids: set[str] = set()
    for chunk in chunks:
        bundle = bundles[chunk.chunk_index]
        for event_candidate in bundle.events:
            relation = next(
                (
                    item
                    for item in bundle.relations
                    if item.relation_id in event_candidate.relation_ids
                ),
                None,
            )
            participant_ids = event_candidate.participant_mention_ids
            event_time_expression = _relation_time_expression(
                relation if relation is not None else event_candidate,
                chunk.text,
            )
            event_time_evidence = (
                relation.evidence
                if relation is not None
                else event_candidate.evidence
            )
            time = _parse_time_cached(
                _contextual_time_expression(
                    event_time_expression,
                    event_time_evidence,
                    chunk.text,
                ),
                report.issued_at or report.received_at,
                timezone=timezone,
            )
            participant_entities = [
                mention_map[(chunk.chunk_index, item)][1]
                for item in participant_ids
                if (chunk.chunk_index, item) in mention_map
            ]
            location_entity = (
                mention_map[(chunk.chunk_index, event_candidate.location_mention_id)][1]
                if event_candidate.location_mention_id
                and (chunk.chunk_index, event_candidate.location_mention_id)
                in mention_map
                else None
            )
            evidence_lookup = (
                mention_map.get((chunk.chunk_index, participant_ids[0]))
                if participant_ids
                else None
            )
            if evidence_lookup is None and event_candidate.location_mention_id:
                evidence_lookup = mention_map.get(
                    (chunk.chunk_index, event_candidate.location_mention_id)
                )
            evidence = (
                evidence_lookup[2]
                if evidence_lookup is not None
                else _create_evidence(
                    db,
                    space_id=space_id,
                    report=report,
                    version=version,
                    run=run,
                    chunk=chunk_rows[chunk.chunk_index],
                    quote=event_candidate.evidence.quote,
                    local_start=event_candidate.evidence.char_start,
                    local_end=event_candidate.evidence.char_end,
                    page_number=event_candidate.evidence.page_number,
                    paragraph_number=event_candidate.evidence.paragraph_number,
                )
            )
            _predicate, canonical_event_type, _inverse = resolve_predicate(
                db,
                space_id,
                relation.predicate_raw if relation is not None else "",
            )
            explicit_event_type = str(
                event_candidate.attributes.get("event_type") or ""
            ).strip()
            if explicit_event_type:
                canonical_event_type = explicit_event_type
            aligned_event = align_event(
                db,
                space_id=space_id,
                graph_id=report.graph_id,
                event_type=canonical_event_type or event_candidate.event_type,
                title=event_candidate.title,
                time_start=time.normalized_start,
                time_end=time.normalized_end,
                location_entity_id=location_entity.id if location_entity else None,
                participant_entity_ids=[item.id for item in participant_entities],
                evidence_id=evidence.id,
                confidence=event_candidate.confidence,
                attributes=event_candidate.attributes,
                time_granularity=time.granularity,
                time_precision=time.time_precision,
                validity_state=time.validity_state,
                allow_auto_merge=bool(participant_entities or location_entity)
                and not ocr_requires_review
                and all(
                    item.review_status == "approved" for item in participant_entities
                )
                and (
                    location_entity is None
                    or location_entity.review_status == "approved"
                ),
            )
            if not aligned_event.merged:
                record_fact_revision(
                    db,
                    target=aligned_event.event,
                    change_type="initial",
                    changed_fields=("time_start", "time_end", "event_type", "title"),
                    changed_by="system:report-graph",
                    change_reason="事件首次抽取",
                    evidence_ids=[evidence.id],
                    report_version_id=version.id,
                    initial=True,
                )
            if (
                any(item.review_status != "approved" for item in participant_entities)
                or (
                    location_entity is not None
                    and location_entity.review_status != "approved"
                )
                or (not participant_entities and location_entity is None)
                or ocr_requires_review
            ):
                aligned_event.event.status = "review"
                aligned_event.event.review_status = "pending"
            if aligned_event.event.review_status == "approved":
                _queue_event(
                    db,
                    aligned_event.event,
                    space_id=space_id,
                    projection_version=projection_version,
                )
            for relation_id in event_candidate.relation_ids:
                event_by_relation[(chunk.chunk_index, relation_id)] = (
                    aligned_event.event
                )
            aligned_event_ids.add(aligned_event.event.id)
    _set_stage(
        run,
        "normalize_time",
        "success",
        events=len(aligned_event_ids),
    )
    _set_stage(run, "align_relations", "running")

    assertion_count = 0
    relation_count = 0
    review_count = 0
    candidate_count = 0
    queued_assertions: set[str] = set()
    fact_keys_to_refresh: set[str] = set()
    relation_alignment_cache: dict[tuple[str, str, str], Any] = {}
    for chunk in chunks:
        _raise_if_cancelled(db, run)
        bundle = bundles[chunk.chunk_index]
        for relation in bundle.relations:
            if is_derived_state_predicate(relation.predicate_raw) or is_derived_state_predicate(
                relation.evidence.quote
            ):
                extraction_warnings.append(
                    {
                        "code": "derived_state_not_relation",
                        "chunk_index": chunk.chunk_index,
                        "message": (
                            f"“{relation.evidence.quote[:80]}”属于准备/推导型状态，"
                            "不作为关系抽取结果保存。"
                        ),
                    }
                )
                continue
            subject_lookup = mention_map.get(
                (chunk.chunk_index, relation.subject_mention_id)
            )
            object_lookup = mention_map.get(
                (chunk.chunk_index, relation.object_mention_id)
            )
            if subject_lookup is None or object_lookup is None:
                continue
            raw_subject_mention, raw_subject, raw_subject_evidence = subject_lookup
            raw_object_mention, raw_object, raw_object_evidence = object_lookup
            relation_alignment_key = (
                relation.predicate_raw,
                raw_subject.entity_type,
                raw_object.entity_type,
            )
            relation_alignment = relation_alignment_cache.get(relation_alignment_key)
            if relation_alignment is None:
                relation_alignment = align_relation(
                    db,
                    space_id=space_id,
                    predicate_raw=relation.predicate_raw,
                    subject=raw_subject,
                    obj=raw_object,
                )
                relation_alignment_cache[relation_alignment_key] = relation_alignment
            if relation_alignment.inverse_applied:
                subject_mention, subject, evidence = object_lookup
                object_mention, obj, object_evidence = subject_lookup
            else:
                subject_mention, subject, evidence = subject_lookup
                object_mention, obj, object_evidence = object_lookup
            time_expression = _relation_time_expression(
                relation,
                chunk.text,
            )
            relation_status = (
                "aligned"
                if relation_alignment.status == "aligned"
                and not ocr_requires_review
                else "review"
            )
            relation_row = RelationMention(
                space_id=space_id,
                report_id=report.id,
                chunk_id=chunk_rows[chunk.chunk_index].id,
                subject_mention_id=raw_subject_mention.id,
                predicate_raw=relation.predicate_raw,
                canonical_predicate=relation_alignment.canonical_name,
                inverse_applied=relation_alignment.inverse_applied,
                object_mention_id=raw_object_mention.id,
                time_expression=time_expression,
                modality=relation.modality,
                confidence=relation.confidence,
                evidence_id=evidence.id,
                status=relation_status,
            )
            db.add(relation_row)
            db.flush()
            db.add(
                RelationMentionEvidence(
                    relation_mention_id=relation_row.id,
                    evidence_id=evidence.id,
                )
            )
            relation_count += 1
            if relation_alignment.predicate is None:
                review_count += 1
                continue
            time = _parse_time_cached(
                _contextual_time_expression(
                    time_expression,
                    relation.evidence,
                    chunk.text,
                ),
                report.issued_at or report.received_at,
                timezone=timezone,
            )
            event = event_by_relation.get((chunk.chunk_index, relation.relation_id))
            roles = dict(relation.roles)
            role_digest = sha256(
                json.dumps(roles, sort_keys=True).encode("utf-8")
            ).hexdigest()
            fact_key = sha256(
                "\0".join(
                    (
                        subject.id,
                        relation_alignment.predicate.id,
                        obj.id,
                        event.id if event else "",
                        time.normalized_start.isoformat()
                        if time.normalized_start
                        else "",
                        time.normalized_end.isoformat() if time.normalized_end else "",
                        role_digest,
                    )
                ).encode("utf-8")
            ).hexdigest()
            assertion_key = sha256(
                "\0".join(
                    (
                        fact_key,
                        relation.modality,
                        relation.source_stance,
                        "",
                    )
                ).encode("utf-8")
            ).hexdigest()
            assertion = db.scalar(
                select(Assertion)
                .where(
                    Assertion.space_id == space_id,
                    Assertion.graph_id == report.graph_id,
                    Assertion.assertion_key == assertion_key,
                )
                .limit(1)
            )
            assertion = resolve_current_assertion(db, assertion)
            legacy_published = None
            if assertion is None or assertion.status != "published":
                legacy_published = _find_legacy_published_assertion(
                    db,
                    space_id=space_id,
                    graph_id=report.graph_id,
                    report_version_id=version.id,
                    subject_entity_id=subject.id,
                    predicate_id=relation_alignment.predicate.id,
                    object_entity_id=obj.id,
                    event_id=event.id if event else None,
                    modality=relation.modality,
                    source_stance=relation.source_stance,
                    exclude_id=assertion.id if assertion is not None else "",
                )
            status = _assertion_status(
                confidence=relation.confidence,
                aligned=relation_alignment.status == "aligned",
                entities_approved=(
                    subject.review_status == "approved"
                    and obj.review_status == "approved"
                ),
                modality=relation.modality,
            )
            if ocr_requires_review:
                status = "review"
            if legacy_published is not None:
                status = "published"
            if assertion is None:
                assertion = Assertion(
                    space_id=space_id,
                    graph_id=report.graph_id,
                    subject_entity_id=subject.id,
                    predicate_id=relation_alignment.predicate.id,
                    object_entity_id=obj.id,
                    event_id=event.id if event else None,
                    extraction_run_id=run.id,
                    report_version_id=version.id,
                    valid_from=time.valid_from,
                    valid_to=time.valid_to,
                    occurred_at=time.occurred_at,
                    observed_at=time.observed_at,
                    reported_at=time.reported_at,
                    processed_at=time.processed_at,
                    lower_bound=time.lower_bound,
                    upper_bound=time.upper_bound,
                    validity_state=time.validity_state,
                    time_precision=time.time_precision,
                    time_granularity=time.granularity,
                    timezone=time.timezone,
                    time_raw_text=time.raw_text,
                    time_inferred_by=time.inferred_by,
                    modality=relation.modality,
                    source_stance=relation.source_stance,
                    reported_source=(
                        "本报文"
                        if relation.source_stance == "own_assessment"
                        else relation.source_stance
                    ),
                    certainty=relation.certainty,
                    confidence=relation.confidence,
                    credibility=relation.credibility,
                    status=status,
                    evidence_count=1,
                    support_count=(
                        1
                        if relation.modality != "denied"
                        and relation.source_stance != "denied"
                        else 0
                    ),
                    contradict_count=(
                        1
                        if relation.modality == "denied"
                        or relation.source_stance == "denied"
                        else 0
                    ),
                    assertion_key=assertion_key,
                    fact_key=fact_key,
                    relation_role_digest=role_digest,
                    version=1,
                    graph_sync_status="pending",
                )
                db.add(assertion)
                db.flush()
                record_fact_revision(
                    db,
                    target=assertion,
                    change_type="initial",
                    changed_fields=(
                        "subject_entity_id",
                        "predicate_id",
                        "object_entity_id",
                        "event_id",
                        "valid_from",
                        "valid_to",
                        "occurred_at",
                    ),
                    changed_by=(report.owner_subject or "system:report-graph"),
                    change_reason="关系首次抽取",
                    initial=True,
                )
                assertion_count += 1
            else:
                if (
                    report_version_owners.get(assertion.report_version_id) == report.id
                    and assertion.report_version_id != version.id
                ):
                    assertion.report_version_id = version.id
                    assertion.extraction_run_id = run.id
                    assertion.superseded_at = None
                    if status == "published":
                        assertion.status = "published"
                assertion.evidence_count += 1
                if relation.modality == "denied" or relation.source_stance == "denied":
                    assertion.contradict_count += 1
                else:
                    assertion.support_count += 1
                if status == "published" and assertion.status != "published":
                    assertion.status = "published"
                    assertion.version += 1
                    assertion.graph_sync_status = "pending"
                    _queue_assertion(
                        db,
                        assertion,
                        space_id=space_id,
                        projection_version=projection_version,
                    )
            if legacy_published is not None:
                legacy_published.status = "withdrawn"
                legacy_published.version += 1
                legacy_published.graph_sync_status = "pending"
                _queue_delete(
                    db,
                    space_id=space_id,
                    graph_id=report.graph_id,
                    aggregate_type="assertion",
                    aggregate_id=legacy_published.id,
                    version=legacy_published.version,
                    projection_version=projection_version,
                )
            existing_link = db.scalar(
                select(AssertionEvidence.assertion_id)
                .where(
                    AssertionEvidence.assertion_id == assertion.id,
                    AssertionEvidence.evidence_id == evidence.id,
                )
                .limit(1)
            )
            if existing_link is None:
                db.add(
                    AssertionEvidence(
                        assertion_id=assertion.id,
                        evidence_id=evidence.id,
                    )
                )
            existing_relation_link = db.scalar(
                select(AssertionRelationMention.assertion_id)
                .where(
                    AssertionRelationMention.assertion_id == assertion.id,
                    AssertionRelationMention.relation_mention_id == relation_row.id,
                )
                .limit(1)
            )
            if existing_relation_link is None:
                db.add(
                    AssertionRelationMention(
                        assertion_id=assertion.id,
                        relation_mention_id=relation_row.id,
                    )
                )
            for role_name, mention_id in roles.items():
                role_entity_lookup = mention_map.get((chunk.chunk_index, mention_id))
                if role_entity_lookup is None:
                    continue
                role_entity = role_entity_lookup[1]
                exists = db.scalar(
                    select(AssertionRole.id)
                    .where(
                        AssertionRole.assertion_id == assertion.id,
                        AssertionRole.role_name == role_name,
                        AssertionRole.entity_id == role_entity.id,
                    )
                    .limit(1)
                )
                if exists is None:
                    db.add(
                        AssertionRole(
                            assertion_id=assertion.id,
                            role_name=role_name,
                            entity_id=role_entity.id,
                            value={},
                        )
                    )
            fact_keys_to_refresh.add(fact_key)
            if (
                assertion.status == "published"
                and assertion.id not in queued_assertions
            ):
                if _queue_assertion(
                    db,
                    assertion,
                    space_id=space_id,
                    projection_version=projection_version,
                ):
                    queued_assertions.add(assertion.id)
            if assertion.status == "published":
                assertion.graph_sync_status = "pending"
                _queue_time_point(
                    db,
                    space_id=space_id,
                    graph_id=report.graph_id,
                    projection_version=projection_version,
                    value=time.occurred_at or time.valid_from,
                    granularity=time.granularity,
                )
            elif assertion.status == "review":
                review_count += 1
            else:
                candidate_count += 1
    db.flush()
    for fact_key in sorted(fact_keys_to_refresh):
        affected_assertions = _refresh_fact_conflict_counts(
            db,
            space_id=space_id,
            graph_id=report.graph_id,
            fact_key=fact_key,
        )
        for affected in affected_assertions:
            if affected.status != "published":
                continue
            affected.version += 1
            affected.graph_sync_status = "pending"
            if affected.id not in queued_assertions and _queue_assertion(
                db,
                affected,
                space_id=space_id,
                projection_version=projection_version,
            ):
                queued_assertions.add(affected.id)
    coalesced = coalesce_graph_assertions(
        db,
        space_id=space_id,
        graph_id=report.graph_id,
        projection_version=projection_version,
    )
    queued_assertions.update(coalesced["merged_into"].values())
    _raise_if_cancelled(db, run)
    _set_stage(
        run,
        "align_relations",
        "success",
        relations=relation_count,
        assertions=assertion_count,
    )
    _set_stage(run, "validate_facts", "success", review=review_count)
    counts = {
        "chunks": len(chunks),
        "entity_mentions": len(mention_map),
        "entities": len(aligned_entity_ids),
        "relations": relation_count,
        "assertions": assertion_count,
        "events": len(aligned_event_ids),
        "evidence": evidence_count,
        "review_items": review_count,
        "candidates": candidate_count,
    }
    verified_no_data = bool(
        ((run.stage_status or {}).get("segment") or {}).get("no_data")
    )
    if (
        counts["entity_mentions"] <= 0
        and counts["events"] <= 0
        and not verified_no_data
    ):
        raise ValueError("抽取未识别到任何实体或事件，已终止本次运行。")
    if (
        counts["events"] <= 0
        and counts["relations"] <= 0
        and not verified_no_data
    ):
        extraction_warnings.append(
            {
                "code": "entities_without_facts",
                "message": (
                    "本次仅识别到实体及证据，未形成可审核关系或事件；"
                    "实体已保留，建议补充更清晰的报文内容后重试。"
                ),
            }
        )
    _set_stage(run, "persist", "success", counts=counts)
    _set_stage(
        run,
        "outbox",
        "success",
        entities=len(seen_entities),
        assertions=len(queued_assertions),
    )
    warnings = (
        [
            {
                "code": "facts_require_review",
                "message": "中低置信度或类型约束未通过的关系保留在关系库，未进入图投影。",
                "count": review_count + candidate_count,
            }
        ]
        if review_count or candidate_count
        else []
    )
    observe_throughput("report_files", 1)
    observe_throughput("report_entities", counts["entities"])
    observe_throughput("report_relations", counts["relations"])
    observe_throughput("report_events", counts["events"])
    return counts, [*warnings, *extraction_warnings]


def _refresh_fact_conflict_counts(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    fact_key: str,
) -> list[Assertion]:
    if not fact_key:
        return []
    rows = list(
        db.scalars(
            select(Assertion).where(
                Assertion.space_id == space_id,
                Assertion.graph_id == graph_id,
                Assertion.fact_key == fact_key,
                Assertion.deleted_at.is_(None),
            )
        ).all()
    )
    if not rows:
        return []
    support = sum(max(0, item.support_count) for item in rows)
    contradict = sum(max(0, item.contradict_count) for item in rows)
    evidence_count = sum(max(0, item.evidence_count) for item in rows)
    for item in rows:
        item.support_count = support
        item.contradict_count = contradict
        item.evidence_count = evidence_count
    return rows


def _find_legacy_published_assertion(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    report_version_id: str,
    subject_entity_id: str,
    predicate_id: str,
    object_entity_id: str | None,
    event_id: str | None,
    modality: str,
    source_stance: str,
    exclude_id: str = "",
) -> Assertion | None:
    """Find the approved no-time fact replaced by a timestamped re-extraction."""
    filters = [
        Assertion.space_id == space_id,
        Assertion.graph_id == graph_id,
        Assertion.report_version_id == report_version_id,
        Assertion.subject_entity_id == subject_entity_id,
        Assertion.predicate_id == predicate_id,
        Assertion.object_entity_id == object_entity_id,
        Assertion.event_id == event_id,
        Assertion.modality == modality,
        Assertion.source_stance == source_stance,
        Assertion.status == "published",
        Assertion.occurred_at.is_(None),
        Assertion.valid_from.is_(None),
        Assertion.deleted_at.is_(None),
    ]
    if exclude_id:
        filters.append(Assertion.id != exclude_id)
    return db.scalar(
        select(Assertion)
        .where(*filters)
        .order_by(Assertion.created_at.desc(), Assertion.id.desc())
        .limit(1)
    )


def _assertion_status(
    *,
    confidence: float,
    aligned: bool,
    entities_approved: bool,
    modality: str = "actual",
) -> str:
    if modality == "planned":
        return "candidate"
    if aligned and entities_approved and confidence >= 0.9:
        status = "published"
    elif confidence >= 0.72:
        status = "review"
    else:
        status = "candidate"
    if modality in {"possible", "reported", "negated", "denied"}:
        return "review" if status == "published" else status
    return status


def _create_evidence(
    db: Session,
    *,
    space_id: str,
    report: Report,
    version: ReportVersion,
    run: ExtractionRun,
    chunk: ReportChunk,
    quote: str,
    local_start: int,
    local_end: int,
    page_number: int | None,
    paragraph_number: int | None,
) -> Evidence:
    evidence = Evidence(
        space_id=space_id,
        report_id=report.id,
        chunk_id=chunk.id,
        page_number=page_number or chunk.page_start,
        paragraph_number=paragraph_number or chunk.paragraph_start,
        char_start=chunk.char_start + local_start,
        char_end=chunk.char_start + local_end,
        quote=quote,
        extraction_model=run.model_version,
        extraction_version=run.pipeline_version,
        prompt_version=run.prompt_version,
        lexicon_version=run.lexicon_version,
        ontology_version=run.ontology_version,
    )
    db.add(evidence)
    db.flush()
    return evidence


def _queue_entity(
    db: Session,
    entity: Entity,
    *,
    space_id: str,
    projection_version: str = "",
) -> None:
    projection_version = projection_version or current_projection_version(
        db,
        space_id=space_id,
        graph_id=entity.graph_id,
    )
    existing = db.scalar(
        select(GraphOutbox.id)
        .where(
            GraphOutbox.space_id == space_id,
            GraphOutbox.projection_version == projection_version,
            GraphOutbox.aggregate_type == "entity",
            GraphOutbox.aggregate_id == entity.id,
            GraphOutbox.version == entity.version,
        )
        .limit(1)
    )
    if existing is not None:
        return
    db.add(
        outbox_event(
            space_id=space_id,
            projection_version=projection_version,
            aggregate_type="entity",
            aggregate_id=entity.id,
            operation="upsert",
            version=entity.version,
            payload=entity_projection_payload(entity),
        )
    )


def _queue_event(
    db: Session,
    event: ReportEvent,
    *,
    space_id: str,
    projection_version: str = "",
) -> None:
    projection_version = projection_version or current_projection_version(
        db,
        space_id=space_id,
        graph_id=event.graph_id,
    )
    existing = db.scalar(
        select(GraphOutbox.id)
        .where(
            GraphOutbox.space_id == space_id,
            GraphOutbox.projection_version == projection_version,
            GraphOutbox.aggregate_type == "event",
            GraphOutbox.aggregate_id == event.id,
            GraphOutbox.version == event.version,
        )
        .limit(1)
    )
    if existing is not None:
        return
    db.add(
        outbox_event(
            space_id=space_id,
            projection_version=projection_version,
            aggregate_type="event",
            aggregate_id=event.id,
            operation="upsert",
            version=event.version,
            payload={
                "space_id": space_id,
                "graph_id": event.graph_id,
                "id": event.id,
                "kind": "event",
                "event_type": event.event_type,
                "title": event.title,
                "time_start": event.time_start,
                "time_end": event.time_end,
                "validity_state": event.validity_state,
                "time_precision": event.time_precision,
                "asserted_at": event.asserted_at,
                "superseded_at": event.superseded_at,
                "revision_no": event.revision_no,
                "location_entity_id": event.location_entity_id,
                "participant_entity_ids": event.participant_entity_ids or [],
                "confidence": event.confidence,
                "version": event.version,
            },
        )
    )


def _queue_assertion(
    db: Session,
    assertion: Assertion,
    *,
    space_id: str,
    projection_version: str = "",
) -> bool:
    projection_version = projection_version or current_projection_version(
        db,
        space_id=space_id,
        graph_id=assertion.graph_id,
    )
    existing = db.scalar(
        select(GraphOutbox.id)
        .where(
            GraphOutbox.space_id == space_id,
            GraphOutbox.projection_version == projection_version,
            GraphOutbox.aggregate_type == "assertion",
            GraphOutbox.aggregate_id == assertion.id,
            GraphOutbox.version == assertion.version,
        )
        .limit(1)
    )
    if existing is not None:
        return False
    report_version = db.get(ReportVersion, assertion.report_version_id)
    evidence_ids = list(
        db.scalars(
            select(AssertionEvidence.evidence_id)
            .where(AssertionEvidence.assertion_id == assertion.id)
            .order_by(AssertionEvidence.evidence_id.asc())
        ).all()
    )
    db.add(
        outbox_event(
            space_id=space_id,
            projection_version=projection_version,
            aggregate_type="assertion",
            aggregate_id=assertion.id,
            operation="upsert",
            version=assertion.version,
            payload=assertion_projection_payload(
                assertion,
                predicate_name=(
                    db.get(Predicate, assertion.predicate_id).canonical_name
                    if db.get(Predicate, assertion.predicate_id)
                    else ""
                ),
                report_id=report_version.report_id if report_version else "",
                evidence_ids=evidence_ids,
            ),
        )
    )
    return True


def _queue_delete(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    aggregate_type: str,
    aggregate_id: str,
    version: int,
    projection_version: str = "",
) -> None:
    projection_version = projection_version or current_projection_version(
        db,
        space_id=space_id,
        graph_id=graph_id,
    )
    existing = db.scalar(
        select(GraphOutbox.id)
        .where(
            GraphOutbox.space_id == space_id,
            GraphOutbox.projection_version == projection_version,
            GraphOutbox.aggregate_type == aggregate_type,
            GraphOutbox.aggregate_id == aggregate_id,
            GraphOutbox.version == version,
        )
        .limit(1)
    )
    if existing is not None:
        return
    db.add(
        outbox_event(
            space_id=space_id,
            projection_version=projection_version,
            aggregate_type=aggregate_type,
            aggregate_id=aggregate_id,
            operation="delete",
            version=version,
            payload={
                "space_id": space_id,
                "graph_id": graph_id,
                "id": aggregate_id,
                "kind": aggregate_type,
                "deleted": True,
            },
        )
    )


def _queue_time_point(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    projection_version: str = "",
    value: datetime | None,
    granularity: str,
) -> None:
    if value is None:
        return
    projection_version = projection_version or current_projection_version(
        db,
        space_id=space_id,
        graph_id=graph_id,
    )
    time_id = sha256(
        f"{space_id}:{graph_id}:{value.isoformat()}:{granularity}".encode("utf-8")
    ).hexdigest()[:16]
    _queue_projection(
        db,
        outbox_event(
            space_id=space_id,
            projection_version=projection_version,
            aggregate_type="time_point",
            aggregate_id=time_id,
            operation="upsert",
            version=1,
            payload=time_point_projection_payload(
                space_id=space_id,
                graph_id=graph_id,
                time_id=time_id,
                value=value,
                granularity=granularity,
            ),
        ),
    )


def _queue_projection(
    db: Session,
    event: GraphOutbox,
    *,
    known_new: bool = False,
) -> bool:
    if known_new:
        db.add(event)
        return True
    existing = db.scalar(
        select(GraphOutbox.id)
        .where(
            GraphOutbox.space_id == event.space_id,
            GraphOutbox.projection_version == event.projection_version,
            GraphOutbox.aggregate_type == event.aggregate_type,
            GraphOutbox.aggregate_id == event.aggregate_id,
            GraphOutbox.version == event.version,
        )
        .limit(1)
    )
    if existing is not None:
        return False
    db.add(event)
    return True
