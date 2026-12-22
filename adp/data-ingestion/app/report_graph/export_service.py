# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import csv
import json
import re
import zipfile
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from ..config import STORAGE_DIR
from ..models import utc_now
from ..storage import storage
from .models import (
    Assertion,
    AssertionEvidence,
    Entity,
    EntityAlias,
    EntityMention,
    Evidence,
    ExtractionRun,
    Predicate,
    Report,
    ReportChunk,
    ReportEvent,
    ReportExportTask,
    ReportVersion,
    ReviewDecision,
)
from ..query_safety import ordered_models
from .warning_policy import visible_report_warnings


REPORT_EXPORT_RETENTION_DAYS = 7
_SAFE_NAME = re.compile(r"[^a-zA-Z0-9._-]+")


def _safe_name(value: str, fallback: str = "report-export") -> str:
    name = _SAFE_NAME.sub("_", str(value or "").strip()).strip("._")
    return name[:120] or fallback


def _json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_value(item) for item in value]
    return value


def _flat_value(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (dict, list, tuple, set)):
        return json.dumps(_json_value(value), ensure_ascii=False, sort_keys=True)
    return value


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    flattened = [
        {key: _flat_value(value) for key, value in row.items()}
        for row in rows
    ]
    fieldnames: list[str] = []
    seen: set[str] = set()
    for row in flattened:
        for key in row:
            if key not in seen:
                seen.add(key)
                fieldnames.append(key)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        if fieldnames:
            writer.writeheader()
            writer.writerows(flattened)


def _write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(
                json.dumps(_json_value(row), ensure_ascii=False, separators=(",", ":"))
                + "\n"
            )


def _sheet_title(value: str, used: set[str]) -> str:
    base = re.sub(r"[\[\]:*?/\\]", "_", value).strip() or "Sheet"
    base = base[:31]
    candidate = base
    index = 2
    while candidate.casefold() in used:
        suffix = f"_{index}"
        candidate = f"{base[:31 - len(suffix)]}{suffix}"
        index += 1
    used.add(candidate.casefold())
    return candidate


def _write_xlsx(
    path: Path,
    sheets: list[tuple[str, list[dict[str, Any]]]],
) -> None:
    from openpyxl import Workbook

    path.parent.mkdir(parents=True, exist_ok=True)
    workbook = Workbook(write_only=True)
    used: set[str] = set()
    for title, rows in sheets:
        sheet = workbook.create_sheet(_sheet_title(title, used))
        flattened = [
            {key: _flat_value(value) for key, value in row.items()}
            for row in rows
        ]
        fieldnames: list[str] = []
        seen: set[str] = set()
        for row in flattened:
            for key in row:
                if key not in seen:
                    seen.add(key)
                    fieldnames.append(key)
        sheet.append(fieldnames)
        for row in flattened:
            sheet.append([row.get(field, "") for field in fieldnames])
    workbook.save(path)


def _copy_storage_to_zip(
    archive: zipfile.ZipFile,
    uri: str,
    arcname: str,
) -> bool:
    if not uri or not storage.exists(uri):
        return False
    try:
        with archive.open(arcname, "w") as target:
            for chunk in storage.iter_chunks(uri):
                target.write(chunk)
        return True
    except Exception:
        return False


def _version_rows(
    db: Session,
    *,
    report: Report,
    version_mode: str,
    requested_version_ids: set[str],
) -> list[ReportVersion]:
    versions = ordered_models(
        db,
        select(ReportVersion).where(ReportVersion.report_id == report.id),
        model=ReportVersion,
        order_by=(ReportVersion.version_number.asc(),),
    )
    if version_mode == "all":
        return versions
    if version_mode == "selected" and requested_version_ids:
        selected = [
            version
            for version in versions
            if version.id in requested_version_ids
        ]
        if selected:
            return selected
    current = db.get(ReportVersion, report.current_version_id)
    return [current] if current is not None else []


def _filtered_report_data(
    db: Session,
    *,
    task: ReportExportTask,
    report: Report,
    version: ReportVersion,
) -> dict[str, Any]:
    filters = dict(task.filters or {})
    options = dict(task.options or {})
    runs = ordered_models(
        db,
        select(ExtractionRun).where(
            ExtractionRun.space_id == task.space_id,
            ExtractionRun.report_id == report.id,
            ExtractionRun.report_version_id == version.id,
        ),
        model=ExtractionRun,
        order_by=(
            ExtractionRun.created_at.asc(),
            ExtractionRun.id.asc(),
        ),
    )
    run_ids = [run.id for run in runs]
    chunks = ordered_models(
        db,
        select(ReportChunk).where(
            ReportChunk.space_id == task.space_id,
            ReportChunk.report_id == report.id,
            ReportChunk.report_version_id == version.id,
        ),
        model=ReportChunk,
        order_by=(
            ReportChunk.chunk_index.asc(),
            ReportChunk.id.asc(),
        ),
    )
    chunk_ids = [chunk.id for chunk in chunks]
    evidence = (
        ordered_models(
            db,
            select(Evidence).where(
                Evidence.space_id == task.space_id,
                Evidence.report_id == report.id,
                Evidence.chunk_id.in_(chunk_ids),
            ),
            model=Evidence,
            order_by=(
                Evidence.created_at.asc(),
                Evidence.id.asc(),
            ),
        )
        if chunk_ids
        else []
    )
    evidence_ids = [item.id for item in evidence]
    mentions = ordered_models(
        db,
        select(EntityMention).where(
            EntityMention.space_id == task.space_id,
            EntityMention.report_id == report.id,
            EntityMention.report_version_id == version.id,
        ),
        model=EntityMention,
        order_by=(
            EntityMention.created_at.asc(),
            EntityMention.id.asc(),
        ),
    )
    entity_ids = {
        mention.entity_id for mention in mentions if mention.entity_id
    }
    assertions = (
        ordered_models(
            db,
            select(Assertion).where(
                Assertion.space_id == task.space_id,
                Assertion.graph_id == task.graph_id,
                Assertion.report_version_id == version.id,
                *(
                    [Assertion.extraction_run_id.in_(run_ids)]
                    if run_ids
                    else []
                ),
            ),
            model=Assertion,
            order_by=(
                Assertion.created_at.asc(),
                Assertion.id.asc(),
            ),
        )
        if run_ids
        else []
    )
    entity_ids.update(
        item.subject_entity_id for item in assertions if item.subject_entity_id
    )
    entity_ids.update(
        item.object_entity_id for item in assertions if item.object_entity_id
    )
    event_ids = {item.event_id for item in assertions if item.event_id}
    predicates = {
        item.id: item
        for item in db.scalars(
            select(Predicate).where(
                Predicate.id.in_([item.predicate_id for item in assertions])
            )
        ).all()
    } if assertions else {}
    entities = (
        ordered_models(
            db,
            select(Entity).where(
                Entity.space_id == task.space_id,
                Entity.graph_id == task.graph_id,
                Entity.id.in_(entity_ids),
            ),
            model=Entity,
            order_by=(
                Entity.created_at.asc(),
                Entity.id.asc(),
            ),
        )
        if entity_ids
        else []
    )
    aliases_by_entity: dict[str, list[str]] = defaultdict(list)
    if entity_ids:
        for alias in db.scalars(
            select(EntityAlias).where(
                EntityAlias.space_id == task.space_id,
                EntityAlias.graph_id == task.graph_id,
                EntityAlias.entity_id.in_(entity_ids),
            )
        ):
            aliases_by_entity[alias.entity_id].append(alias.alias)
    events = (
        ordered_models(
            db,
            select(ReportEvent).where(
                ReportEvent.space_id == task.space_id,
                ReportEvent.graph_id == task.graph_id,
                ReportEvent.id.in_(event_ids),
            ),
            model=ReportEvent,
            order_by=(
                ReportEvent.asserted_at.asc(),
                ReportEvent.id.asc(),
            ),
        )
        if event_ids
        else []
    )
    review_target_ids = {
        *entity_ids,
        *event_ids,
        *evidence_ids,
        *(item.id for item in assertions),
    }
    reviews = (
        ordered_models(
            db,
            select(ReviewDecision).where(
                ReviewDecision.space_id == task.space_id,
                ReviewDecision.target_id.in_(review_target_ids),
            ),
            model=ReviewDecision,
            order_by=(
                ReviewDecision.reviewed_at.asc(),
                ReviewDecision.id.asc(),
            ),
        )
        if review_target_ids
        else []
    )

    entity_type_filter = {
        str(item)
        for item in (filters.get("entity_types") or [])
        if str(item).strip()
    }
    relation_type_filter = {
        str(item)
        for item in (filters.get("relation_types") or [])
        if str(item).strip()
    }
    review_status = str(filters.get("review_status") or "").strip()
    confidence_min = float(filters.get("confidence_min") or 0)

    def keep_entity(item: Entity) -> bool:
        if entity_type_filter and item.entity_type not in entity_type_filter:
            return False
        if confidence_min and float(item.confidence or 0) < confidence_min:
            return False
        if review_status and getattr(item, "review_status", item.status) != review_status:
            return False
        return True

    entities = [item for item in entities if keep_entity(item)]
    predicate_names = {
        item.id: item.canonical_name for item in predicates.values()
    }

    def keep_assertion(item: Assertion) -> bool:
        relation_name = predicate_names.get(item.predicate_id, "")
        if relation_type_filter and relation_name not in relation_type_filter:
            return False
        if confidence_min and float(item.confidence or 0) < confidence_min:
            return False
        if review_status and getattr(item, "review_status", item.status) != review_status:
            return False
        return True

    assertions = [item for item in assertions if keep_assertion(item)]

    warnings: list[dict[str, Any]] = []
    for warning in version.parse_warnings or []:
        if isinstance(warning, dict):
            warnings.append(
                {
                    "report_id": report.id,
                    "report_version_id": version.id,
                    "source": "report_version",
                    **warning,
                }
            )
    for run in runs:
        for warning in visible_report_warnings(run.warnings):
            if isinstance(warning, dict):
                warnings.append(
                    {
                        "report_id": report.id,
                        "report_version_id": version.id,
                        "run_id": run.id,
                        "source": "extraction_run",
                        **warning,
                    }
                )

    report_row = {
        "report_id": report.id,
        "title": report.title,
        "report_type": report.report_type,
        "issuer": report.issuer,
        "receiver": report.receiver,
        "issued_at": _json_value(report.issued_at),
        "received_at": _json_value(report.received_at),
        "classification": report.classification,
        "security_scope": report.security_scope,
        "source_uri": report.source_uri,
        "current_version_id": report.current_version_id,
        "parse_status": report.parse_status,
        "report_version_id": version.id,
        "version_number": version.version_number,
        "is_current_version": version.id == report.current_version_id,
        "original_name": version.original_name,
        "file_fingerprint": version.file_fingerprint,
        "file_size": version.file_size,
        "media_type": version.media_type,
    }
    version_row = {
        "report_id": report.id,
        "report_version_id": version.id,
        "version_number": version.version_number,
        "original_name": version.original_name,
        "file_fingerprint": version.file_fingerprint,
        "file_size": version.file_size,
        "media_type": version.media_type,
        "parser_version": version.parser_version,
        "pipeline_version": version.pipeline_version,
        "model_version": version.model_version,
        "prompt_version": version.prompt_version,
        "lexicon_version": version.lexicon_version,
        "ontology_version": version.ontology_version,
        "status": version.status,
        "activated_at": _json_value(version.activated_at),
        "created_at": _json_value(version.created_at),
        "parse_warning_count": len(version.parse_warnings or []),
    }
    run_rows = [
        {
            "report_id": report.id,
            "report_version_id": version.id,
            "run_id": run.id,
            "status": run.status,
            "current_stage": run.current_stage,
            "pipeline_code": run.pipeline_code,
            "pipeline_version": run.pipeline_version,
            "parser_version": run.parser_version,
            "model_version": run.model_version,
            "prompt_version": run.prompt_version,
            "lexicon_version": run.lexicon_version,
            "ontology_version": run.ontology_version,
            "counts": run.counts or {},
            "warning_count": len(visible_report_warnings(run.warnings)),
            "error_message": run.error_message,
            "started_at": _json_value(run.started_at),
            "finished_at": _json_value(run.finished_at),
            "created_at": _json_value(run.created_at),
        }
        for run in runs
    ]
    entity_rows = [
        {
            "report_id": report.id,
            "report_version_id": version.id,
            "entity_id": item.id,
            "entity_type": item.entity_type,
            "name": item.canonical_name,
            "aliases": aliases_by_entity.get(item.id, []),
            "status": item.status,
            "review_status": getattr(item, "review_status", item.status),
            "attributes": item.attributes_json or {},
            "confidence": item.confidence,
            "version": item.version,
        }
        for item in entities
    ]
    chunk_by_id = {chunk.id: chunk for chunk in chunks}
    evidence_rows = [
        {
            "report_id": report.id,
            "report_version_id": version.id,
            "evidence_id": item.id,
            "chunk_id": item.chunk_id,
            "chunk_index": chunk_by_id.get(item.chunk_id).chunk_index
            if item.chunk_id in chunk_by_id
            else None,
            "page_number": item.page_number,
            "paragraph_number": item.paragraph_number,
            "char_start": item.char_start,
            "char_end": item.char_end,
            "quote": item.quote,
            "source_file": version.original_name,
            "extraction_model": item.extraction_model,
            "extraction_version": item.extraction_version,
            "prompt_version": item.prompt_version,
            "lexicon_version": item.lexicon_version,
            "ontology_version": item.ontology_version,
        }
        for item in evidence
    ]
    assertion_rows = [
        {
            "report_id": report.id,
            "report_version_id": version.id,
            "assertion_id": item.id,
            "extraction_run_id": item.extraction_run_id,
            "subject_entity_id": item.subject_entity_id,
            "predicate_id": item.predicate_id,
            "predicate": predicate_names.get(item.predicate_id, ""),
            "object_entity_id": item.object_entity_id,
            "event_id": item.event_id,
            "valid_from": _json_value(item.valid_from),
            "valid_to": _json_value(item.valid_to),
            "occurred_at": _json_value(item.occurred_at),
            "status": item.status,
            "review_status": getattr(item, "review_status", item.status),
            "confidence": item.confidence,
            "modality": item.modality,
            "source_stance": item.source_stance,
            "evidence_ids": [],
        }
        for item in assertions
    ]
    assertion_evidence: dict[str, list[str]] = defaultdict(list)
    if assertions:
        for link in db.scalars(
            select(AssertionEvidence).where(
                AssertionEvidence.assertion_id.in_(
                    [item.id for item in assertions]
                )
            )
        ):
            assertion_evidence[link.assertion_id].append(link.evidence_id)
    for row in assertion_rows:
        row["evidence_ids"] = assertion_evidence.get(row["assertion_id"], [])
    event_rows = [
        {
            "report_id": report.id,
            "report_version_id": version.id,
            "event_id": item.id,
            "title": item.title,
            "event_type": item.event_type,
            "time_start": _json_value(item.time_start),
            "time_end": _json_value(item.time_end),
            "location_entity_id": item.location_entity_id,
            "participant_entity_ids": item.participant_entity_ids or [],
            "status": item.status,
            "review_status": item.review_status,
            "attributes": item.attributes_json or {},
            "confidence": item.confidence,
            "version": item.version,
        }
        for item in events
    ]
    review_rows = [
        {
            "report_id": report.id,
            "report_version_id": version.id,
            "review_id": item.id,
            "target_type": item.target_type,
            "target_id": item.target_id,
            "decision": item.decision,
            "previous_status": item.previous_status,
            "new_status": item.new_status,
            "passed": item.new_status not in {"rejected", "failed"},
            "reason": item.reason,
            "reviewer": item.reviewer,
            "reviewed_at": _json_value(item.reviewed_at),
        }
        for item in reviews
    ]
    return {
        "report": report_row,
        "version": version_row,
        "runs": run_rows,
        "entities": entity_rows,
        "assertions": assertion_rows,
        "events": event_rows,
        "evidence": evidence_rows,
        "reviews": review_rows,
        "warnings": warnings,
        "chunks": chunks,
        "source_uri": version.source_uri,
        "source_name": version.original_name,
        "summary": {
            "entity_count": len(entity_rows),
            "assertion_count": len(assertion_rows),
            "event_count": len(event_rows),
            "evidence_count": len(evidence_rows),
            "warning_count": len(warnings),
            "duplicate_count": 0,
        },
    }


def _collect_report_payloads(
    db: Session,
    task: ReportExportTask,
) -> list[dict[str, Any]]:
    report_ids = list(task.report_ids or [])
    reports = list(
        db.scalars(
            select(Report).where(
                Report.space_id == task.space_id,
                Report.graph_id == task.graph_id,
                Report.id.in_(report_ids),
                Report.deleted_at.is_(None),
            )
        ).all()
    )
    by_id = {item.id: item for item in reports}
    requested_versions = set(task.version_ids or [])
    payloads: list[dict[str, Any]] = []
    for index, report_id in enumerate(report_ids, start=1):
        report = by_id.get(report_id)
        if report is None:
            continue
        for version in _version_rows(
            db,
            report=report,
            version_mode=task.version_mode,
            requested_version_ids=requested_versions,
        ):
            payloads.append(
                _filtered_report_data(
                    db,
                    task=task,
                    report=report,
                    version=version,
                )
            )
            if index % 20 == 0:
                db.refresh(task)
            if task.cancel_requested:
                raise InterruptedError("导出已取消")
    return payloads


def _rows_for_record_type(
    payloads: list[dict[str, Any]],
    key: str,
) -> list[dict[str, Any]]:
    return [row for payload in payloads for row in payload.get(key, [])]


def _unique_rows_for_record_type(
    payloads: list[dict[str, Any]],
    key: str,
    identifier_field: str,
) -> list[dict[str, Any]]:
    """Keep one canonical row per entity/evidence/fact in one export package."""
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for payload in payloads:
        for row in payload.get(key, []):
            identifier = str(row.get(identifier_field) or "").strip()
            if identifier and identifier in seen:
                continue
            if identifier:
                seen.add(identifier)
            rows.append(row)
    return rows


def _records_for_export(
    payloads: list[dict[str, Any]],
    options: dict[str, Any],
) -> dict[str, list[dict[str, Any]]]:
    return {
        "Reports": [payload["report"] for payload in payloads],
        "ReportVersions": [payload["version"] for payload in payloads],
        "ExtractionRuns": (
            _unique_rows_for_record_type(payloads, "runs", "run_id")
            if options.get("include_runs", True)
            else []
        ),
        "Entities": _unique_rows_for_record_type(
            payloads,
            "entities",
            "entity_id",
        ),
        "Assertions": _unique_rows_for_record_type(
            payloads,
            "assertions",
            "assertion_id",
        ),
        "Events": _unique_rows_for_record_type(
            payloads,
            "events",
            "event_id",
        ),
        "Evidence": (
            _unique_rows_for_record_type(payloads, "evidence", "evidence_id")
            if options.get("include_evidence", True)
            else []
        ),
        "ReviewDecisions": (
            _unique_rows_for_record_type(payloads, "reviews", "review_id")
            if options.get("include_review", False)
            else []
        ),
        "Warnings": _rows_for_record_type(payloads, "warnings"),
    }


def _report_json_payloads(
    payloads: list[dict[str, Any]],
    options: dict[str, Any],
) -> list[dict[str, Any]]:
    seen: dict[str, set[str]] = {
        "run_id": set(),
        "entity_id": set(),
        "assertion_id": set(),
        "event_id": set(),
        "evidence_id": set(),
        "review_id": set(),
    }

    def unique(rows: list[dict[str, Any]], field: str) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for row in rows:
            identifier = str(row.get(field) or "").strip()
            if identifier and identifier in seen[field]:
                continue
            if identifier:
                seen[field].add(identifier)
            result.append(row)
        return result

    result: list[dict[str, Any]] = []
    for payload in payloads:
        result.append(
            {
                "report": payload["report"],
                "version": payload["version"],
                "runs": (
                    unique(payload["runs"], "run_id")
                    if options.get("include_runs", True)
                    else []
                ),
                "entities": unique(payload["entities"], "entity_id"),
                "assertions": unique(
                    payload["assertions"],
                    "assertion_id",
                ),
                "events": unique(payload["events"], "event_id"),
                "evidence": (
                    unique(payload["evidence"], "evidence_id")
                    if options.get("include_evidence", True)
                    else []
                ),
                "reviews": (
                    unique(payload["reviews"], "review_id")
                    if options.get("include_review", False)
                    else []
                ),
                "warnings": payload["warnings"],
                "chunks": (
                    [
                        {
                            "id": chunk.id,
                            "chunk_index": chunk.chunk_index,
                            "page_start": chunk.page_start,
                            "page_end": chunk.page_end,
                            "text": chunk.text,
                        }
                        for chunk in payload.get("chunks") or []
                    ]
                    if options.get("include_text", True)
                    else []
                ),
                "source_uri": (
                    payload.get("source_uri")
                    if options.get("include_source", True)
                    else ""
                ),
            }
        )
    return result


def _write_report_zip(
    *,
    task: ReportExportTask,
    payloads: list[dict[str, Any]],
    path: Path,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    options = dict(task.options or {})
    records = _records_for_export(payloads, options)
    with zipfile.ZipFile(
        path,
        mode="w",
        compression=zipfile.ZIP_DEFLATED,
        compresslevel=6,
        allowZip64=True,
    ) as archive:
        with archive.open("reports.jsonl", "w") as handle:
            for row in records["Reports"]:
                handle.write(
                    (
                        json.dumps(_json_value(row), ensure_ascii=False, separators=(",", ":"))
                        + "\n"
                    ).encode("utf-8")
                )
        for key, values in (
            ("entities", records["Entities"]),
            ("assertions", records["Assertions"]),
            ("events", records["Events"]),
            ("evidence", records["Evidence"]),
        ):
            with archive.open(f"{key}.jsonl", "w") as handle:
                for row in values:
                    handle.write(
                        (
                            json.dumps(
                                {"record_type": key[:-1], **row},
                                ensure_ascii=False,
                                separators=(",", ":"),
                            )
                            + "\n"
                        ).encode("utf-8")
                    )
        source_manifest: list[dict[str, Any]] = []
        if options.get("include_source", True):
            copied_sources: set[str] = set()
            for payload in payloads:
                uri = payload.get("source_uri")
                if not uri or uri in copied_sources:
                    continue
                copied_sources.add(uri)
                report = payload["report"]
                version = payload["version"]
                original_name = _safe_name(
                    version.get("original_name") or f"{report['report_id']}.bin",
                    f"{report['report_id']}.bin",
                )
                arcname = f"source/{_safe_name(report['report_id'])}/{original_name}"
                if _copy_storage_to_zip(archive, uri, arcname):
                    source_manifest.append(
                        {
                            "report_id": report["report_id"],
                            "report_version_id": version["report_version_id"],
                            "original_name": version.get("original_name") or "",
                            "archive_path": arcname,
                        }
                    )
        text_manifest = []
        if options.get("include_text", True):
            for payload in payloads:
                report = payload["report"]
                version = payload["version"]
                chunks = payload.get("chunks") or []
                if not chunks:
                    continue
                arcname = (
                    f"text/{_safe_name(report['report_id'])}-"
                    f"v{version.get('version_number', 1)}.txt"
                )
                chars = 0
                with archive.open(arcname, "w") as text_handle:
                    for index, chunk in enumerate(chunks):
                        if index:
                            text_handle.write(b"\n\n")
                        text_handle.write(chunk.text.encode("utf-8"))
                        chars += len(chunk.text)
                text_manifest.append(
                    {
                        "report_id": report["report_id"],
                        "report_version_id": version["report_version_id"],
                        "archive_path": arcname,
                        "chars": chars,
                    }
                )
        runs_manifest = []
        for payload in payloads:
            for run in payload.get("runs", []):
                arcname = f"runs/{_safe_name(run['run_id'])}.json"
                archive.writestr(
                    arcname,
                    json.dumps(_json_value(run), ensure_ascii=False, indent=2),
                )
                runs_manifest.append(
                    {
                        "run_id": run["run_id"],
                        "archive_path": arcname,
                    }
                )
        manifest = {
            "schema_version": "report-export-v1",
            "export_id": task.id,
            "graph_id": task.graph_id,
            "version_mode": task.version_mode,
            "format": "zip",
            "report_count": len({payload["report"]["report_id"] for payload in payloads}),
            "version_count": len(payloads),
            "options": options,
            "counts": {
                key: len(value)
                for key, value in records.items()
            },
            "source_files": source_manifest,
            "text_files": text_manifest,
            "run_files": runs_manifest,
        }
        archive.writestr(
            "manifest.json",
            json.dumps(manifest, ensure_ascii=False, indent=2),
        )


def run_report_export_task(export_id: str, space_id: str) -> None:
    from ..database import session_for_space

    db = session_for_space(space_id)
    try:
        task = db.get(ReportExportTask, export_id)
        if task is None or task.status in {"cancelled", "completed"}:
            return
        task.status = "running"
        task.started_at = utc_now()
        task.progress = 0
        task.exported_report_count = 0
        task.error_message = ""
        db.commit()
        try:
            payloads = _collect_report_payloads(db, task)
            task.report_count = len(
                {payload["report"]["report_id"] for payload in payloads}
            )
            task.progress = 20
            db.commit()
            options = dict(task.options or {})
            records = _records_for_export(payloads, options)
            root = (STORAGE_DIR / "exports" / _safe_name(export_id)).resolve()
            if not str(root).startswith(str(STORAGE_DIR.resolve())):
                raise ValueError("非法导出路径")
            root.mkdir(parents=True, exist_ok=True)
            export_format = str(task.export_format or "zip").lower()
            if export_format not in {"json", "jsonl", "xlsx", "csv_zip", "zip"}:
                raise ValueError(f"不支持的导出格式：{export_format}")
            suffix = "zip" if export_format == "csv_zip" else export_format
            file_name = f"report-export-{_safe_name(task.graph_id)}.{suffix}"
            file_path = root / file_name

            db.refresh(task)
            if task.cancel_requested:
                raise InterruptedError("导出已取消")
            if export_format == "json":
                file_path.write_text(
                    json.dumps(
                        _json_value(
                            {
                                "schema_version": "report-export-v1",
                                "export_id": task.id,
                                "graph_id": task.graph_id,
                                "reports": _report_json_payloads(
                                    payloads,
                                    options,
                                ),
                            }
                        ),
                        ensure_ascii=False,
                        indent=2,
                    ),
                    encoding="utf-8",
                )
            elif export_format == "jsonl":
                _write_jsonl(
                    file_path,
                    [
                        {"record_type": "report", **payload["report"]}
                        for payload in payloads
                    ]
                    + [
                        {"record_type": "report_version", **payload["version"]}
                        for payload in payloads
                    ]
                    + [
                        {"record_type": key[:-1], **row}
                        for key, values in (
                            ("entities", records["Entities"]),
                            ("assertions", records["Assertions"]),
                            ("events", records["Events"]),
                            ("evidence", records["Evidence"]),
                            ("review_decisions", records["ReviewDecisions"]),
                        )
                        for row in values
                    ],
                )
            elif export_format == "xlsx":
                _write_xlsx(
                    file_path,
                    [
                        (name, rows)
                        for name, rows in records.items()
                        if rows
                    ],
                )
            elif export_format == "csv_zip":
                with zipfile.ZipFile(file_path, "w", zipfile.ZIP_DEFLATED) as archive:
                    for name, rows in records.items():
                        if not rows:
                            continue
                        buffer = root / f".{task.id}-{_safe_name(name)}.csv"
                        try:
                            _write_csv(buffer, rows)
                            archive.write(buffer, f"{name}.csv")
                        finally:
                            buffer.unlink(missing_ok=True)
                    archive.writestr(
                        "manifest.json",
                        json.dumps(
                            {
                                "schema_version": "report-export-v1",
                                "export_id": task.id,
                                "graph_id": task.graph_id,
                                "report_count": task.report_count,
                                "sheets": {
                                    name: len(rows)
                                    for name, rows in records.items()
                                },
                            },
                            ensure_ascii=False,
                            indent=2,
                        ),
                    )
            else:
                _write_report_zip(
                    task=task,
                    payloads=payloads,
                    path=file_path,
                )
            db.refresh(task)
            if task.cancel_requested:
                raise InterruptedError("导出已取消")
            task.file_name = file_name
            task.file_path = str(file_path)
            task.file_size = file_path.stat().st_size
            task.exported_report_count = task.report_count
            task.progress = 100
            task.status = "completed"
            task.finished_at = utc_now()
            task.expires_at = task.finished_at + timedelta(
                days=REPORT_EXPORT_RETENTION_DAYS
            )
            db.commit()
        except InterruptedError:
            db.rollback()
            task = db.get(ReportExportTask, export_id)
            if task is not None:
                task.status = "cancelled"
                task.finished_at = utc_now()
                task.error_message = "导出已取消"
                db.commit()
        except Exception as error:
            db.rollback()
            task = db.get(ReportExportTask, export_id)
            if task is not None:
                task.status = "failed"
                task.finished_at = utc_now()
                task.error_message = f"{type(error).__name__}: {error}"
                db.commit()
    finally:
        db.close()


def serialize_report_export(task: ReportExportTask) -> dict[str, Any]:
    return {
        "id": task.id,
        "space_id": task.space_id,
        "graph_id": task.graph_id,
        "report_ids": list(task.report_ids or []),
        "version_mode": task.version_mode,
        "version_ids": list(task.version_ids or []),
        "format": task.export_format,
        "options": task.options or {},
        "filters": task.filters or {},
        "status": task.status,
        "progress": task.progress,
        "report_count": task.report_count,
        "exported_report_count": task.exported_report_count,
        "file_name": task.file_name,
        "file_size": task.file_size,
        "error_message": task.error_message,
        "cancel_requested": task.cancel_requested,
        "retry_count": task.retry_count,
        "created_by": task.created_by,
        "created_at": task.created_at.isoformat() if task.created_at else None,
        "started_at": task.started_at.isoformat() if task.started_at else None,
        "finished_at": task.finished_at.isoformat() if task.finished_at else None,
        "expires_at": task.expires_at.isoformat() if task.expires_at else None,
    }


def cleanup_expired_report_exports(db: Session, *, space_id: str) -> int:
    now = utc_now()
    expired = list(
        db.scalars(
            select(ReportExportTask).where(
                ReportExportTask.space_id == space_id,
                ReportExportTask.expires_at.is_not(None),
                ReportExportTask.expires_at <= now,
                ReportExportTask.status != "expired",
            )
        ).all()
    )
    for task in expired:
        if task.file_path:
            try:
                Path(task.file_path).unlink(missing_ok=True)
            except OSError:
                pass
        task.status = "expired"
        task.file_path = ""
        task.file_size = 0
        task.error_message = task.error_message or "导出文件已过期"
    if expired:
        db.commit()
    return len(expired)
