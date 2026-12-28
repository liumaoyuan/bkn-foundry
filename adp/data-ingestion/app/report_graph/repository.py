from __future__ import annotations

import base64
from datetime import UTC, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
from typing import Any, Iterable

from sqlalchemy import String, and_, cast, delete, func, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from ..config import TEXT_PREVIEW_MAX_CHARS
from ..dataset_naming import normalize_resource_name
from ..models import utc_now
from .alignment import MEDIUM_THRESHOLD, canonical_entity_key
from .graph_projection import (
    GraphProjectionAdapter,
    assertion_projection_payload,
    current_projection_version,
    entity_projection_payload,
    outbox_event,
    reconcile,
    sync_status,
    time_point_projection_payload,
)
from .lexicon import normalize_term
from .models import (
    Assertion,
    AssertionEvidence,
    AssertionRelationMention,
    AssertionRole,
    AuditLog,
    Entity,
    EntityAlias,
    EntityMention,
    EntityMentionEvidence,
    EntityMergeHistory,
    EntityResolutionCandidate,
    EntityResolutionDecision,
    EntitySplitHistory,
    Evidence,
    ExtractionRun,
    EventAlignment,
    EventAlignmentEvidence,
    FactRevision,
    GraphDeadLetter,
    GraphOutbox,
    GraphProjectionSyncHistory,
    GraphProjectionVersion,
    GraphSyncState,
    HardCase,
    Predicate,
    RelationLexicon,
    RelationMention,
    RelationMentionEvidence,
    Report,
    ReportAcl,
    ReportChunk,
    ReportDerivedState,
    ReportEvent,
    ReportGraphCollection,
    ReportGraphCollectionVersion,
    ReportVersion,
    ReviewDecision,
    TermLexicon,
)
from ..query_safety import count_models, ordered_models
from .temporal_coalescing import coalesce_graph_assertions
from .schemas import (
    CANONICAL_ENTITY_TYPES,
    MODALITIES,
    SOURCE_STANCES,
    EntityAlignmentDecisionRequest,
    EntityMergeRequest,
    EntitySplitRequest,
    EventReplacementRequest,
    EventAlignmentDecisionRequest,
    HardCaseRequest,
    LexiconEntryInput,
    ManualAssertionCreateRequest,
    ManualAssertionUpdateRequest,
    ManualEntityCreateRequest,
    ManualEntityUpdateRequest,
    ReportAclRequest,
    ReviewRequest,
)
from .revisions import (
    assertion_snapshot,
    event_snapshot,
    record_fact_revision,
)
from .review_policy import (
    REVIEW_POLICY_VERSION,
    assertion_policy,
    conflict_messages,
    identity_checks,
    thresholds_for,
)
from .security import (
    Viewer,
    audit,
    can_review_report,
    ensure_report_visible,
    redact,
    visible_report_ids,
)
from .warning_policy import visible_report_warnings

GRAPH_ENTITY_TYPES = CANONICAL_ENTITY_TYPES
NON_GRAPH_ENTITY_TYPES = (
    "Event",
    "Report",
    "Role",
    "Other",
    "unknown",
)
GENERIC_GRAPH_ENTITY_LABELS = (
    "锚地",
    "该锚地",
    "观察区",
    "模拟区",
    "目标群",
    "地区A",
    "地区B",
)
GRAPH_DEFAULT_PAGE_SIZE = 100
GRAPH_SUBGRAPH_SCAN_LIMIT = max(
    100,
    min(10_000, int(os.getenv("REPORT_GRAPH_SUBGRAPH_SCAN_LIMIT", "5000"))),
)
GRAPH_OVERVIEW_ENTITY_LIMIT = max(
    100,
    min(10_000, int(os.getenv("REPORT_GRAPH_OVERVIEW_ENTITY_LIMIT", "5000"))),
)
MANUAL_EDIT_REPORT_TYPE = "manual_edit"
GRAPH_OVERVIEW_RELATION_LIMIT = max(
    100,
    min(10_000, int(os.getenv("REPORT_GRAPH_OVERVIEW_RELATION_LIMIT", "5000"))),
)
GRAPH_OVERVIEW_EVENT_LIMIT = max(
    100,
    min(10_000, int(os.getenv("REPORT_GRAPH_OVERVIEW_EVENT_LIMIT", "2000"))),
)
GRAPH_TIMELINE_DEFAULT_LIMIT = 200
GRAPH_TIMELINE_MAX_LIMIT = max(
    100,
    min(2000, int(os.getenv("REPORT_GRAPH_TIMELINE_MAX_LIMIT", "1000"))),
)
GRAPH_HISTORY_PAGE_SIZE = 50
GRAPH_HISTORY_MAX_PAGE_SIZE = 200
ENTITY_ATTRIBUTE_EVIDENCE_LIMIT = 20
GRAPH_TEMPORAL_MAX_WINDOW_DAYS = max(
    1,
    min(
        3660,
        int(os.getenv("REPORT_GRAPH_TEMPORAL_MAX_WINDOW_DAYS", "366")),
    ),
)


def _normalized_entity_type(value: object) -> str:
    normalized = str(value or "").strip()
    if not normalized:
        raise ValueError("实体类型不能为空")
    if len(normalized) > 32:
        raise ValueError("实体类型不能超过 32 个字符")
    return normalized


def _manual_assertion_time_precision(
    valid_from: datetime | None,
    valid_to: datetime | None,
    occurred_at: datetime | None,
) -> str:
    if valid_from is not None and valid_to is not None:
        return "range"
    if valid_from is not None or valid_to is not None or occurred_at is not None:
        return "exact"
    return "unknown"


def _manual_assertion_validity_state(
    valid_from: datetime | None,
    valid_to: datetime | None,
    occurred_at: datetime | None,
) -> str:
    if valid_to is not None:
        return "closed"
    if valid_from is not None or occurred_at is not None:
        return "open"
    return "unknown"


def _graph_entity_is_visible(
    entity: Entity,
    *,
    include_unreviewed: bool,
    include_event_entities: bool = False,
) -> bool:
    allowed_statuses = {"active", "candidate"} if include_unreviewed else {"active"}
    allowed_type = entity.entity_type not in NON_GRAPH_ENTITY_TYPES or (
        include_event_entities and entity.entity_type == "Event"
    )
    return bool(
        entity.deleted_at is None
        and entity.status in allowed_statuses
        and allowed_type
        and entity.canonical_name not in GENERIC_GRAPH_ENTITY_LABELS
        and (include_unreviewed or entity.review_status == "approved")
    )


def _graph_event_is_visible(event: ReportEvent, *, include_unreviewed: bool) -> bool:
    allowed_review_statuses = (
        {"approved", "pending"} if include_unreviewed else {"approved"}
    )
    return bool(
        event.deleted_at is None
        and event.status not in {"rejected", "withdrawn", "superseded", "merged"}
        and event.review_status in allowed_review_statuses
    )


def _aggregate_semantic_edges(edges: list[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[tuple[Any, ...], dict[str, Any]] = {}
    order: list[tuple[Any, ...]] = []
    for edge in edges:
        key = (
            edge.get("source"),
            edge.get("target"),
            edge.get("label"),
            edge.get("kind"),
            edge.get("event_id"),
            edge.get("occurred_at"),
            edge.get("valid_from"),
            edge.get("valid_to"),
            edge.get("modality"),
            edge.get("source_stance"),
            edge.get("status"),
            edge.get("fact_key"),
            edge.get("report_version_id"),
            edge.get("revision_no"),
            edge.get("change_type"),
        )
        if key not in grouped:
            item = {
                **edge,
                "assertion_ids": [edge.get("assertion_id") or edge.get("id")],
            }
            item["support_count"] = int(edge.get("support_count") or 1)
            grouped[key] = item
            order.append(key)
            continue
        item = grouped[key]
        assertion_id = edge.get("assertion_id") or edge.get("id")
        if assertion_id:
            item["assertion_ids"].append(assertion_id)
        item["support_count"] = int(item["support_count"]) + int(
            edge.get("support_count") or 1
        )
        if float(edge.get("confidence") or 0) > float(item.get("confidence") or 0):
            grouped[key] = {
                **edge,
                "assertion_ids": item["assertion_ids"],
                "support_count": item["support_count"],
            }
    return [grouped[key] for key in order]


def _dt(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.isoformat()


def _page_result(
    entries: list[dict[str, Any]],
    *,
    page: int,
    page_size: int,
    total: int,
    offset: int | None = None,
) -> dict[str, Any]:
    resolved_offset = offset if offset is not None else max(0, (page - 1) * page_size)
    next_offset = resolved_offset + len(entries)
    return {
        "entries": entries,
        "total": total,
        "page": page,
        "page_size": page_size,
        "next_cursor": (
            _cursor_encode(next_offset) if next_offset < total and entries else None
        ),
    }


def _cursor_encode(offset: int) -> str:
    payload = json.dumps(
        {"v": 1, "offset": max(0, int(offset))},
        separators=(",", ":"),
    ).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii")


def _cursor_offset(cursor: str, *, page: int, page_size: int) -> int:
    if not cursor:
        return max(0, (page - 1) * page_size)
    try:
        payload = json.loads(
            base64.urlsafe_b64decode(cursor.encode("ascii")).decode("utf-8")
        )
    except Exception as error:
        raise ValueError("cursor 无效") from error
    if not isinstance(payload, dict) or payload.get("v") != 1:
        raise ValueError("cursor 版本不支持")
    offset = payload.get("offset")
    if not isinstance(offset, int) or offset < 0:
        raise ValueError("cursor offset 无效")
    return offset


def _validate_temporal_window(
    at: datetime | None,
    start_at: datetime | None,
    end_at: datetime | None,
    *,
    mode: str = "",
) -> None:
    if start_at is not None and end_at is not None:
        if start_at >= end_at:
            raise ValueError("start_at 必须早于 end_at")
        if end_at - start_at > timedelta(days=GRAPH_TEMPORAL_MAX_WINDOW_DAYS):
            raise ValueError(
                "时间窗口不能超过 "
                f"{GRAPH_TEMPORAL_MAX_WINDOW_DAYS} 天，请缩小范围后重试"
            )
    if mode == "snapshot" and at is None:
        raise ValueError("snapshot 模式必须提供 at")


def _assertion_time_clause(
    *,
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
):
    clauses = []
    effective_start = func.coalesce(Assertion.valid_from, Assertion.occurred_at)
    if at is not None:
        clauses.extend(
            [
                effective_start <= at,
                or_(
                    Assertion.valid_to > at,
                    and_(
                        Assertion.valid_to.is_(None),
                        Assertion.validity_state == "open",
                    ),
                ),
            ]
        )
    if start_at is not None:
        clauses.append(or_(Assertion.valid_to.is_(None), Assertion.valid_to > start_at))
    if end_at is not None:
        clauses.append(effective_start < end_at)
    return clauses


def _event_time_clause(
    *,
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
):
    clauses = []
    effective_start = func.coalesce(ReportEvent.time_start, ReportEvent.time_end)
    if at is not None:
        clauses.extend(
            [
                effective_start <= at,
                or_(
                    ReportEvent.time_end > at,
                    and_(
                        ReportEvent.time_end.is_(None),
                        ReportEvent.validity_state == "open",
                    ),
                ),
            ]
        )
    if start_at is not None:
        clauses.append(
            or_(ReportEvent.time_end.is_(None), ReportEvent.time_end > start_at)
        )
    if end_at is not None:
        clauses.append(effective_start < end_at)
    return clauses


def _snapshot_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _snapshot_assertion_at(snapshot: dict[str, Any], at: datetime) -> bool:
    start = _snapshot_datetime(
        snapshot.get("valid_from") or snapshot.get("occurred_at")
    )
    end = _snapshot_datetime(snapshot.get("valid_to"))
    if start is None or start > at:
        return False
    return end > at if end is not None else snapshot.get("validity_state") == "open"


def _snapshot_assertion_overlaps(
    snapshot: dict[str, Any],
    start_at: datetime | None,
    end_at: datetime | None,
) -> bool:
    start = _snapshot_datetime(
        snapshot.get("valid_from") or snapshot.get("occurred_at")
    )
    end = _snapshot_datetime(snapshot.get("valid_to"))
    if start_at is not None and end is not None and end <= start_at:
        return False
    if end_at is not None and start is not None and start >= end_at:
        return False
    return True


def _snapshot_event_at(snapshot: dict[str, Any], at: datetime) -> bool:
    start = _snapshot_datetime(snapshot.get("time_start") or snapshot.get("time_end"))
    end = _snapshot_datetime(snapshot.get("time_end"))
    if start is None or start > at:
        return False
    return end > at if end is not None else snapshot.get("validity_state") == "open"


def _snapshot_event_overlaps(
    snapshot: dict[str, Any],
    start_at: datetime | None,
    end_at: datetime | None,
) -> bool:
    start = _snapshot_datetime(snapshot.get("time_start") or snapshot.get("time_end"))
    end = _snapshot_datetime(snapshot.get("time_end"))
    if start_at is not None and end is not None and end <= start_at:
        return False
    if end_at is not None and start is not None and start >= end_at:
        return False
    return True


def _revision_snapshot_as_of(
    db: Session,
    *,
    space_id: str,
    target_type: str,
    as_of_system_time: datetime,
    graph_id: str = "",
    report_ids: set[str] | None = None,
) -> dict[str, tuple[dict[str, Any], FactRevision]]:
    statement = select(FactRevision).where(
        FactRevision.space_id == space_id,
        FactRevision.target_type == target_type,
        FactRevision.asserted_at <= as_of_system_time,
        or_(
            FactRevision.superseded_at.is_(None),
            FactRevision.superseded_at > as_of_system_time,
        ),
    )
    if graph_id:
        statement = statement.where(FactRevision.graph_id == graph_id)
    if report_ids is not None:
        statement = statement.where(
            FactRevision.report_version_id.in_(
                select(ReportVersion.id).where(ReportVersion.report_id.in_(report_ids))
            )
        )
    snapshots: dict[str, tuple[dict[str, Any], FactRevision]] = {}
    for revision in ordered_models(
        db,
        statement,
        model=FactRevision,
        order_by=(FactRevision.revision_no.desc(),),
    ):
        snapshots.setdefault(
            revision.target_id,
            (revision.after_snapshot or {}, revision),
        )
    return snapshots


def _fact_revision_time_clause(
    *,
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
):
    clauses = []
    effective_start = func.coalesce(
        FactRevision.valid_from,
        FactRevision.occurred_at,
    )
    if at is not None:
        clauses.extend(
            [
                effective_start <= at,
                or_(FactRevision.valid_to > at, FactRevision.valid_to.is_(None)),
            ]
        )
    if start_at is not None:
        clauses.append(
            or_(FactRevision.valid_to.is_(None), FactRevision.valid_to > start_at)
        )
    if end_at is not None:
        clauses.append(effective_start < end_at)
    return clauses


def _revision_target_ids_as_of(
    db: Session,
    *,
    space_id: str,
    target_type: str,
    as_of_system_time: datetime,
    graph_id: str = "",
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
):
    statement = select(FactRevision.target_id).where(
        FactRevision.space_id == space_id,
        FactRevision.target_type == target_type,
        FactRevision.asserted_at <= as_of_system_time,
        or_(
            FactRevision.superseded_at.is_(None),
            FactRevision.superseded_at > as_of_system_time,
        ),
        *_fact_revision_time_clause(
            at=at,
            start_at=start_at,
            end_at=end_at,
        ),
    )
    if graph_id:
        statement = statement.where(FactRevision.graph_id == graph_id)
    return statement


def _revision_snapshots_for_ids(
    db: Session,
    *,
    space_id: str,
    target_type: str,
    target_ids: Iterable[str],
    as_of_system_time: datetime,
    graph_id: str = "",
) -> dict[str, tuple[dict[str, Any], FactRevision]]:
    ids = list(dict.fromkeys(target_ids))
    if not ids:
        return {}
    statement = select(FactRevision).where(
        FactRevision.space_id == space_id,
        FactRevision.target_type == target_type,
        FactRevision.target_id.in_(ids),
        FactRevision.asserted_at <= as_of_system_time,
        or_(
            FactRevision.superseded_at.is_(None),
            FactRevision.superseded_at > as_of_system_time,
        ),
    )
    if graph_id:
        statement = statement.where(FactRevision.graph_id == graph_id)
    return {
        revision.target_id: (revision.after_snapshot or {}, revision)
        for revision in ordered_models(
            db,
            statement,
            model=FactRevision,
            order_by=(FactRevision.revision_no.desc(),),
        )
    }


def _visible_report_clause(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
):
    visible = visible_report_ids(db, space_id=space_id, viewer=viewer)
    return None if visible is None else Report.id.in_(visible)


def _report_ids_from_clause(db: Session, *, space_id: str, viewer: Viewer):
    visible = visible_report_ids(db, space_id=space_id, viewer=viewer)
    return None if visible is None else visible


def get_report(
    db: Session,
    *,
    space_id: str,
    report_id: str,
    viewer: Viewer,
) -> Report:
    report = db.get(Report, report_id)
    if report is None or report.space_id != space_id or report.deleted_at is not None:
        raise LookupError("报文不存在")
    ensure_report_visible(db, report, viewer)
    return report


def _latest_run(db: Session, report_id: str) -> ExtractionRun | None:
    rows = ordered_models(
        db,
        select(ExtractionRun).where(ExtractionRun.report_id == report_id),
        model=ExtractionRun,
        order_by=(
            ExtractionRun.created_at.desc(),
            ExtractionRun.id.desc(),
        ),
        limit=1,
    )
    return rows[0] if rows else None


def current_report_run(
    db: Session,
    *,
    space_id: str,
    report_id: str,
    report_version_id: str,
) -> ExtractionRun | None:
    base_filters = [
        ExtractionRun.space_id == space_id,
        ExtractionRun.report_id == report_id,
        ExtractionRun.report_version_id == report_version_id,
    ]
    successful = ordered_models(
        db,
        select(ExtractionRun).where(
            *base_filters,
            ExtractionRun.status.in_(("success", "success_with_warnings")),
        ),
        model=ExtractionRun,
        order_by=(
            ExtractionRun.created_at.desc(),
            ExtractionRun.id.desc(),
        ),
        limit=1,
    )
    if successful:
        return successful[0]
    latest = ordered_models(
        db,
        select(ExtractionRun).where(*base_filters),
        model=ExtractionRun,
        order_by=(
            ExtractionRun.created_at.desc(),
            ExtractionRun.id.desc(),
        ),
        limit=1,
    )
    return latest[0] if latest else None


def _serialize_run(run: ExtractionRun | None) -> dict[str, Any] | None:
    if run is None:
        return None
    stage_status = {
        key: value
        for key, value in (run.stage_status or {}).items()
        if key != "quality_gate"
    }
    return {
        "id": run.id,
        "status": run.status,
        "stage": run.current_stage,
        "stage_status": stage_status,
        "pipeline_version": run.pipeline_version,
        "model_version": run.model_version,
        "prompt_version": run.prompt_version,
        "lexicon_version": run.lexicon_version,
        "ontology_version": run.ontology_version,
        "counts": run.counts or {},
        "warnings": visible_report_warnings(run.warnings),
        "error_message": run.error_message,
        "retry_count": run.retry_count,
        "cooperative_cancel": True,
        "checkpoint_resume": False,
        "recovery_semantics": "full_restart",
        "started_at": _dt(run.started_at),
        "finished_at": _dt(run.finished_at),
        "created_at": _dt(run.created_at),
    }


def compare_extraction_runs(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    report_id: str,
    left_run_id: str,
    right_run_id: str,
) -> dict[str, Any]:
    get_report(
        db,
        space_id=space_id,
        report_id=report_id,
        viewer=viewer,
    )
    left = db.get(ExtractionRun, left_run_id)
    right = db.get(ExtractionRun, right_run_id)
    if (
        left is None
        or right is None
        or left.space_id != space_id
        or right.space_id != space_id
        or left.report_id != report_id
        or right.report_id != report_id
    ):
        raise LookupError("抽取运行不存在或不属于该报文")

    def ids(run_id: str, model) -> set[str]:
        return {
            item.id
            for item in db.scalars(
                select(model).where(model.extraction_run_id == run_id)
            ).all()
        }

    left_mentions = ids(left_run_id, EntityMention)
    right_mentions = ids(right_run_id, EntityMention)
    left_assertions = ids(left_run_id, Assertion)
    right_assertions = ids(right_run_id, Assertion)
    left_events = {
        item.event_id
        for item in db.scalars(
            select(Assertion).where(
                Assertion.extraction_run_id == left_run_id,
                Assertion.event_id.is_not(None),
            )
        ).all()
    }
    right_events = {
        item.event_id
        for item in db.scalars(
            select(Assertion).where(
                Assertion.extraction_run_id == right_run_id,
                Assertion.event_id.is_not(None),
            )
        ).all()
    }
    return {
        "report_id": report_id,
        "left": _serialize_run(left),
        "right": _serialize_run(right),
        "counts_delta": {
            key: int((right.counts or {}).get(key, 0))
            - int((left.counts or {}).get(key, 0))
            for key in set(left.counts or {}) | set(right.counts or {})
        },
        "differences": {
            "mentions_added": sorted(right_mentions - left_mentions),
            "mentions_removed": sorted(left_mentions - right_mentions),
            "assertions_added": sorted(right_assertions - left_assertions),
            "assertions_removed": sorted(left_assertions - right_assertions),
            "events_added": sorted(right_events - left_events),
            "events_removed": sorted(left_events - right_events),
        },
    }


DEFAULT_GRAPH_ID = "default"


def _graph_collection_snapshot(collection: ReportGraphCollection) -> dict[str, Any]:
    return {
        "id": collection.id,
        "space_id": collection.space_id,
        "name": collection.name,
        "description": collection.description or "",
        "status": collection.status or "active",
        "lifecycle_status": collection.lifecycle_status or "active",
        "current_version_number": int(collection.current_version_number or 0),
        "is_default": bool(collection.is_default),
        "created_by": collection.created_by or "",
        "deleted_at": _dt(collection.deleted_at),
        "deleted_by": collection.deleted_by or "",
        "delete_reason": collection.delete_reason or "",
    }


def _record_graph_collection_version(
    db: Session,
    *,
    collection: ReportGraphCollection,
    operation_type: str,
    reason: str,
    actor: str,
    details: dict[str, Any] | None = None,
) -> ReportGraphCollectionVersion:
    snapshot = _graph_collection_snapshot(collection)
    if details:
        snapshot["change"] = details
    version = ReportGraphCollectionVersion(
        space_id=collection.space_id,
        graph_id=collection.id,
        version_number=int(collection.current_version_number or 0),
        operation_type=operation_type,
        lifecycle_status=collection.lifecycle_status or "active",
        reason=reason.strip(),
        actor=actor.strip(),
        snapshot_json=snapshot,
    )
    db.add(version)
    return version


def _bump_graph_collection_version(
    db: Session,
    *,
    collection: ReportGraphCollection,
    operation_type: str,
    reason: str,
    actor: str,
    details: dict[str, Any] | None = None,
) -> int:
    collection.current_version_number = int(collection.current_version_number or 0) + 1
    _record_graph_collection_version(
        db,
        collection=collection,
        operation_type=operation_type,
        reason=reason,
        actor=actor,
        details=details,
    )
    return collection.current_version_number


def ensure_default_graph_collection(
    db: Session,
    *,
    space_id: str,
) -> ReportGraphCollection:
    collection = db.scalar(
        select(ReportGraphCollection)
        .where(
            ReportGraphCollection.space_id == space_id,
            ReportGraphCollection.id == DEFAULT_GRAPH_ID,
        )
        .limit(1)
    )
    if collection is not None:
        return collection
    collection = ReportGraphCollection(
        id=DEFAULT_GRAPH_ID,
        space_id=space_id,
        name="默认图谱",
        description="系统默认图谱库",
        status="active",
        lifecycle_status="active",
        current_version_number=0,
        is_default=not bool(
            db.scalar(
                select(func.count(ReportGraphCollection.id)).where(
                    ReportGraphCollection.space_id == space_id,
                    ReportGraphCollection.status == "active",
                )
            )
            or 0
        ),
        created_by="system",
    )
    db.add(collection)
    db.flush()
    db.commit()
    db.refresh(collection)
    return collection


def list_graph_collections(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer | None = None,
    include_deleted: bool = False,
) -> list[dict[str, Any]]:
    ensure_default_graph_collection(db, space_id=space_id)
    statement = select(ReportGraphCollection).where(
        ReportGraphCollection.space_id == space_id
    )
    if not include_deleted:
        statement = statement.where(
            ReportGraphCollection.lifecycle_status != "deleted"
        )
    collections = list(
        db.scalars(
            statement
            .order_by(
                ReportGraphCollection.is_default.desc(),
                ReportGraphCollection.created_at.asc(),
            )
        ).all()
    )
    count_statement = (
        select(Report.graph_id, func.count(Report.id))
        .where(
            Report.space_id == space_id,
            Report.deleted_at.is_(None),
            Report.report_type != MANUAL_EDIT_REPORT_TYPE,
        )
        .group_by(Report.graph_id)
    )
    if viewer is not None:
        visible = visible_report_ids(db, space_id=space_id, viewer=viewer)
        if visible is not None:
            count_statement = count_statement.where(Report.id.in_(visible))
    counts = dict(db.execute(count_statement).all())
    return [
        {
            "id": collection.id,
            "space_id": collection.space_id,
            "name": collection.name,
            "description": collection.description,
            "status": collection.status,
            "lifecycle_status": collection.lifecycle_status or "active",
            "current_version_number": int(collection.current_version_number or 0),
            "is_default": collection.is_default,
            "report_count": int(counts.get(collection.id, 0)),
            "created_by": collection.created_by,
            "deleted_at": _dt(collection.deleted_at),
            "deleted_by": collection.deleted_by or "",
            "delete_reason": collection.delete_reason or "",
            "created_at": _dt(collection.created_at),
            "updated_at": _dt(collection.updated_at),
        }
        for collection in collections
    ]


def create_graph_collection(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    name: str,
    description: str = "",
) -> dict[str, Any]:
    normalized = name.strip()
    if not normalized:
        raise ValueError("图谱库名称不能为空")
    normalized_name = normalize_resource_name(normalized)
    existing = next(
        (
            item
            for item in db.scalars(
                select(ReportGraphCollection).where(
                    ReportGraphCollection.space_id == space_id
                )
            )
            if normalize_resource_name(item.name) == normalized_name
        ),
        None,
    )
    if existing is not None:
        raise ValueError("图谱库名称已存在")
    collection = ReportGraphCollection(
        space_id=space_id,
        name=normalized,
        name_normalized=normalized_name,
        description=description.strip(),
        status="active",
        lifecycle_status="active",
        current_version_number=0,
        is_default=False,
        created_by=viewer.subject,
    )
    try:
        db.add(collection)
        db.flush()
        audit(
            db,
            space_id=space_id,
            viewer=viewer,
            action="report.graph_collection.create",
            target_type="graph_collection",
            target_id=collection.id,
            detail={"name": collection.name},
        )
        db.commit()
    except IntegrityError as error:
        db.rollback()
        raise ValueError("图谱库名称已存在") from error
    db.refresh(collection)
    return {
        "id": collection.id,
        "space_id": collection.space_id,
        "name": collection.name,
        "description": collection.description,
        "status": collection.status,
        "lifecycle_status": collection.lifecycle_status or "active",
        "current_version_number": int(collection.current_version_number or 0),
        "is_default": collection.is_default,
        "report_count": 0,
        "created_by": collection.created_by,
        "created_at": _dt(collection.created_at),
        "updated_at": _dt(collection.updated_at),
    }


def _get_graph_collection(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
) -> ReportGraphCollection:
    if graph_id == DEFAULT_GRAPH_ID:
        ensure_default_graph_collection(db, space_id=space_id)
    collection = db.get(ReportGraphCollection, graph_id)
    if collection is None or collection.space_id != space_id:
        raise LookupError("图谱库不存在")
    return collection


def _authorize_graph_collection_mutation(
    collection: ReportGraphCollection,
    viewer: Viewer,
) -> None:
    if not viewer.is_admin and collection.created_by != viewer.subject:
        raise PermissionError("只能管理自己创建的图谱库")


def _active_graph_report_run(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
) -> str | None:
    return db.scalar(
        select(ExtractionRun.id)
        .join(Report, Report.id == ExtractionRun.report_id)
        .where(
            ExtractionRun.space_id == space_id,
            Report.space_id == space_id,
            Report.graph_id == graph_id,
            ExtractionRun.status.in_(("queued", "running", "cancelling")),
        )
        .limit(1)
    )


def soft_delete_graph_collection(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    viewer: Viewer,
    reason: str,
) -> dict[str, Any]:
    collection = _get_graph_collection(db, space_id=space_id, graph_id=graph_id)
    if collection.is_default or collection.id == DEFAULT_GRAPH_ID:
        raise ValueError("默认图谱库不能删除")
    _authorize_graph_collection_mutation(collection, viewer)
    if collection.lifecycle_status == "deleted":
        raise ValueError("图谱库已在已删除列表")
    normalized_reason = reason.strip()
    if not normalized_reason:
        raise ValueError("删除图谱库需要填写原因")
    if _active_graph_report_run(db, space_id=space_id, graph_id=graph_id):
        raise ValueError("图谱库内仍有运行中的报文抽取任务")

    now = utc_now()
    collection.status = "deleted"
    collection.lifecycle_status = "deleted"
    collection.deleted_at = now
    collection.deleted_by = viewer.subject
    collection.delete_reason = normalized_reason
    collection.current_version_number = int(collection.current_version_number or 0) + 1
    _record_graph_collection_version(
        db,
        collection=collection,
        operation_type="delete_collection",
        reason=normalized_reason,
        actor=viewer.subject,
    )
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.graph_collection.delete",
        target_type="graph_collection",
        target_id=graph_id,
        detail={
            "name": collection.name,
            "mode": "soft",
            "reason": normalized_reason,
            "version": collection.current_version_number,
        },
    )
    db.commit()
    db.refresh(collection)
    return {
        "deleted_graph_id": graph_id,
        "name": collection.name,
        "mode": "soft",
        "lifecycle_status": "deleted",
        "current_version_number": int(collection.current_version_number or 0),
        "deleted_at": _dt(collection.deleted_at),
    }


def restore_graph_collection(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    viewer: Viewer,
    reason: str = "",
) -> dict[str, Any]:
    collection = _get_graph_collection(db, space_id=space_id, graph_id=graph_id)
    if collection.is_default or collection.id == DEFAULT_GRAPH_ID:
        raise ValueError("默认图谱库无需恢复")
    _authorize_graph_collection_mutation(collection, viewer)
    if collection.lifecycle_status != "deleted" or collection.deleted_at is None:
        raise ValueError("图谱库未删除，无需恢复")

    normalized_reason = reason.strip() or "恢复已删除图谱库"
    collection.status = "active"
    collection.lifecycle_status = "active"
    collection.deleted_at = None
    collection.deleted_by = ""
    collection.delete_reason = ""
    collection.current_version_number = int(collection.current_version_number or 0) + 1
    _record_graph_collection_version(
        db,
        collection=collection,
        operation_type="restore_collection",
        reason=normalized_reason,
        actor=viewer.subject,
    )
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.graph_collection.restore",
        target_type="graph_collection",
        target_id=graph_id,
        detail={
            "name": collection.name,
            "reason": normalized_reason,
            "version": collection.current_version_number,
        },
    )
    db.commit()
    db.refresh(collection)
    return {
        "restored_graph_id": graph_id,
        "name": collection.name,
        "lifecycle_status": "active",
        "current_version_number": int(collection.current_version_number or 0),
    }


def list_graph_collection_versions(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    viewer: Viewer,
) -> list[dict[str, Any]]:
    _get_graph_collection(db, space_id=space_id, graph_id=graph_id)
    versions = list(
        db.scalars(
            select(ReportGraphCollectionVersion)
            .where(
                ReportGraphCollectionVersion.space_id == space_id,
                ReportGraphCollectionVersion.graph_id == graph_id,
            )
            .order_by(
                ReportGraphCollectionVersion.version_number.desc(),
                ReportGraphCollectionVersion.created_at.desc(),
            )
        ).all()
    )
    return [
        {
            "id": item.id,
            "space_id": item.space_id,
            "graph_id": item.graph_id,
            "version_number": int(item.version_number or 0),
            "operation_type": item.operation_type,
            "lifecycle_status": item.lifecycle_status,
            "reason": item.reason or "",
            "actor": item.actor or "",
            "snapshot": item.snapshot_json or {},
            "created_at": _dt(item.created_at),
        }
        for item in versions
    ]


def delete_graph_collection(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    viewer: Viewer,
    reason: str,
) -> dict[str, Any]:
    collection = _get_graph_collection(db, space_id=space_id, graph_id=graph_id)
    if collection.is_default or collection.id == DEFAULT_GRAPH_ID:
        raise ValueError("默认图谱库不能删除")
    _authorize_graph_collection_mutation(collection, viewer)
    normalized_reason = reason.strip()
    if not normalized_reason:
        raise ValueError("彻底删除图谱库需要填写原因")
    if _active_graph_report_run(db, space_id=space_id, graph_id=graph_id):
        raise ValueError("图谱库内仍有运行中的报文抽取任务")

    reports = list(
        db.scalars(
            select(Report)
            .where(
                Report.space_id == space_id,
                Report.graph_id == graph_id,
            )
            .order_by(Report.created_at, Report.id)
        ).all()
    )
    source_uris: set[str] = set()
    deleted_report_ids: list[str] = []
    deleted_entity_ids: set[str] = set()
    deleted_assertion_ids: set[str] = set()
    deleted_event_ids: set[str] = set()
    # The collection-level ownership check above is the authorization boundary.
    # Individual reports in the collection may belong to other editors, and the
    # internal manual-edit anchor may have been created before its owner was
    # recorded. Delete those children under the already-authorized actor.
    collection_delete_viewer = Viewer(
        subject=viewer.subject,
        is_admin=True,
        trace_id=viewer.trace_id,
        roles=viewer.roles,
        permissions=viewer.permissions,
    )
    for report in reports:
        # Soft-deleted reports cannot be passed to delete_report(); restore the
        # internal marker only long enough to run the normal hard-delete path.
        if report.deleted_at is not None:
            report.deleted_at = None
            db.flush()
        result = delete_report(
            db,
            space_id=space_id,
            report_id=report.id,
            viewer=collection_delete_viewer,
        )
        if report.report_type != MANUAL_EDIT_REPORT_TYPE:
            deleted_report_ids.append(report.id)
        source_uris.update(str(uri) for uri in result.get("source_uris", []) if uri)
        deleted_entity_ids.update(str(item) for item in result.get("deleted_entity_ids", []))
        deleted_assertion_ids.update(
            str(item) for item in result.get("deleted_assertion_ids", [])
        )
        deleted_event_ids.update(str(item) for item in result.get("deleted_event_ids", []))

    purge_result = purge_orphan_graph_records(
        db,
        space_id=space_id,
        graph_id=graph_id,
    )
    remaining_reports = int(
        db.scalar(
            select(func.count(Report.id)).where(
                Report.space_id == space_id,
                Report.graph_id == graph_id,
            )
        )
        or 0
    )
    if remaining_reports:
        raise ValueError(f"图谱库仍有 {remaining_reports} 份报文，未删除图谱库")

    collection_name = collection.name
    version_count = int(
        db.scalar(
            select(func.count(ReportGraphCollectionVersion.id)).where(
                ReportGraphCollectionVersion.space_id == space_id,
                ReportGraphCollectionVersion.graph_id == graph_id,
            )
        )
        or 0
    )
    db.execute(
        delete(ReportGraphCollectionVersion).where(
            ReportGraphCollectionVersion.space_id == space_id,
            ReportGraphCollectionVersion.graph_id == graph_id,
        )
    )
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.graph_collection.hard_delete",
        target_type="graph_collection",
        target_id=graph_id,
        detail={
            "name": collection_name,
            "reason": normalized_reason,
            "versions": version_count,
            "reports": len(deleted_report_ids),
            "entities": len(deleted_entity_ids),
            "assertions": len(deleted_assertion_ids),
            "events": len(deleted_event_ids),
        },
    )
    db.delete(collection)
    db.commit()
    return {
        "deleted_graph_id": graph_id,
        "name": collection_name,
        "mode": "hard",
        "deleted_reports": len(deleted_report_ids),
        "deleted_report_ids": deleted_report_ids,
        "deleted_entities": len(deleted_entity_ids),
        "deleted_assertions": len(deleted_assertion_ids),
        "deleted_events": len(deleted_event_ids),
        "deleted_versions": version_count,
        "orphan_cleanup": purge_result,
        "source_uris": sorted(source_uris),
    }


def _graph_report_ids(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    graph_id: str,
) -> set[str]:
    statement = select(Report.id).where(
        Report.space_id == space_id,
        Report.graph_id == graph_id,
        Report.deleted_at.is_(None),
    )
    visible = visible_report_ids(db, space_id=space_id, viewer=viewer)
    graph_ids = set(db.scalars(statement).all())
    return graph_ids if visible is None else graph_ids & visible


def list_reports(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    page: int,
    page_size: int,
    q: str = "",
    status: str = "",
    report_type: str = "",
    graph_id: str = DEFAULT_GRAPH_ID,
) -> dict[str, Any]:
    filters = [
        Report.space_id == space_id,
        Report.deleted_at.is_(None),
        Report.report_type != MANUAL_EDIT_REPORT_TYPE,
    ]
    visible_clause = _visible_report_clause(
        db,
        space_id=space_id,
        viewer=viewer,
    )
    if visible_clause is not None:
        filters.append(visible_clause)
    if q.strip():
        pattern = f"%{q.strip()}%"
        filters.append(
            or_(
                Report.title.ilike(pattern),
                Report.issuer.ilike(pattern),
                Report.receiver.ilike(pattern),
            )
        )
    if status:
        filters.append(Report.parse_status == status)
    if report_type:
        filters.append(Report.report_type == report_type)
    if graph_id:
        filters.append(Report.graph_id == graph_id)
    total = db.scalar(select(func.count(Report.id)).where(*filters)) or 0
    reports = list(
        db.scalars(
            select(Report)
            .where(*filters)
            .order_by(Report.created_at.desc(), Report.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
    )
    entries = []
    for report in reports:
        run = _latest_run(db, report.id)
        report_sync_rows = ordered_models(
            db,
            select(GraphOutbox).where(
                GraphOutbox.space_id == space_id,
                GraphOutbox.aggregate_type == "report",
                GraphOutbox.aggregate_id == report.id,
            ),
            model=GraphOutbox,
            order_by=(GraphOutbox.created_at.desc(),),
            limit=1,
        )
        report_sync = report_sync_rows[0] if report_sync_rows else None
        pending_entities = (
            db.scalar(
                select(func.count(func.distinct(Entity.id)))
                .select_from(Entity)
                .join(EntityMention, EntityMention.entity_id == Entity.id)
                .where(
                    Entity.space_id == space_id,
                    Entity.graph_id == report.graph_id,
                    Entity.deleted_at.is_(None),
                    Entity.status.in_(("review", "candidate")),
                    Entity.entity_type.notin_(NON_GRAPH_ENTITY_TYPES),
                    Entity.canonical_name.notin_(GENERIC_GRAPH_ENTITY_LABELS),
                    Entity.review_status == "pending",
                    EntityMention.report_id == report.id,
                )
            )
            or 0
        )
        pending_assertions = (
            db.scalar(
                select(func.count(Assertion.id))
                .join(
                    ReportVersion,
                    ReportVersion.id == Assertion.report_version_id,
                )
                .where(
                    Assertion.space_id == space_id,
                    Assertion.graph_id == report.graph_id,
                    Assertion.deleted_at.is_(None),
                    Assertion.status == "review",
                    ReportVersion.report_id == report.id,
                )
            )
            or 0
        )
        pending_events = (
            db.scalar(
                select(func.count(ReportEvent.id)).where(
                    ReportEvent.space_id == space_id,
                    ReportEvent.graph_id == report.graph_id,
                    ReportEvent.deleted_at.is_(None),
                    ReportEvent.review_status == "pending",
                    ReportEvent.id.in_(
                        _report_event_ids_for_version(
                            report_id=report.id,
                            report_version_id=report.current_version_id,
                        )
                    ),
                )
            )
            or 0
        )
        entity_count = (
            db.scalar(
                select(func.count(func.distinct(Entity.id)))
                .select_from(Entity)
                .join(EntityMention, EntityMention.entity_id == Entity.id)
                .where(
                    Entity.space_id == space_id,
                    Entity.graph_id == report.graph_id,
                    Entity.deleted_at.is_(None),
                    EntityMention.report_id == report.id,
                )
            )
            or 0
        )
        relation_count = (
            db.scalar(
                select(func.count(Assertion.id)).where(
                    Assertion.space_id == space_id,
                    Assertion.graph_id == report.graph_id,
                    Assertion.deleted_at.is_(None),
                    Assertion.report_version_id == report.current_version_id,
                )
            )
            or 0
        )
        event_count = (
            db.scalar(
                select(func.count(ReportEvent.id)).where(
                    ReportEvent.space_id == space_id,
                    ReportEvent.graph_id == report.graph_id,
                    ReportEvent.deleted_at.is_(None),
                    ReportEvent.id.in_(
                        _report_event_ids_for_version(
                            report_id=report.id,
                            report_version_id=report.current_version_id,
                        )
                    ),
                )
            )
            or 0
        )
        time_count = (
            db.scalar(
                select(func.count(func.distinct(Assertion.occurred_at))).where(
                    Assertion.space_id == space_id,
                    Assertion.graph_id == report.graph_id,
                    Assertion.deleted_at.is_(None),
                    Assertion.report_version_id == report.current_version_id,
                    Assertion.occurred_at.is_not(None),
                )
            )
            or 0
        )
        event_time_count = (
            db.scalar(
                select(func.count(ReportEvent.id)).where(
                    ReportEvent.id.in_(
                        _report_event_ids_for_version(
                            report_id=report.id,
                            report_version_id=report.current_version_id,
                        )
                    ),
                    ReportEvent.space_id == space_id,
                    ReportEvent.graph_id == report.graph_id,
                    ReportEvent.deleted_at.is_(None),
                    ReportEvent.time_start.is_not(None),
                )
            )
            or 0
        )
        entries.append(
            {
                "id": report.id,
                "graph_id": report.graph_id,
                "title": report.title,
                "report_type": report.report_type,
                "issuer": report.issuer,
                "issuer_or_owner": report.issuer or report.owner_subject,
                "classification": report.classification,
                "security_scope": report.security_scope,
                "parse_status": report.parse_status,
                "parse_error": report.parse_error,
                "issued_at": _dt(report.issued_at),
                "received_at": _dt(report.received_at),
                "created_at": _dt(report.created_at),
                "page_count": report.page_count,
                "current_version_id": report.current_version_id,
                "latest_run": _serialize_run(run),
                "entity_count": int(entity_count),
                "relation_count": int(relation_count),
                "event_count": int(event_count),
                "time_count": int(time_count + event_time_count),
                "pending_review_count": int(
                    pending_entities + pending_assertions + pending_events
                ),
                "graph_sync_status": (
                    report_sync.status if report_sync is not None else "not_started"
                ),
            }
        )
    return _page_result(
        entries,
        page=page,
        page_size=page_size,
        total=int(total),
    )


def _version_relation_snapshot(
    db: Session,
    *,
    report: Report,
    version: ReportVersion,
) -> dict[str, dict[str, Any]]:
    entity_names = {
        item.id: item.canonical_name
        for item in db.scalars(
            select(Entity).where(
                Entity.space_id == report.space_id,
                Entity.graph_id == report.graph_id,
            )
        ).all()
    }
    predicate_names = {
        item.id: item.canonical_name
        for item in db.scalars(
            select(Predicate).where(Predicate.space_id == report.space_id)
        ).all()
    }
    snapshots: dict[str, dict[str, Any]] = {}
    revisions = ordered_models(
        db,
        select(FactRevision).where(
            FactRevision.space_id == report.space_id,
            FactRevision.target_type == "assertion",
            FactRevision.report_version_id == version.id,
        ),
        model=FactRevision,
        order_by=(
            FactRevision.asserted_at.asc(),
            FactRevision.revision_no.asc(),
        ),
    )
    for revision in revisions:
        snapshot = dict(revision.after_snapshot or {})
        if snapshot:
            snapshots[str(snapshot.get("assertion_key") or revision.target_id)] = (
                snapshot
            )
    for assertion in db.scalars(
        select(Assertion).where(
            Assertion.report_version_id == version.id,
            Assertion.deleted_at.is_(None),
        )
    ).all():
        snapshots[assertion.assertion_key] = {
            "assertion_key": assertion.assertion_key,
            "subject_entity_id": assertion.subject_entity_id,
            "predicate_id": assertion.predicate_id,
            "object_entity_id": assertion.object_entity_id,
            "occurred_at": _dt(assertion.occurred_at),
            "valid_from": _dt(assertion.valid_from),
            "valid_to": _dt(assertion.valid_to),
            "modality": assertion.modality,
            "status": assertion.status,
            "confidence": assertion.confidence,
        }
    serialized: dict[str, dict[str, Any]] = {}
    for key, snapshot in snapshots.items():
        subject_id = str(snapshot.get("subject_entity_id") or "")
        predicate_id = str(snapshot.get("predicate_id") or "")
        object_id = str(snapshot.get("object_entity_id") or "")
        occurred_at = snapshot.get("occurred_at") or snapshot.get("valid_from")
        valid_from = snapshot.get("valid_from")
        valid_to = snapshot.get("valid_to")
        modality = snapshot.get("modality") or "unknown"
        semantic_key = hashlib.sha256(
            "\0".join(
                (
                    subject_id,
                    predicate_id,
                    object_id,
                    str(occurred_at or ""),
                    str(valid_from or ""),
                    str(valid_to or ""),
                    str(modality),
                )
            ).encode("utf-8")
        ).hexdigest()
        serialized[semantic_key] = {
            "key": semantic_key,
            "subject": entity_names.get(subject_id, subject_id or "—"),
            "predicate": predicate_names.get(predicate_id, predicate_id or "—"),
            "object": entity_names.get(object_id, object_id or "—"),
            "occurred_at": occurred_at,
            "valid_from": valid_from,
            "valid_to": valid_to,
            "modality": modality,
            "status": snapshot.get("status") or "unknown",
            "confidence": float(snapshot.get("confidence") or 0),
        }
    return serialized


def _report_version_relation_changes(
    db: Session,
    *,
    report: Report,
    versions: list[ReportVersion],
) -> dict[str, Any]:
    current = next(
        (item for item in versions if item.id == report.current_version_id),
        versions[0] if versions else None,
    )
    if current is None:
        return {
            "from_version_id": "",
            "to_version_id": "",
            "added": [],
            "removed": [],
            "unchanged_count": 0,
        }
    previous = next(
        (
            item
            for item in sorted(
                versions,
                key=lambda row: row.version_number,
                reverse=True,
            )
            if item.version_number < current.version_number
        ),
        None,
    )
    current_snapshot = _version_relation_snapshot(
        db,
        report=report,
        version=current,
    )
    if previous is None:
        return {
            "from_version_id": "",
            "to_version_id": current.id,
            "added": [],
            "removed": [],
            "unchanged_count": len(current_snapshot),
        }
    previous_snapshot = _version_relation_snapshot(
        db,
        report=report,
        version=previous,
    )
    current_keys = set(current_snapshot)
    previous_keys = set(previous_snapshot)
    added = [current_snapshot[key] for key in sorted(current_keys - previous_keys)][
        :200
    ]
    removed = [previous_snapshot[key] for key in sorted(previous_keys - current_keys)][
        :200
    ]
    return {
        "from_version_id": previous.id,
        "from_version_number": previous.version_number,
        "to_version_id": current.id,
        "to_version_number": current.version_number,
        "added": added,
        "removed": removed,
        "unchanged_count": len(current_keys & previous_keys),
        "truncated": len(current_keys - previous_keys) > len(added)
        or len(previous_keys - current_keys) > len(removed),
    }


def report_detail(
    db: Session,
    *,
    space_id: str,
    report_id: str,
    viewer: Viewer,
    page_size: int = 20,
) -> dict[str, Any]:
    report = get_report(
        db,
        space_id=space_id,
        report_id=report_id,
        viewer=viewer,
    )
    version = (
        db.get(ReportVersion, report.current_version_id)
        if report.current_version_id
        else None
    )
    runs = ordered_models(
        db,
        select(ExtractionRun).where(ExtractionRun.report_id == report.id),
        model=ExtractionRun,
        order_by=(
            ExtractionRun.created_at.desc(),
            ExtractionRun.id.desc(),
        ),
    )
    versions = ordered_models(
        db,
        select(ReportVersion).where(ReportVersion.report_id == report.id),
        model=ReportVersion,
        order_by=(ReportVersion.version_number.desc(),),
    )
    current_run = current_report_run(
        db,
        space_id=space_id,
        report_id=report.id,
        report_version_id=report.current_version_id,
    )
    chunk_filters = [
        ReportChunk.report_id == report.id,
        ReportChunk.report_version_id == report.current_version_id,
    ]
    if current_run is not None:
        chunk_filters.append(ReportChunk.extraction_run_id == current_run.id)
    chunks = ordered_models(
        db,
        select(ReportChunk).where(*chunk_filters),
        model=ReportChunk,
        order_by=(ReportChunk.chunk_index.asc(),),
        limit=max(1, min(200, page_size)),
    )
    mention_filters = [
        EntityMention.report_id == report.id,
        EntityMention.report_version_id == report.current_version_id,
    ]
    if current_run is not None:
        mention_filters.append(EntityMention.extraction_run_id == current_run.id)
    mentions = ordered_models(
        db,
        select(EntityMention).where(*mention_filters),
        model=EntityMention,
        order_by=(EntityMention.created_at.asc(),),
        limit=max(1, min(200, page_size)),
    )
    assertion_filters = [
        Assertion.report_version_id == report.current_version_id,
        Assertion.graph_id == report.graph_id,
        Assertion.deleted_at.is_(None),
    ]
    assertions = ordered_models(
        db,
        select(Assertion).where(*assertion_filters),
        model=Assertion,
        order_by=(
            Assertion.occurred_at.desc(),
            Assertion.created_at.desc(),
        ),
        limit=max(1, min(200, page_size)),
    )
    assertion_cache = _assertion_serialization_cache(db, assertions)
    events = ordered_models(
        db,
        select(ReportEvent).where(
            ReportEvent.id.in_(
                _report_event_ids_for_version(
                    report_id=report.id,
                    report_version_id=report.current_version_id,
                )
            ),
            ReportEvent.space_id == space_id,
            ReportEvent.graph_id == report.graph_id,
            ReportEvent.deleted_at.is_(None),
        ),
        model=ReportEvent,
        order_by=(
            ReportEvent.time_start.desc(),
            ReportEvent.created_at.desc(),
            ReportEvent.id.desc(),
        ),
        limit=max(1, min(200, page_size)),
    )
    event_cache = _event_serialization_cache(db, events)
    reviews = ordered_models(
        db,
        select(ReviewDecision).where(
            ReviewDecision.space_id == space_id,
            ReviewDecision.target_id.in_(
                [
                    *[item.id for item in mentions],
                    *[item.id for item in assertions],
                    *[item.id for item in events],
                ]
            ),
        ),
        model=ReviewDecision,
        order_by=(ReviewDecision.reviewed_at.desc(),),
        limit=100,
    )
    pending_entity_count = (
        db.scalar(
            select(func.count(func.distinct(Entity.id)))
            .select_from(Entity)
            .join(EntityMention, EntityMention.entity_id == Entity.id)
            .where(
                Entity.space_id == space_id,
                Entity.graph_id == report.graph_id,
                Entity.deleted_at.is_(None),
                Entity.status.in_(("review", "candidate")),
                Entity.entity_type.notin_(NON_GRAPH_ENTITY_TYPES),
                Entity.canonical_name.notin_(GENERIC_GRAPH_ENTITY_LABELS),
                Entity.review_status == "pending",
                EntityMention.report_id == report.id,
            )
        )
        or 0
    )
    section_totals = {
        "chunks": int(
            db.scalar(select(func.count(ReportChunk.id)).where(*chunk_filters)) or 0
        ),
        "mentions": int(
            db.scalar(select(func.count(EntityMention.id)).where(*mention_filters)) or 0
        ),
        "assertions": int(
            db.scalar(select(func.count(Assertion.id)).where(*assertion_filters)) or 0
        ),
        "events": int(
            db.scalar(
                select(func.count(ReportEvent.id)).where(
                    ReportEvent.id.in_(
                        _report_event_ids_for_version(
                            report_id=report.id,
                            report_version_id=report.current_version_id,
                        )
                    ),
                    ReportEvent.space_id == space_id,
                    ReportEvent.graph_id == report.graph_id,
                    ReportEvent.deleted_at.is_(None),
                )
            )
            or 0
        ),
        "review_items": int(
            db.scalar(
                select(func.count(ReviewDecision.id)).where(
                    ReviewDecision.space_id == space_id,
                    ReviewDecision.target_id.in_(
                        [
                            *[item.id for item in mentions],
                            *[item.id for item in assertions],
                            *[item.id for item in events],
                        ]
                    ),
                )
            )
            or 0
        ),
    }
    pending_assertion_count = (
        db.scalar(
            select(func.count(Assertion.id)).where(
                *assertion_filters,
                Assertion.status == "review",
            )
        )
        or 0
    )
    pending_event_count = (
        db.scalar(
            select(func.count(ReportEvent.id)).where(
                ReportEvent.id.in_(
                    _report_event_ids_for_version(
                        report_id=report.id,
                        report_version_id=report.current_version_id,
                    )
                ),
                ReportEvent.space_id == space_id,
                ReportEvent.graph_id == report.graph_id,
                ReportEvent.deleted_at.is_(None),
                ReportEvent.review_status == "pending",
            )
        )
        or 0
    )
    section_totals["review_items"] = int(
        pending_entity_count + pending_assertion_count + pending_event_count
    )
    report_sync_rows = ordered_models(
        db,
        select(GraphOutbox).where(
            GraphOutbox.space_id == space_id,
            GraphOutbox.aggregate_type == "report",
            GraphOutbox.aggregate_id == report.id,
        ),
        model=GraphOutbox,
        order_by=(GraphOutbox.created_at.desc(),),
        limit=1,
    )
    report_sync = report_sync_rows[0] if report_sync_rows else None
    version_history = []
    for item in versions:
        relation_count = int(
            db.scalar(
                select(func.count(Assertion.id)).where(
                    Assertion.report_version_id == item.id,
                    Assertion.deleted_at.is_(None),
                )
            )
            or 0
        )
        if relation_count == 0:
            relation_count = int(
                db.scalar(
                    select(func.count(func.distinct(FactRevision.target_id))).where(
                        FactRevision.target_type == "assertion",
                        FactRevision.report_version_id == item.id,
                    )
                )
                or 0
            )
        version_runs = [run for run in runs if run.report_version_id == item.id]
        version_history.append(
            {
                "id": item.id,
                "version_number": item.version_number,
                "original_name": item.original_name,
                "file_fingerprint": item.file_fingerprint,
                "file_size": item.file_size,
                "status": item.status,
                "is_current": item.id == report.current_version_id,
                "parser_version": item.parser_version,
                "pipeline_version": item.pipeline_version,
                "model_version": item.model_version,
                "prompt_version": item.prompt_version,
                "lexicon_version": item.lexicon_version,
                "ontology_version": item.ontology_version,
                "parse_metadata": item.parse_metadata or {},
                "parse_warnings": item.parse_warnings or [],
                "created_at": _dt(item.created_at),
                "activated_at": _dt(item.activated_at),
                "relation_count": relation_count,
                "run_count": len(version_runs),
                "latest_run_status": (
                    version_runs[0].status if version_runs else "not_started"
                ),
            }
        )
    version_changes = (
        _report_version_relation_changes(
            db,
            report=report,
            versions=versions,
        )
        if len(versions) > 1
        else {
            "from_version_id": "",
            "to_version_id": report.current_version_id,
            "added": [],
            "removed": [],
            "unchanged_count": version_history[0]["relation_count"]
            if version_history
            else 0,
        }
    )
    mention_evidence_cache = _load_evidence_cache(
        db,
        (mention.evidence_id for mention in mentions),
    )
    return {
        "id": report.id,
        "graph_id": report.graph_id,
        "document_key": report.document_key,
        "title": report.title,
        "report_type": report.report_type,
        "issuer": report.issuer,
        "receiver": report.receiver,
        "classification": report.classification,
        "security_scope": report.security_scope,
        "parse_status": report.parse_status,
        "parse_error": report.parse_error,
        "source_uri": report.source_uri,
        "file_fingerprint": report.file_fingerprint,
        "media_type": report.media_type,
        "page_count": report.page_count,
        "pending_review_count": int(
            pending_entity_count + pending_assertion_count + pending_event_count
        ),
        "graph_sync_status": (
            report_sync.status if report_sync is not None else "not_started"
        ),
        "issued_at": _dt(report.issued_at),
        "received_at": _dt(report.received_at),
        "created_at": _dt(report.created_at),
        "version": (
            {
                "id": version.id,
                "version_number": version.version_number,
                "original_name": version.original_name,
                "file_fingerprint": version.file_fingerprint,
                "file_size": version.file_size,
                "status": version.status,
                "parser_version": version.parser_version,
                "pipeline_version": version.pipeline_version,
                "model_version": version.model_version,
                "prompt_version": version.prompt_version,
                "lexicon_version": version.lexicon_version,
                "ontology_version": version.ontology_version,
                "parse_metadata": version.parse_metadata or {},
                "parse_warnings": version.parse_warnings or [],
                "created_at": _dt(version.created_at),
                "activated_at": _dt(version.activated_at),
            }
            if version
            else None
        ),
        "versions": version_history,
        "version_changes": version_changes,
        "latest_run": _serialize_run(current_run),
        "runs": [_serialize_run(item) for item in runs],
        "section_totals": section_totals,
        "section_page_size": max(1, min(200, page_size)),
        "chunks": [
            {
                "id": item.id,
                "chunk_index": item.chunk_index,
                "page_start": item.page_start,
                "page_end": item.page_end,
                "paragraph_start": item.paragraph_start,
                "paragraph_end": item.paragraph_end,
                "char_start": item.char_start,
                "char_end": item.char_end,
                "text": item.text,
                "metadata": item.chunk_metadata or {},
            }
            for item in chunks
        ],
        "mentions": [
            _serialize_mention(
                db,
                item,
                evidence_cache=mention_evidence_cache,
            )
            for item in mentions
        ],
        "assertions": [
            _serialize_assertion(db, item, cache=assertion_cache) for item in assertions
        ],
        "events": [_serialize_event(db, item, cache=event_cache) for item in events],
        "review_items": [
            {
                "id": item.id,
                "target_type": item.target_type,
                "target_id": item.target_id,
                "decision": item.decision,
                "previous_status": item.previous_status,
                "new_status": item.new_status,
                "reason": item.reason,
                "reviewer": item.reviewer,
                "reviewed_at": _dt(item.reviewed_at),
            }
            for item in reviews
        ],
    }


def report_chunks_page(
    db: Session,
    *,
    space_id: str,
    report_id: str,
    viewer: Viewer,
    page: int,
    page_size: int,
) -> dict[str, Any]:
    report = get_report(db, space_id=space_id, report_id=report_id, viewer=viewer)
    run = current_report_run(
        db,
        space_id=space_id,
        report_id=report.id,
        report_version_id=report.current_version_id,
    )
    filters = [
        ReportChunk.report_id == report.id,
        ReportChunk.report_version_id == report.current_version_id,
    ]
    if run is not None:
        filters.append(ReportChunk.extraction_run_id == run.id)
    total = db.scalar(select(func.count(ReportChunk.id)).where(*filters)) or 0
    chunk_rows = ordered_models(
        db,
        select(ReportChunk).where(*filters),
        model=ReportChunk,
        order_by=(ReportChunk.chunk_index.asc(),),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    entries = [
        {
            "id": item.id,
            "chunk_index": item.chunk_index,
            "page_start": item.page_start,
            "page_end": item.page_end,
            "paragraph_start": item.paragraph_start,
            "paragraph_end": item.paragraph_end,
            "char_start": item.char_start,
            "char_end": item.char_end,
            "text": item.text,
            "metadata": item.chunk_metadata or {},
        }
        for item in chunk_rows
    ]
    return _page_result(entries, page=page, page_size=page_size, total=int(total))


def report_mentions_page(
    db: Session,
    *,
    space_id: str,
    report_id: str,
    viewer: Viewer,
    page: int,
    page_size: int,
) -> dict[str, Any]:
    report = get_report(db, space_id=space_id, report_id=report_id, viewer=viewer)
    run = current_report_run(
        db,
        space_id=space_id,
        report_id=report.id,
        report_version_id=report.current_version_id,
    )
    filters = [
        EntityMention.report_id == report.id,
        EntityMention.report_version_id == report.current_version_id,
    ]
    if run is not None:
        filters.append(EntityMention.extraction_run_id == run.id)
    total = db.scalar(select(func.count(EntityMention.id)).where(*filters)) or 0
    mention_rows = ordered_models(
        db,
        select(EntityMention).where(*filters),
        model=EntityMention,
        order_by=(EntityMention.created_at.asc(),),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    evidence_cache = _load_evidence_cache(
        db,
        (item.evidence_id for item in mention_rows),
    )
    entries = [
        _serialize_mention(db, item, evidence_cache=evidence_cache)
        for item in mention_rows
    ]
    return _page_result(entries, page=page, page_size=page_size, total=int(total))


def report_assertions_page(
    db: Session,
    *,
    space_id: str,
    report_id: str,
    viewer: Viewer,
    page: int,
    page_size: int,
    status: str = "",
) -> dict[str, Any]:
    report = get_report(db, space_id=space_id, report_id=report_id, viewer=viewer)
    filters = [
        Assertion.report_version_id == report.current_version_id,
        Assertion.graph_id == report.graph_id,
        Assertion.deleted_at.is_(None),
    ]
    if status:
        filters.append(Assertion.status == status)
    total = db.scalar(select(func.count(Assertion.id)).where(*filters)) or 0
    rows = ordered_models(
        db,
        select(Assertion).where(*filters),
        model=Assertion,
        order_by=(
            Assertion.occurred_at.desc(),
            Assertion.created_at.desc(),
        ),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    serialization_cache = _assertion_serialization_cache(db, rows)
    entries = [
        _serialize_assertion(db, item, cache=serialization_cache) for item in rows
    ]
    return _page_result(entries, page=page, page_size=page_size, total=int(total))


def report_events_page(
    db: Session,
    *,
    space_id: str,
    report_id: str,
    viewer: Viewer,
    page: int,
    page_size: int,
) -> dict[str, Any]:
    report = get_report(db, space_id=space_id, report_id=report_id, viewer=viewer)
    event_ids = _report_event_ids_for_version(
        report_id=report.id,
        report_version_id=report.current_version_id,
    )
    statement = select(ReportEvent).where(
        ReportEvent.id.in_(event_ids),
        ReportEvent.space_id == space_id,
        ReportEvent.graph_id == report.graph_id,
        ReportEvent.deleted_at.is_(None),
    )
    count_statement = select(func.count(ReportEvent.id)).where(
        ReportEvent.id.in_(event_ids),
        ReportEvent.space_id == space_id,
        ReportEvent.graph_id == report.graph_id,
        ReportEvent.deleted_at.is_(None),
    )
    total = db.scalar(count_statement) or 0
    rows = ordered_models(
        db,
        statement,
        model=ReportEvent,
        order_by=(
            ReportEvent.time_start.desc(),
            ReportEvent.created_at.desc(),
            ReportEvent.id.desc(),
        ),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    event_cache = _event_serialization_cache(db, rows)
    entries = [_serialize_event(db, item, cache=event_cache) for item in rows]
    return _page_result(entries, page=page, page_size=page_size, total=int(total))


def delete_report(
    db: Session,
    *,
    space_id: str,
    report_id: str,
    viewer: Viewer,
) -> dict[str, Any]:
    report = get_report(
        db,
        space_id=space_id,
        report_id=report_id,
        viewer=viewer,
    )
    if not viewer.is_admin and report.owner_subject != viewer.subject:
        raise PermissionError("只能删除自己拥有的报文")

    versions = list(
        db.scalars(
            select(ReportVersion).where(ReportVersion.report_id == report.id)
        ).all()
    )
    version_ids = {item.id for item in versions}
    report_document_version = (
        max(
            (item.version_number for item in versions),
            default=1,
        )
        + 1
    )
    runs = list(
        db.scalars(
            select(ExtractionRun).where(ExtractionRun.report_id == report.id)
        ).all()
    )
    if any(item.status in {"queued", "running", "cancelling"} for item in runs):
        raise ValueError("运行中的报文不能删除，请先取消并等待任务结束")
    run_ids = {item.id for item in runs}
    chunks = list(
        db.scalars(select(ReportChunk).where(ReportChunk.report_id == report.id)).all()
    )
    chunk_ids = {item.id for item in chunks}
    evidence = list(
        db.scalars(select(Evidence).where(Evidence.report_id == report.id)).all()
    )
    evidence_ids = {item.id for item in evidence}
    mentions = list(
        db.scalars(
            select(EntityMention).where(EntityMention.report_id == report.id)
        ).all()
    )
    mention_ids = {item.id for item in mentions}
    relation_mentions = list(
        db.scalars(
            select(RelationMention).where(RelationMention.report_id == report.id)
        ).all()
    )
    relation_mention_ids = {item.id for item in relation_mentions}
    assertions = list(
        db.scalars(
            select(Assertion)
            .join(
                ReportVersion,
                ReportVersion.id == Assertion.report_version_id,
            )
            .where(ReportVersion.report_id == report.id)
        ).all()
    )
    assertion_versions = {item.id: item.version for item in assertions}
    event_ids = {item.event_id for item in assertions if item.event_id}
    events = list(
        db.scalars(select(ReportEvent).where(ReportEvent.id.in_(event_ids))).all()
        if event_ids
        else []
    )
    event_versions = {item.id: item.version for item in events}
    alignments = list(
        db.scalars(
            select(EventAlignment).where(
                or_(
                    EventAlignment.source_event_id.in_(event_ids),
                    EventAlignment.target_event_id.in_(event_ids),
                )
            )
        ).all()
        if event_ids
        else []
    )
    alignment_ids = {item.id for item in alignments}

    owned_target_ids = {
        report.id,
        *version_ids,
        *run_ids,
        *chunk_ids,
        *evidence_ids,
        *mention_ids,
        *relation_mention_ids,
    }
    if owned_target_ids:
        db.execute(
            delete(ReviewDecision).where(ReviewDecision.target_id.in_(owned_target_ids))
        )
        db.execute(
            delete(HardCase).where(
                or_(
                    HardCase.report_id == report.id,
                    HardCase.target_id.in_(owned_target_ids),
                )
            )
        )
    if alignment_ids or evidence_ids:
        db.execute(
            delete(EventAlignmentEvidence).where(
                or_(
                    EventAlignmentEvidence.alignment_id.in_(alignment_ids),
                    EventAlignmentEvidence.evidence_id.in_(evidence_ids),
                )
            )
        )
    if alignment_ids:
        db.execute(delete(EventAlignment).where(EventAlignment.id.in_(alignment_ids)))
    if relation_mention_ids:
        db.execute(
            delete(AssertionRelationMention).where(
                AssertionRelationMention.relation_mention_id.in_(relation_mention_ids)
            )
        )
    if evidence_ids:
        db.execute(
            delete(AssertionEvidence).where(
                AssertionEvidence.evidence_id.in_(evidence_ids)
            )
        )
    if relation_mention_ids or evidence_ids:
        db.execute(
            delete(RelationMentionEvidence).where(
                or_(
                    RelationMentionEvidence.relation_mention_id.in_(
                        relation_mention_ids
                    ),
                    RelationMentionEvidence.evidence_id.in_(evidence_ids),
                )
            )
        )
    if relation_mention_ids:
        db.execute(
            delete(RelationMention).where(RelationMention.id.in_(relation_mention_ids))
        )
    if mention_ids or evidence_ids:
        db.execute(
            delete(EntityMentionEvidence).where(
                or_(
                    EntityMentionEvidence.mention_id.in_(mention_ids),
                    EntityMentionEvidence.evidence_id.in_(evidence_ids),
                )
            )
        )
    if mention_ids:
        db.execute(delete(EntityMention).where(EntityMention.id.in_(mention_ids)))
    if evidence_ids:
        db.execute(delete(Evidence).where(Evidence.id.in_(evidence_ids)))
    db.flush()

    orphan_assertion_ids: set[str] = set()
    retained_assertion_ids: set[str] = set()
    for assertion in assertions:
        remaining_evidence_ids = list(
            db.scalars(
                select(AssertionEvidence.evidence_id).where(
                    AssertionEvidence.assertion_id == assertion.id
                )
            ).all()
        )
        if not remaining_evidence_ids:
            orphan_assertion_ids.add(assertion.id)
            continue
        retained_assertion_ids.add(assertion.id)
        remaining_evidence = db.get(Evidence, remaining_evidence_ids[0])
        remaining_chunk = (
            db.get(ReportChunk, remaining_evidence.chunk_id)
            if remaining_evidence is not None
            else None
        )
        if remaining_chunk is not None:
            assertion.report_version_id = remaining_chunk.report_version_id
            assertion.extraction_run_id = remaining_chunk.extraction_run_id
        remaining_mentions = list(
            db.scalars(
                select(RelationMention)
                .join(
                    AssertionRelationMention,
                    AssertionRelationMention.relation_mention_id == RelationMention.id,
                )
                .where(AssertionRelationMention.assertion_id == assertion.id)
            ).all()
        )
        assertion.evidence_count = len(remaining_evidence_ids)
        assertion.support_count = sum(
            1 for item in remaining_mentions if item.modality != "denied"
        )
        assertion.contradict_count = sum(
            1 for item in remaining_mentions if item.modality == "denied"
        )
    if orphan_assertion_ids:
        db.execute(
            delete(ReviewDecision).where(
                ReviewDecision.target_id.in_(orphan_assertion_ids)
            )
        )
        db.execute(delete(HardCase).where(HardCase.target_id.in_(orphan_assertion_ids)))
        db.execute(
            delete(AssertionRole).where(
                AssertionRole.assertion_id.in_(orphan_assertion_ids)
            )
        )
        db.execute(
            delete(AssertionEvidence).where(
                AssertionEvidence.assertion_id.in_(orphan_assertion_ids)
            )
        )
        db.execute(
            delete(AssertionRelationMention).where(
                AssertionRelationMention.assertion_id.in_(orphan_assertion_ids)
            )
        )
        db.execute(delete(Assertion).where(Assertion.id.in_(orphan_assertion_ids)))
    if chunk_ids:
        db.execute(delete(ReportChunk).where(ReportChunk.id.in_(chunk_ids)))
    if run_ids:
        db.execute(delete(ExtractionRun).where(ExtractionRun.id.in_(run_ids)))
    if version_ids:
        db.execute(delete(ReportVersion).where(ReportVersion.id.in_(version_ids)))
    db.execute(delete(ReportAcl).where(ReportAcl.report_id == report.id))
    db.flush()

    candidate_events = list(
        db.scalars(
            select(ReportEvent).where(
                ReportEvent.space_id == space_id,
                ReportEvent.graph_id == report.graph_id,
                ReportEvent.deleted_at.is_(None),
            )
        ).all()
    )
    event_versions.update({item.id: item.version for item in candidate_events})
    orphan_events: set[str] = set()
    for event in candidate_events:
        event_id = event.id
        still_used_by_assertion = db.scalar(
            select(func.count(Assertion.id)).where(Assertion.event_id == event_id)
        )
        other_revision_sources = db.scalar(
            select(func.count(FactRevision.id)).where(
                FactRevision.space_id == space_id,
                FactRevision.target_type == "event",
                FactRevision.target_id == event_id,
                FactRevision.report_version_id != "",
                FactRevision.report_version_id.notin_(version_ids),
            )
        )
        other_alignment_sources = db.scalar(
            select(func.count(EventAlignmentEvidence.evidence_id))
            .join(
                EventAlignment,
                EventAlignment.id == EventAlignmentEvidence.alignment_id,
            )
            .join(Evidence, Evidence.id == EventAlignmentEvidence.evidence_id)
            .where(
                Evidence.report_id != report.id,
                or_(
                    EventAlignment.source_event_id == event_id,
                    EventAlignment.target_event_id == event_id,
                ),
            )
        )
        if (
            not still_used_by_assertion
            and not other_revision_sources
            and not other_alignment_sources
        ):
            orphan_events.add(event_id)
    if orphan_events:
        remaining_alignment_ids = set(
            db.scalars(
                select(EventAlignment.id).where(
                    or_(
                        EventAlignment.source_event_id.in_(orphan_events),
                        EventAlignment.target_event_id.in_(orphan_events),
                    )
                )
            ).all()
        )
        if remaining_alignment_ids:
            db.execute(
                delete(EventAlignmentEvidence).where(
                    EventAlignmentEvidence.alignment_id.in_(remaining_alignment_ids)
                )
            )
            db.execute(
                delete(EventAlignment).where(
                    EventAlignment.id.in_(remaining_alignment_ids)
                )
            )
        db.execute(
            delete(ReviewDecision).where(ReviewDecision.target_id.in_(orphan_events))
        )
        db.execute(delete(HardCase).where(HardCase.target_id.in_(orphan_events)))
        db.execute(delete(ReportEvent).where(ReportEvent.id.in_(orphan_events)))

    if version_ids:
        db.execute(
            delete(FactRevision).where(
                FactRevision.space_id == space_id,
                FactRevision.report_version_id.in_(version_ids),
            )
        )
    if orphan_events:
        db.execute(
            delete(FactRevision).where(
                FactRevision.space_id == space_id,
                FactRevision.target_type == "event",
                FactRevision.target_id.in_(orphan_events),
            )
        )

    remaining_events = list(
        item for item in candidate_events if item.id not in orphan_events
    )
    participant_entity_ids = {
        entity_id
        for event in remaining_events
        for entity_id in (event.participant_entity_ids or [])
    }
    candidate_entities = list(
        db.scalars(
            select(Entity).where(
                Entity.space_id == space_id,
                Entity.graph_id == report.graph_id,
                Entity.deleted_at.is_(None),
            )
        ).all()
    )
    orphan_entities: set[str] = set()
    for entity in candidate_entities:
        entity_id = entity.id
        still_mentioned = db.scalar(
            select(func.count(EntityMention.id)).where(
                EntityMention.entity_id == entity_id
            )
        )
        still_related = db.scalar(
            select(func.count(Assertion.id)).where(
                or_(
                    Assertion.subject_entity_id == entity_id,
                    Assertion.object_entity_id == entity_id,
                    Assertion.speaker_entity_id == entity_id,
                )
            )
        )
        still_in_role = db.scalar(
            select(func.count(AssertionRole.id)).where(
                AssertionRole.entity_id == entity_id
            )
        )
        still_located = db.scalar(
            select(func.count(ReportEvent.id)).where(
                ReportEvent.location_entity_id == entity_id
            )
        )
        still_redirect_target = db.scalar(
            select(func.count(Entity.id)).where(Entity.redirect_to_id == entity_id)
        )
        if (
            not still_mentioned
            and not still_related
            and not still_in_role
            and not still_located
            and not still_redirect_target
            and entity_id not in participant_entity_ids
        ):
            orphan_entities.add(entity_id)
    aliases = list(
        db.scalars(
            select(EntityAlias).where(EntityAlias.entity_id.in_(orphan_entities))
        ).all()
        if orphan_entities
        else []
    )
    alias_ids = {item.id for item in aliases}
    orphan_entity_rows = list(
        db.scalars(select(Entity).where(Entity.id.in_(orphan_entities))).all()
        if orphan_entities
        else []
    )
    orphan_entity_versions = {item.id: item.version + 1 for item in orphan_entity_rows}
    if orphan_entities:
        db.execute(
            delete(ReviewDecision).where(ReviewDecision.target_id.in_(orphan_entities))
        )
        db.execute(delete(HardCase).where(HardCase.target_id.in_(orphan_entities)))
        db.execute(
            delete(EntityAlias).where(EntityAlias.entity_id.in_(orphan_entities))
        )
        db.execute(
            delete(EntityResolutionCandidate).where(
                or_(
                    EntityResolutionCandidate.source_entity_id.in_(orphan_entities),
                    EntityResolutionCandidate.candidate_entity_id.in_(orphan_entities),
                )
            )
        )
        db.execute(
            delete(EntityResolutionDecision).where(
                or_(
                    EntityResolutionDecision.source_entity_id.in_(orphan_entities),
                    EntityResolutionDecision.selected_entity_id.in_(orphan_entities),
                )
            )
        )
        db.execute(
            delete(EntityMergeHistory).where(
                or_(
                    EntityMergeHistory.source_entity_id.in_(orphan_entities),
                    EntityMergeHistory.target_entity_id.in_(orphan_entities),
                )
            )
        )
        db.execute(
            delete(EntitySplitHistory).where(
                or_(
                    EntitySplitHistory.source_entity_id.in_(orphan_entities),
                    EntitySplitHistory.new_entity_id.in_(orphan_entities),
                )
            )
        )
        db.execute(delete(Entity).where(Entity.id.in_(orphan_entities)))

    time_point_ids: set[str] = set()
    for assertion in assertions:
        value = assertion.occurred_at or assertion.valid_from
        if value is not None:
            time_point_ids.add(
                hashlib.sha256(
                    (
                        f"{space_id}:{assertion.graph_id}:{value.isoformat()}:"
                        f"{assertion.time_granularity}"
                    ).encode("utf-8")
                ).hexdigest()[:16]
            )
    time_point_ids.update(
        db.scalars(
            select(GraphSyncState.aggregate_id).where(
                GraphSyncState.space_id == space_id,
                GraphSyncState.aggregate_type == "time_point",
            )
        ).all()
    )
    time_point_ids.update(
        db.scalars(
            select(GraphOutbox.aggregate_id).where(
                GraphOutbox.space_id == space_id,
                GraphOutbox.aggregate_type == "time_point",
            )
        ).all()
    )
    remaining_time_point_ids: set[str] = set()
    for assertion in db.scalars(
        select(Assertion).where(
            Assertion.space_id == space_id,
            Assertion.deleted_at.is_(None),
        )
    ).all():
        value = assertion.occurred_at or assertion.valid_from
        if value is None:
            continue
        remaining_time_point_ids.add(
            hashlib.sha256(
                (
                    f"{space_id}:{assertion.graph_id}:{value.isoformat()}:"
                    f"{assertion.time_granularity}"
                ).encode("utf-8")
            ).hexdigest()[:16]
        )
    orphan_time_point_ids = set(time_point_ids) - remaining_time_point_ids

    sync_target_ids = {
        *owned_target_ids,
        *orphan_assertion_ids,
        *orphan_events,
        *orphan_entities,
        *alias_ids,
        *orphan_time_point_ids,
    }
    if sync_target_ids:
        db.execute(
            delete(GraphDeadLetter).where(
                GraphDeadLetter.aggregate_id.in_(sync_target_ids)
            )
        )
        db.execute(
            delete(GraphOutbox).where(GraphOutbox.aggregate_id.in_(sync_target_ids))
        )
        db.execute(
            delete(GraphSyncState).where(
                GraphSyncState.aggregate_id.in_(sync_target_ids)
            )
        )

    projection_version = current_projection_version(
        db,
        space_id=space_id,
        graph_id=report.graph_id,
    )
    projection_deletes: dict[tuple[str, str], int] = {
        ("report", report.id): report_document_version,
        **{("report_chunk", chunk_id): 2 for chunk_id in chunk_ids},
        **{("evidence", evidence_id): 2 for evidence_id in evidence_ids},
        **{
            ("assertion", assertion_id): assertion_versions[assertion_id] + 1
            for assertion_id in orphan_assertion_ids
        },
        **{
            ("event", event_id): event_versions.get(event_id, 1) + 1
            for event_id in orphan_events
        },
        **{
            ("entity", entity_id): version
            for entity_id, version in orphan_entity_versions.items()
        },
        **{("alias", alias_id): 2 for alias_id in alias_ids},
        **{("time_point", time_id): 2 for time_id in orphan_time_point_ids},
    }
    for (aggregate_type, aggregate_id), version in projection_deletes.items():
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
                    "graph_id": report.graph_id,
                    "id": aggregate_id,
                    "kind": aggregate_type,
                    "deleted": True,
                },
            )
        )

    source_uris = sorted(
        {
            value
            for value in (
                report.source_uri,
                *(item.source_uri for item in versions),
            )
            if value
        }
    )
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.delete",
        target_type="report",
        target_id=report.id,
        detail={
            "title": report.title,
            "reports": 1,
            "versions": len(version_ids),
            "evidence": len(evidence_ids),
            "assertions": len(orphan_assertion_ids),
            "retained_assertions": len(retained_assertion_ids),
            "events": len(orphan_events),
            "entities": len(orphan_entities),
            "projection_deletes": len(projection_deletes),
        },
    )
    db.delete(report)
    db.commit()
    return {
        "deleted_report_id": report_id,
        "deleted_entity_ids": sorted(orphan_entities),
        "deleted_assertion_ids": sorted(orphan_assertion_ids),
        "retained_assertion_ids": sorted(retained_assertion_ids),
        "deleted_event_ids": sorted(orphan_events),
        "deleted_evidence_ids": sorted(evidence_ids),
        "deleted_chunk_ids": sorted(chunk_ids),
        "projection_deletes": len(projection_deletes),
        "source_uris": source_uris,
    }


def purge_orphan_graph_records(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "",
) -> dict[str, int]:
    """Remove graph records left behind by legacy soft-deleted reports."""
    event_statement = select(ReportEvent).where(
        ReportEvent.space_id == space_id,
        ReportEvent.deleted_at.is_(None),
    )
    if graph_id:
        event_statement = event_statement.where(ReportEvent.graph_id == graph_id)
    events = list(db.scalars(event_statement).all())
    referenced_event_ids = set(
        db.scalars(
            select(Assertion.event_id).where(
                Assertion.space_id == space_id,
                Assertion.event_id.is_not(None),
            )
        ).all()
    )
    orphan_events = [item for item in events if item.id not in referenced_event_ids]
    if orphan_events:
        orphan_event_ids = {item.id for item in orphan_events}
        alignment_ids = set(
            db.scalars(
                select(EventAlignment.id).where(
                    or_(
                        EventAlignment.source_event_id.in_(orphan_event_ids),
                        EventAlignment.target_event_id.in_(orphan_event_ids),
                    )
                )
            ).all()
        )
        if alignment_ids:
            db.execute(
                delete(EventAlignmentEvidence).where(
                    EventAlignmentEvidence.alignment_id.in_(alignment_ids)
                )
            )
            db.execute(
                delete(EventAlignment).where(EventAlignment.id.in_(alignment_ids))
            )
        db.execute(
            delete(ReviewDecision).where(ReviewDecision.target_id.in_(orphan_event_ids))
        )
        db.execute(delete(HardCase).where(HardCase.target_id.in_(orphan_event_ids)))
        db.execute(delete(ReportEvent).where(ReportEvent.id.in_(orphan_event_ids)))
        db.flush()

    remaining_event_statement = select(ReportEvent).where(
        ReportEvent.space_id == space_id,
        ReportEvent.deleted_at.is_(None),
    )
    if graph_id:
        remaining_event_statement = remaining_event_statement.where(
            ReportEvent.graph_id == graph_id
        )
    remaining_events = list(db.scalars(remaining_event_statement).all())
    participant_entity_ids = {
        entity_id
        for event in remaining_events
        for entity_id in (event.participant_entity_ids or [])
    }
    entity_statement = select(Entity).where(
        Entity.space_id == space_id,
        Entity.deleted_at.is_(None),
    )
    if graph_id:
        entity_statement = entity_statement.where(Entity.graph_id == graph_id)
    entities = list(db.scalars(entity_statement).all())
    orphan_entities: list[Entity] = []
    for entity in entities:
        referenced = db.scalar(
            select(func.count(EntityMention.id)).where(
                EntityMention.entity_id == entity.id
            )
        )
        related = db.scalar(
            select(func.count(Assertion.id)).where(
                or_(
                    Assertion.subject_entity_id == entity.id,
                    Assertion.object_entity_id == entity.id,
                    Assertion.speaker_entity_id == entity.id,
                )
            )
        )
        in_role = db.scalar(
            select(func.count(AssertionRole.id)).where(
                AssertionRole.entity_id == entity.id
            )
        )
        located = db.scalar(
            select(func.count(ReportEvent.id)).where(
                ReportEvent.location_entity_id == entity.id
            )
        )
        redirected = db.scalar(
            select(func.count(Entity.id)).where(Entity.redirect_to_id == entity.id)
        )
        if (
            not referenced
            and not related
            and not in_role
            and not located
            and not redirected
            and entity.id not in participant_entity_ids
        ):
            orphan_entities.append(entity)

    alias_ids = set(
        db.scalars(
            select(EntityAlias.id).where(
                EntityAlias.entity_id.in_([item.id for item in orphan_entities])
            )
        ).all()
        if orphan_entities
        else []
    )
    entity_ids = {item.id for item in orphan_entities}
    if entity_ids:
        db.execute(
            delete(ReviewDecision).where(ReviewDecision.target_id.in_(entity_ids))
        )
        db.execute(delete(HardCase).where(HardCase.target_id.in_(entity_ids)))
        db.execute(delete(EntityAlias).where(EntityAlias.entity_id.in_(entity_ids)))
        db.execute(
            delete(EntityResolutionCandidate).where(
                or_(
                    EntityResolutionCandidate.source_entity_id.in_(entity_ids),
                    EntityResolutionCandidate.candidate_entity_id.in_(entity_ids),
                )
            )
        )
        db.execute(
            delete(EntityResolutionDecision).where(
                or_(
                    EntityResolutionDecision.source_entity_id.in_(entity_ids),
                    EntityResolutionDecision.selected_entity_id.in_(entity_ids),
                )
            )
        )
        db.execute(
            delete(EntityMergeHistory).where(
                or_(
                    EntityMergeHistory.source_entity_id.in_(entity_ids),
                    EntityMergeHistory.target_entity_id.in_(entity_ids),
                )
            )
        )
        db.execute(
            delete(EntitySplitHistory).where(
                or_(
                    EntitySplitHistory.source_entity_id.in_(entity_ids),
                    EntitySplitHistory.new_entity_id.in_(entity_ids),
                )
            )
        )
        db.execute(delete(Entity).where(Entity.id.in_(entity_ids)))

    remaining_time_point_ids = set()
    for assertion in db.scalars(
        select(Assertion).where(
            Assertion.space_id == space_id,
            Assertion.deleted_at.is_(None),
        )
    ).all():
        value = assertion.occurred_at or assertion.valid_from
        if value is not None:
            remaining_time_point_ids.add(
                hashlib.sha256(
                    (
                        f"{space_id}:{assertion.graph_id}:{value.isoformat()}:"
                        f"{assertion.time_granularity}"
                    ).encode("utf-8")
                ).hexdigest()[:16]
            )
    existing_time_point_ids = set(
        db.scalars(
            select(GraphSyncState.aggregate_id).where(
                GraphSyncState.space_id == space_id,
                GraphSyncState.aggregate_type == "time_point",
            )
        ).all()
    )
    existing_time_point_ids.update(
        db.scalars(
            select(GraphOutbox.aggregate_id).where(
                GraphOutbox.space_id == space_id,
                GraphOutbox.aggregate_type == "time_point",
            )
        ).all()
    )
    orphan_time_point_ids = existing_time_point_ids - remaining_time_point_ids

    projection_deletes: dict[tuple[str, str], int] = {
        ("event", item.id): item.version + 1 for item in orphan_events
    }
    projection_deletes.update(
        {("entity", item.id): item.version + 1 for item in orphan_entities}
    )
    projection_deletes.update({("alias", alias_id): 2 for alias_id in alias_ids})
    projection_deletes.update(
        {("time_point", time_id): 2 for time_id in orphan_time_point_ids}
    )
    sync_target_ids = {
        *[item.id for item in orphan_events],
        *entity_ids,
        *alias_ids,
        *orphan_time_point_ids,
    }
    if sync_target_ids:
        db.execute(
            delete(GraphDeadLetter).where(
                GraphDeadLetter.aggregate_id.in_(sync_target_ids)
            )
        )
        db.execute(
            delete(GraphOutbox).where(GraphOutbox.aggregate_id.in_(sync_target_ids))
        )
        db.execute(
            delete(GraphSyncState).where(
                GraphSyncState.aggregate_id.in_(sync_target_ids)
            )
        )

    projection_version = current_projection_version(
        db,
        space_id=space_id,
        graph_id=graph_id or "default",
    )
    for (aggregate_type, aggregate_id), version in projection_deletes.items():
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
                    "id": aggregate_id,
                    "kind": aggregate_type,
                    "deleted": True,
                },
            )
        )
    db.commit()
    return {
        "events": len(orphan_events),
        "entities": len(orphan_entities),
        "aliases": len(alias_ids),
        "time_points": len(orphan_time_point_ids),
        "projection_deletes": len(projection_deletes),
    }


def _load_evidence_cache(
    db: Session,
    evidence_ids: Iterable[str],
) -> dict[str, Evidence | None]:
    ids = list(dict.fromkeys(item for item in evidence_ids if item))
    result: dict[str, Evidence | None] = {item: None for item in ids}
    for start in range(0, len(ids), 500):
        batch = ids[start : start + 500]
        for evidence in db.scalars(
            select(Evidence).where(Evidence.id.in_(batch))
        ).all():
            result[evidence.id] = evidence
    return result


def _serialize_mention(
    db: Session,
    mention: EntityMention,
    *,
    evidence_cache: dict[str, Evidence | None] | None = None,
) -> dict[str, Any]:
    entity = db.get(Entity, mention.entity_id) if mention.entity_id else None
    evidence = (
        evidence_cache.get(mention.evidence_id)
        if evidence_cache is not None
        else db.get(Evidence, mention.evidence_id)
    )
    report = db.get(Report, mention.report_id)
    return {
        "id": mention.id,
        "surface_form": mention.surface_form,
        "candidate_types": mention.candidate_types or [],
        "normalized_form": mention.normalized_form,
        "attributes": mention.attributes_json or {},
        "entity_id": mention.entity_id,
        "entity_name": entity.canonical_name if entity else None,
        "alignment_method": mention.alignment_method,
        "alignment_confidence": mention.alignment_confidence,
        "confidence": mention.confidence,
        "status": mention.status,
        "report_id": mention.report_id,
        "report_title": report.title if report else "",
        "report_version_id": mention.report_version_id,
        "extraction_run_id": mention.extraction_run_id,
        "evidence": _serialize_evidence(evidence),
    }


def _serialize_evidence(evidence: Evidence | None) -> dict[str, Any] | None:
    if evidence is None:
        return None
    return {
        "id": evidence.id,
        "report_id": evidence.report_id,
        "chunk_id": evidence.chunk_id,
        "page_number": evidence.page_number,
        "paragraph_number": evidence.paragraph_number,
        "char_start": evidence.char_start,
        "char_end": evidence.char_end,
        "quote": evidence.quote[:TEXT_PREVIEW_MAX_CHARS],
        "extraction_model": evidence.extraction_model,
        "extraction_version": evidence.extraction_version,
        "prompt_version": evidence.prompt_version,
        "lexicon_version": evidence.lexicon_version,
        "ontology_version": evidence.ontology_version,
    }


def _latest_revision(
    db: Session,
    *,
    space_id: str,
    target_type: str,
    target_id: str,
) -> FactRevision | None:
    rows = ordered_models(
        db,
        select(FactRevision).where(
            FactRevision.space_id == space_id,
            FactRevision.target_type == target_type,
            FactRevision.target_id == target_id,
        ),
        model=FactRevision,
        order_by=(FactRevision.revision_no.desc(),),
        limit=1,
    )
    return rows[0] if rows else None


def _latest_revisions_by_target(
    db: Session,
    *,
    space_id: str,
    target_type: str,
    target_ids: Iterable[str],
) -> dict[str, FactRevision]:
    ids = list(dict.fromkeys(target_ids))
    if not ids:
        return {}
    revisions: dict[str, FactRevision] = {}
    for revision in ordered_models(
        db,
        select(FactRevision).where(
            FactRevision.space_id == space_id,
            FactRevision.target_type == target_type,
            FactRevision.target_id.in_(ids),
        ),
        model=FactRevision,
        order_by=(FactRevision.revision_no.desc(),),
    ):
        revisions.setdefault(revision.target_id, revision)
    return revisions


def _assertion_evidence_ids(
    db: Session,
    assertion_ids: Iterable[str],
) -> dict[str, list[str]]:
    ids = list(dict.fromkeys(assertion_ids))
    if not ids:
        return {}
    result: dict[str, list[str]] = {}
    for assertion_id, evidence_id in db.execute(
        select(
            AssertionEvidence.assertion_id,
            AssertionEvidence.evidence_id,
        )
        .where(AssertionEvidence.assertion_id.in_(ids))
        .order_by(AssertionEvidence.evidence_id.asc())
    ).all():
        result.setdefault(assertion_id, []).append(evidence_id)
    return result


def _assertion_roles_by_id(
    db: Session,
    assertion_ids: Iterable[str],
) -> dict[str, list[dict[str, Any]]]:
    ids = list(dict.fromkeys(assertion_ids))
    if not ids:
        return {}
    entity_ids: set[str] = set()
    rows = list(
        db.scalars(
            select(AssertionRole)
            .where(AssertionRole.assertion_id.in_(ids))
            .order_by(
                AssertionRole.assertion_id.asc(),
                AssertionRole.role_name.asc(),
            )
        ).all()
    )
    entity_ids.update(item.entity_id for item in rows if item.entity_id)
    entities = (
        {
            item.id: item
            for item in db.scalars(
                select(Entity).where(Entity.id.in_(entity_ids))
            ).all()
        }
        if entity_ids
        else {}
    )
    result: dict[str, list[dict[str, Any]]] = {}
    for item in rows:
        entity = entities.get(item.entity_id or "")
        result.setdefault(item.assertion_id, []).append(
            {
                "role_name": item.role_name,
                "entity_id": item.entity_id,
                "entity_name": entity.canonical_name if entity else "",
                "value": item.value or {},
            }
        )
    return result


def _event_evidence_ids(
    db: Session,
    event_ids: Iterable[str],
) -> dict[str, list[str]]:
    ids = list(dict.fromkeys(event_ids))
    if not ids:
        return {}
    result: dict[str, list[str]] = {}
    for event_id, evidence_id in db.execute(
        select(Assertion.event_id, AssertionEvidence.evidence_id)
        .join(
            AssertionEvidence,
            AssertionEvidence.assertion_id == Assertion.id,
        )
        .where(Assertion.event_id.in_(ids))
        .order_by(AssertionEvidence.evidence_id.asc())
    ).all():
        if event_id:
            result.setdefault(str(event_id), []).append(evidence_id)
    for revision in ordered_models(
        db,
        select(FactRevision).where(
            FactRevision.target_type == "event",
            FactRevision.target_id.in_(ids),
        ),
        model=FactRevision,
        order_by=(FactRevision.revision_no.asc(),),
    ):
        result.setdefault(revision.target_id, []).extend(revision.evidence_ids or [])
    for event_id, values in result.items():
        result[event_id] = list(dict.fromkeys(values))
    return result


def _predicates_by_id(
    db: Session,
    predicate_ids: Iterable[str],
) -> dict[str, Predicate]:
    ids = list(dict.fromkeys(predicate_ids))
    if not ids:
        return {}
    return {
        item.id: item
        for item in db.scalars(select(Predicate).where(Predicate.id.in_(ids))).all()
    }


def _event_entity_context_clause(entity_ids: Iterable[str]):
    ids = list(dict.fromkeys(item for item in entity_ids if item))
    if not ids:
        return ReportEvent.id.is_(None)
    return or_(
        ReportEvent.location_entity_id.in_(ids),
        *[
            cast(ReportEvent.participant_entity_ids, String).like(f'%"{entity_id}"%')
            for entity_id in ids
        ],
    )


def _visible_event_source_clause(
    *,
    space_id: str,
    visible_report_ids: set[str],
):
    visible_version_ids = select(ReportVersion.id).where(
        ReportVersion.report_id.in_(visible_report_ids)
    )
    visible_alignment_ids = (
        select(EventAlignmentEvidence.alignment_id)
        .join(Evidence, Evidence.id == EventAlignmentEvidence.evidence_id)
        .where(
            Evidence.space_id == space_id,
            Evidence.report_id.in_(visible_report_ids),
        )
    )
    return or_(
        ReportEvent.id.in_(
            select(Assertion.event_id).where(
                Assertion.space_id == space_id,
                Assertion.event_id.is_not(None),
                Assertion.report_version_id.in_(visible_version_ids),
            )
        ),
        ReportEvent.id.in_(
            select(FactRevision.target_id).where(
                FactRevision.space_id == space_id,
                FactRevision.target_type == "event",
                FactRevision.report_version_id.in_(visible_version_ids),
            )
        ),
        ReportEvent.id.in_(
            select(EventAlignment.source_event_id).where(
                EventAlignment.space_id == space_id,
                EventAlignment.id.in_(visible_alignment_ids),
            )
        ),
        ReportEvent.id.in_(
            select(EventAlignment.target_event_id).where(
                EventAlignment.space_id == space_id,
                EventAlignment.id.in_(visible_alignment_ids),
            )
        ),
    )


def _report_event_ids_for_version(
    *,
    report_id: str,
    report_version_id: str,
):
    alignment_ids = (
        select(EventAlignmentEvidence.alignment_id)
        .join(Evidence, Evidence.id == EventAlignmentEvidence.evidence_id)
        .where(Evidence.report_id == report_id)
    )
    return select(ReportEvent.id).where(
        ReportEvent.deleted_at.is_(None),
        ReportEvent.status.notin_(("rejected", "withdrawn", "superseded", "merged")),
        or_(
            ReportEvent.id.in_(
                select(Assertion.event_id).where(
                    Assertion.report_version_id == report_version_id,
                    Assertion.event_id.is_not(None),
                    Assertion.deleted_at.is_(None),
                )
            ),
            ReportEvent.id.in_(
                select(FactRevision.target_id).where(
                    FactRevision.target_type == "event",
                    FactRevision.report_version_id == report_version_id,
                )
            ),
            ReportEvent.id.in_(
                select(EventAlignment.source_event_id).where(
                    EventAlignment.id.in_(alignment_ids)
                )
            ),
            ReportEvent.id.in_(
                select(EventAlignment.target_event_id).where(
                    EventAlignment.id.in_(alignment_ids)
                )
            ),
        ),
    )


def _assertion_serialization_cache(
    db: Session,
    assertions: Iterable[Assertion],
) -> dict[str, dict[str, Any]]:
    items = list(assertions)
    assertion_ids = [item.id for item in items]
    revisions = _latest_revisions_by_target(
        db,
        space_id=items[0].space_id if items else "",
        target_type="assertion",
        target_ids=assertion_ids,
    )
    evidence_ids = _assertion_evidence_ids(db, assertion_ids)
    roles = _assertion_roles_by_id(db, assertion_ids)
    entity_ids = {
        value
        for item in items
        for value in (
            item.subject_entity_id,
            item.object_entity_id,
            item.speaker_entity_id,
            *[
                role.get("entity_id")
                for role in roles.get(item.id, [])
                if role.get("entity_id")
            ],
        )
        if value
    }
    predicate_ids = {item.predicate_id for item in items if item.predicate_id}
    event_ids = {item.event_id for item in items if item.event_id}
    flat_evidence_ids = {
        evidence_id for values in evidence_ids.values() for evidence_id in values
    }
    return {
        "revisions": revisions,
        "evidence_ids": evidence_ids,
        "roles": roles,
        "entities": {
            item.id: item
            for item in db.scalars(
                select(Entity).where(Entity.id.in_(entity_ids))
            ).all()
        }
        if entity_ids
        else {},
        "predicates": {
            item.id: item
            for item in db.scalars(
                select(Predicate).where(Predicate.id.in_(predicate_ids))
            ).all()
        }
        if predicate_ids
        else {},
        "events": {
            item.id: item
            for item in db.scalars(
                select(ReportEvent).where(ReportEvent.id.in_(event_ids))
            ).all()
        }
        if event_ids
        else {},
        "evidence": {
            item.id: item
            for item in db.scalars(
                select(Evidence).where(Evidence.id.in_(flat_evidence_ids))
            ).all()
        }
        if flat_evidence_ids
        else {},
    }


def _event_serialization_cache(
    db: Session,
    events: Iterable[ReportEvent],
) -> dict[str, dict[str, Any]]:
    items = list(events)
    event_ids = [item.id for item in items]
    revisions = _latest_revisions_by_target(
        db,
        space_id=items[0].space_id if items else "",
        target_type="event",
        target_ids=event_ids,
    )
    evidence_ids = _event_evidence_ids(db, event_ids)
    entity_ids = {
        value
        for item in items
        for value in [
            item.location_entity_id,
            *(item.participant_entity_ids or []),
        ]
        if value
    }
    return {
        "revisions": revisions,
        "evidence_ids": evidence_ids,
        "entities": {
            item.id: item
            for item in db.scalars(
                select(Entity).where(Entity.id.in_(entity_ids))
            ).all()
        }
        if entity_ids
        else {},
    }


def _snapshot_changed_fields(
    before: dict[str, Any],
    after: dict[str, Any],
) -> list[str]:
    ignored = {"revision_no", "version", "asserted_at", "superseded_at"}
    return sorted(
        key
        for key in set(before) | set(after)
        if key not in ignored and before.get(key) != after.get(key)
    )


def _revision_change_type(decision: str) -> str:
    return {
        "approve": "approve",
        "publish": "publish",
        "reject": "reject",
        "withdraw": "withdraw",
        "merge": "merge",
        "split": "split",
        "correct_type": "correct_type",
        "correct_direction": "correct_direction",
        "correct_time": "correct_time",
        "correct_modality": "correct_modality",
    }.get(decision, decision)


def _serialize_assertion(
    db: Session,
    assertion: Assertion,
    *,
    snapshot: dict[str, Any] | None = None,
    revision: FactRevision | None = None,
    cache: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    cache = cache or {}
    entities = cache.get("entities", {})
    predicates = cache.get("predicates", {})
    events = cache.get("events", {})
    cached_evidence = cache.get("evidence", {})
    subject = entities.get(assertion.subject_entity_id) or db.get(
        Entity, assertion.subject_entity_id
    )
    obj = (
        entities.get(assertion.object_entity_id)
        or db.get(Entity, assertion.object_entity_id)
        if assertion.object_entity_id
        else None
    )
    predicate = predicates.get(assertion.predicate_id) or db.get(
        Predicate, assertion.predicate_id
    )
    event = (
        events.get(assertion.event_id) or db.get(ReportEvent, assertion.event_id)
        if assertion.event_id
        else None
    )
    evidence_ids = cache.get("evidence_ids", {}).get(assertion.id)
    if evidence_ids is None:
        evidence_ids = list(
            db.scalars(
                select(AssertionEvidence.evidence_id)
                .where(AssertionEvidence.assertion_id == assertion.id)
                .limit(20)
            ).all()
        )
    evidence = [
        _serialize_evidence(
            cached_evidence.get(evidence_id) or db.get(Evidence, evidence_id)
        )
        for evidence_id in evidence_ids
    ]
    if revision is None:
        revision = cache.get("revisions", {}).get(assertion.id)
        if revision is None:
            revision = _latest_revision(
                db,
                space_id=assertion.space_id,
                target_type="assertion",
                target_id=assertion.id,
            )
    roles = cache.get("roles", {}).get(assertion.id)
    if roles is None:
        roles = _assertion_roles_by_id(db, [assertion.id]).get(
            assertion.id,
            [],
        )
    result = {
        "id": assertion.id,
        "graph_id": assertion.graph_id,
        "subject_entity_id": assertion.subject_entity_id,
        "subject_name": subject.canonical_name if subject else "",
        "predicate_id": assertion.predicate_id,
        "predicate": predicate.canonical_name if predicate else "",
        "object_entity_id": assertion.object_entity_id,
        "object_name": obj.canonical_name if obj else "",
        "event_id": assertion.event_id,
        "event_title": event.title if event else "",
        "valid_from": _dt(assertion.valid_from),
        "valid_to": _dt(assertion.valid_to),
        "validity_state": assertion.validity_state,
        "time_precision": assertion.time_precision,
        "occurred_at": _dt(assertion.occurred_at),
        "observed_at": _dt(assertion.observed_at),
        "reported_at": _dt(assertion.reported_at),
        "processed_at": _dt(assertion.processed_at),
        "lower_bound": _dt(assertion.lower_bound),
        "upper_bound": _dt(assertion.upper_bound),
        "time_granularity": assertion.time_granularity,
        "time_raw_text": assertion.time_raw_text,
        "timezone": assertion.timezone,
        "modality": assertion.modality,
        "source_stance": assertion.source_stance,
        "speaker_entity_id": assertion.speaker_entity_id,
        "reported_source": assertion.reported_source,
        "certainty": assertion.certainty,
        "confidence": assertion.confidence,
        "credibility": assertion.credibility,
        "status": assertion.status,
        "evidence_count": assertion.evidence_count,
        "support_count": assertion.support_count,
        "contradict_count": assertion.contradict_count,
        "version": assertion.version,
        "revision_no": assertion.revision_no,
        "asserted_at": _dt(assertion.asserted_at),
        "superseded_at": _dt(assertion.superseded_at),
        "is_current": (
            assertion.superseded_at is None
            and assertion.deleted_at is None
            and assertion.status == "published"
        ),
        "revision_id": revision.id if revision else "",
        "change_type": revision.change_type if revision else "",
        "changed_fields": revision.changed_fields if revision else [],
        "replacement_target_id": (revision.replacement_target_id if revision else ""),
        "evidence_ids": evidence_ids,
        "assertion_key": assertion.assertion_key,
        "fact_key": assertion.fact_key,
        "relation_role_digest": assertion.relation_role_digest,
        "graph_sync_status": assertion.graph_sync_status,
        "roles": roles,
        "evidence": evidence,
    }
    if snapshot:
        subject_id = str(snapshot.get("subject_entity_id") or "")
        object_id = str(snapshot.get("object_entity_id") or "")
        predicate_id = str(snapshot.get("predicate_id") or "")
        subject = (
            entities.get(subject_id) or db.get(Entity, subject_id)
            if subject_id
            else None
        )
        obj = (
            entities.get(object_id) or db.get(Entity, object_id) if object_id else None
        )
        predicate = (
            predicates.get(predicate_id) or db.get(Predicate, predicate_id)
            if predicate_id
            else None
        )
        result.update(
            {
                "subject_entity_id": subject_id,
                "subject_name": subject.canonical_name if subject else "",
                "predicate_id": predicate_id,
                "predicate": predicate.canonical_name if predicate else "",
                "object_entity_id": object_id or None,
                "object_name": obj.canonical_name if obj else "",
                "event_id": snapshot.get("event_id"),
                "valid_from": snapshot.get("valid_from"),
                "valid_to": snapshot.get("valid_to"),
                "occurred_at": snapshot.get("occurred_at"),
                "observed_at": snapshot.get("observed_at"),
                "reported_at": snapshot.get("reported_at"),
                "processed_at": snapshot.get("processed_at"),
                "lower_bound": snapshot.get("lower_bound"),
                "upper_bound": snapshot.get("upper_bound"),
                "validity_state": snapshot.get("validity_state") or "unknown",
                "time_precision": snapshot.get("time_precision") or "unknown",
                "time_granularity": snapshot.get("time_granularity") or "unknown",
                "timezone": snapshot.get("timezone") or "Asia/Shanghai",
                "time_raw_text": snapshot.get("time_raw_text") or "",
                "modality": snapshot.get("modality") or "actual",
                "source_stance": snapshot.get("source_stance") or "unconfirmed",
                "speaker_entity_id": snapshot.get("speaker_entity_id"),
                "reported_source": snapshot.get("reported_source") or "",
                "certainty": snapshot.get("certainty") or 0.0,
                "confidence": snapshot.get("confidence") or 0.0,
                "credibility": snapshot.get("credibility") or 0.0,
                "evidence_count": snapshot.get("evidence_count") or 0,
                "support_count": snapshot.get("support_count") or 0,
                "contradict_count": snapshot.get("contradict_count") or 0,
                "status": snapshot.get("status") or "unknown",
                "version": snapshot.get("version") or 0,
                "revision_no": snapshot.get("revision_no") or 1,
                "is_current": snapshot.get("status") == "published",
                "assertion_key": snapshot.get("assertion_key") or "",
                "fact_key": snapshot.get("fact_key") or "",
                "relation_role_digest": (snapshot.get("relation_role_digest") or ""),
                "roles": snapshot.get("roles") or [],
                "evidence_ids": snapshot.get("evidence_ids") or [],
            }
        )
    policy_confidence = float(result.get("confidence") or 0.0)
    policy_status = str(result.get("status") or "candidate")
    source_types = set(
        (predicate.source_type_constraint if predicate is not None else []) or []
    )
    target_types = set(
        (predicate.target_type_constraint if predicate is not None else []) or []
    )
    result["review_policy"] = assertion_policy(
        confidence=policy_confidence,
        predicate_registered=(
            predicate is not None and predicate.review_status == "approved"
        ),
        source_type_ok=(
            not source_types
            or (subject is not None and subject.entity_type in source_types)
        ),
        target_type_ok=(
            not target_types or obj is None or obj.entity_type in target_types
        ),
        entities_approved=(
            subject is not None
            and subject.review_status == "approved"
            and (obj is None or obj.review_status == "approved")
        ),
        status=policy_status,
    )
    return result


def _serialize_event(
    db: Session,
    event: ReportEvent,
    *,
    snapshot: dict[str, Any] | None = None,
    revision: FactRevision | None = None,
    cache: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    cache = cache or {}
    entities = cache.get("entities", {})
    location = (
        entities.get(event.location_entity_id)
        or db.get(Entity, event.location_entity_id)
        if event.location_entity_id
        else None
    )
    participants = [
        entities.get(entity_id) or db.get(Entity, entity_id)
        for entity_id in event.participant_entity_ids or []
    ]
    if revision is None:
        revision = cache.get("revisions", {}).get(event.id)
        if revision is None:
            revision = _latest_revision(
                db,
                space_id=event.space_id,
                target_type="event",
                target_id=event.id,
            )
    evidence_ids = cache.get("evidence_ids", {}).get(event.id)
    if evidence_ids is None:
        evidence_ids = _event_evidence_ids(db, [event.id]).get(event.id, [])
    result = {
        "id": event.id,
        "graph_id": event.graph_id,
        "event_type": event.event_type,
        "title": event.title,
        "time_start": _dt(event.time_start),
        "time_end": _dt(event.time_end),
        "validity_state": event.validity_state,
        "time_precision": event.time_precision,
        "time_granularity": event.time_granularity,
        "location_entity_id": event.location_entity_id,
        "location_name": location.canonical_name if location else "",
        "participants": [
            {
                "id": item.id,
                "name": item.canonical_name,
                "entity_type": item.entity_type,
            }
            for item in participants
            if item is not None
        ],
        "attributes": event.attributes_json or {},
        "status": event.status,
        "confidence": event.confidence,
        "review_status": event.review_status,
        "version": event.version,
        "revision_no": event.revision_no,
        "asserted_at": _dt(event.asserted_at),
        "superseded_at": _dt(event.superseded_at),
        "is_current": (
            event.superseded_at is None
            and event.deleted_at is None
            and event.status not in {"rejected", "withdrawn", "superseded", "merged"}
            and event.review_status == "approved"
        ),
        "revision_id": revision.id if revision else "",
        "change_type": revision.change_type if revision else "",
        "changed_fields": revision.changed_fields if revision else [],
        "replacement_target_id": (revision.replacement_target_id if revision else ""),
        "evidence_ids": evidence_ids,
    }
    if snapshot:
        location_id = str(snapshot.get("location_entity_id") or "")
        location = (
            entities.get(location_id) or db.get(Entity, location_id)
            if location_id
            else None
        )
        participant_ids = list(snapshot.get("participant_entity_ids") or [])
        participants = [
            entities.get(entity_id) or db.get(Entity, entity_id)
            for entity_id in participant_ids
        ]
        result.update(
            {
                "event_type": snapshot.get("event_type") or "unknown",
                "title": snapshot.get("title") or "",
                "time_start": snapshot.get("time_start"),
                "time_end": snapshot.get("time_end"),
                "validity_state": snapshot.get("validity_state") or "unknown",
                "time_precision": snapshot.get("time_precision") or "unknown",
                "time_granularity": (snapshot.get("time_granularity") or "unknown"),
                "location_entity_id": location_id or None,
                "location_name": location.canonical_name if location else "",
                "participants": [
                    {
                        "id": item.id,
                        "name": item.canonical_name,
                        "entity_type": item.entity_type,
                    }
                    for item in participants
                    if item is not None
                ],
                "attributes": snapshot.get("attributes") or {},
                "status": snapshot.get("status") or "unknown",
                "confidence": snapshot.get("confidence") or 0.0,
                "review_status": snapshot.get("review_status") or "pending",
                "version": snapshot.get("version") or 0,
                "revision_no": snapshot.get("revision_no") or 1,
                "is_current": (
                    snapshot.get("status")
                    not in {
                        "rejected",
                        "withdrawn",
                        "superseded",
                        "merged",
                    }
                    and snapshot.get("review_status") == "approved"
                ),
            }
        )
    return result


def list_entities(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    page: int,
    page_size: int,
    q: str = "",
    entity_type: str = "",
    status: str = "",
    report_id: str = "",
    graph_id: str = "",
    include_attributes: bool = False,
    exclude_aligned: bool = False,
) -> dict[str, Any]:
    visible = _report_ids_from_clause(
        db,
        space_id=space_id,
        viewer=viewer,
    )
    if graph_id:
        visible = _graph_report_ids(
            db,
            space_id=space_id,
            viewer=viewer,
            graph_id=graph_id,
        )
    statement = select(Entity).where(
        Entity.space_id == space_id,
        Entity.deleted_at.is_(None),
        Entity.entity_type.notin_(NON_GRAPH_ENTITY_TYPES),
        Entity.canonical_name.notin_(GENERIC_GRAPH_ENTITY_LABELS),
    )
    if graph_id:
        statement = statement.where(Entity.graph_id == graph_id)
    if q.strip():
        pattern = f"%{q.strip()}%"
        statement = statement.where(
            or_(
                Entity.canonical_name.ilike(pattern),
                Entity.canonical_key.ilike(pattern),
            )
        )
    if entity_type:
        statement = statement.where(Entity.entity_type == entity_type)
    if status:
        if status == "all":
            statement = statement.where(
                Entity.status.notin_(("merged", "rejected"))
            )
        elif status == "review":
            statement = statement.where(
                Entity.status.in_(("review", "candidate")),
                Entity.review_status == "pending",
            )
            if exclude_aligned:
                statement = statement.where(
                    Entity.id.notin_(
                        select(EntityResolutionCandidate.source_entity_id).where(
                            EntityResolutionCandidate.space_id == space_id,
                            EntityResolutionCandidate.graph_id == graph_id,
                            EntityResolutionCandidate.candidate_entity_id != Entity.id,
                            EntityResolutionCandidate.total_score >= MEDIUM_THRESHOLD,
                        )
                    )
                )
        else:
            statement = statement.where(Entity.status == status)
    else:
        statement = statement.where(Entity.review_status == "approved")
    if report_id:
        get_report(
            db,
            space_id=space_id,
            report_id=report_id,
            viewer=viewer,
        )
        visible = {report_id}
        statement = statement.where(
            Entity.id.in_(
                select(EntityMention.entity_id).where(
                    EntityMention.report_id == report_id,
                    EntityMention.entity_id.is_not(None),
                )
            )
        )
    else:
        if visible is not None:
            # Report visibility is enforced through mentions for extracted
            # entities. Manually maintained entities have no mention by
            # design, so keep them visible in their graph collection.
            statement = statement.where(
                or_(
                    Entity.id.in_(
                        select(EntityMention.entity_id).where(
                            EntityMention.report_id.in_(visible)
                        )
                    ),
                    Entity.is_manual.is_(True),
                )
            )
    total = count_models(db, statement, model=Entity)
    entities = ordered_models(
        db,
        statement,
        model=Entity,
        order_by=(
            Entity.updated_at.desc(),
            Entity.canonical_name.asc(),
        ),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    entity_ids = {entity.id for entity in entities}
    relation_count_by_entity: dict[str, int] = {
        entity_id: 0 for entity_id in entity_ids
    }
    if entity_ids:
        relation_filters = [
            Assertion.space_id == space_id,
            Assertion.graph_id.in_({entity.graph_id for entity in entities}),
            Assertion.deleted_at.is_(None),
            Assertion.superseded_at.is_(None),
            Assertion.status != "superseded",
            or_(
                Assertion.subject_entity_id.in_(entity_ids),
                Assertion.object_entity_id.in_(entity_ids),
            ),
        ]
        if visible is not None:
            relation_filters.append(
                Assertion.report_version_id.in_(
                    select(ReportVersion.id).where(ReportVersion.report_id.in_(visible))
                )
            )
        for assertion in db.scalars(select(Assertion).where(*relation_filters)).all():
            for entity_id in {
                assertion.subject_entity_id,
                assertion.object_entity_id,
            } & entity_ids:
                relation_count_by_entity[entity_id] += 1

    entries = []
    for entity in entities:
        aliases = list(
            db.scalars(
                select(EntityAlias.alias)
                .where(
                    EntityAlias.entity_id == entity.id,
                    EntityAlias.graph_id == entity.graph_id,
                )
                .order_by(EntityAlias.created_at.asc())
                .limit(50)
            ).all()
        )
        mention_count_filters = [
            EntityMention.entity_id == entity.id,
        ]
        if visible is not None:
            mention_count_filters.append(EntityMention.report_id.in_(visible))
        source_report_count = (
            db.scalar(
                select(func.count(func.distinct(EntityMention.report_id))).where(
                    *mention_count_filters
                )
            )
            or 0
        )
        relation_count = relation_count_by_entity.get(entity.id, 0)
        entry = {
            "id": entity.id,
            "graph_id": entity.graph_id,
            "entity_type": entity.entity_type,
            "canonical_name": entity.canonical_name,
            "canonical_key": entity.canonical_key,
            "aliases": aliases,
            "status": entity.status,
            "review_status": entity.review_status,
            "confidence": entity.confidence,
            "source_report_count": source_report_count,
            "relation_count": relation_count,
            "graph_sync_status": entity.graph_sync_status,
            "version": entity.version,
            "updated_at": _dt(entity.updated_at),
        }
        if include_attributes:
            entry["attributes"] = entity.attributes_json or {}
        entries.append(entry)
    return _page_result(
        entries,
        page=page,
        page_size=page_size,
        total=int(total),
    )


def entity_detail(
    db: Session,
    *,
    space_id: str,
    entity_id: str,
    viewer: Viewer,
    graph_id: str = "",
) -> dict[str, Any]:
    entity = db.get(Entity, entity_id)
    if (
        entity is None
        or entity.space_id != space_id
        or entity.deleted_at is not None
        or (graph_id and entity.graph_id != graph_id)
    ):
        raise LookupError("实体不存在")
    visible = _report_ids_from_clause(db, space_id=space_id, viewer=viewer)
    if graph_id:
        visible = _graph_report_ids(
            db,
            space_id=space_id,
            viewer=viewer,
            graph_id=graph_id,
        )
    mention_filters = [
        EntityMention.space_id == space_id,
        EntityMention.entity_id == entity.id,
        EntityMention.report_version_id
        == (
            select(Report.current_version_id)
            .where(Report.id == EntityMention.report_id)
            .correlate(EntityMention)
            .scalar_subquery()
        ),
        EntityMention.extraction_run_id
        == (
            select(ExtractionRun.id)
            .where(
                ExtractionRun.space_id == space_id,
                ExtractionRun.report_version_id == EntityMention.report_version_id,
                ExtractionRun.status.in_(("success", "success_with_warnings")),
            )
            .order_by(
                ExtractionRun.created_at.desc(),
                ExtractionRun.id.desc(),
            )
            .limit(1)
            .correlate(EntityMention)
            .scalar_subquery()
        ),
    ]
    if visible is not None:
        mention_filters.append(EntityMention.report_id.in_(visible))
    mentions = ordered_models(
        db,
        select(EntityMention).where(*mention_filters),
        model=EntityMention,
        order_by=(EntityMention.created_at.desc(),),
        limit=200,
    )
    manual_entity = bool(
        entity.is_manual or (entity.attributes_json or {}).get("_manual")
    )
    if (
        visible is not None
        and not mentions
        and entity.status != "merged"
        and not manual_entity
    ):
        raise LookupError("实体不存在")
    provenance_filters = [
        EntityMention.space_id == space_id,
        EntityMention.entity_id == entity.id,
    ]
    if visible is not None:
        provenance_filters.append(EntityMention.report_id.in_(visible))
    provenance_mentions = ordered_models(
        db,
        select(EntityMention).where(*provenance_filters),
        model=EntityMention,
        order_by=(EntityMention.created_at.desc(),),
        limit=300,
    )
    attribute_evidence: dict[str, list[dict[str, Any]]] = {}
    stored_evidence = (entity.attributes_json or {}).get("_attribute_evidence")
    stored_evidence_ids: list[str] = []
    if isinstance(stored_evidence, dict):
        for entries in stored_evidence.values():
            if not isinstance(entries, list):
                continue
            for entry in entries[-ENTITY_ATTRIBUTE_EVIDENCE_LIMIT:]:
                if isinstance(entry, dict) and entry.get("evidence_id"):
                    stored_evidence_ids.append(str(entry["evidence_id"]))
    evidence_cache = _load_evidence_cache(
        db,
        (
            *(item.evidence_id for item in mentions),
            *(item.evidence_id for item in provenance_mentions),
            *stored_evidence_ids,
        ),
    )
    if isinstance(stored_evidence, dict):
        for attribute_name, entries in stored_evidence.items():
            if not isinstance(entries, list):
                continue
            values = attribute_evidence.setdefault(str(attribute_name), [])
            for entry in entries[-ENTITY_ATTRIBUTE_EVIDENCE_LIMIT:]:
                evidence_id = (
                    entry.get("evidence_id") if isinstance(entry, dict) else ""
                )
                evidence = evidence_cache.get(str(evidence_id))
                serialized = _serialize_evidence(evidence)
                if serialized and not any(
                    item.get("id") == serialized["id"] for item in values
                ):
                    values.append(serialized)
    reserved_attributes = {
        "_attribute_evidence",
        "canonical_surface",
        "extracted_attributes",
        "lexicon",
        "lexicon_alternatives",
        "normalized",
    }
    for mention in provenance_mentions:
        evidence = evidence_cache.get(mention.evidence_id)
        serialized = _serialize_evidence(evidence)
        if serialized is None:
            continue
        for attribute_name in mention.attributes_json or {}:
            if attribute_name in reserved_attributes:
                continue
            values = attribute_evidence.setdefault(str(attribute_name), [])
            if len(values) >= ENTITY_ATTRIBUTE_EVIDENCE_LIMIT:
                continue
            if not any(item.get("id") == serialized["id"] for item in values):
                values.append(serialized)
    assertion_filters = [
        Assertion.space_id == space_id,
        Assertion.graph_id == entity.graph_id,
        or_(
            Assertion.subject_entity_id == entity.id,
            Assertion.object_entity_id == entity.id,
        ),
    ]
    if visible is not None:
        assertion_filters.append(
            Assertion.report_version_id.in_(
                select(ReportVersion.id).where(ReportVersion.report_id.in_(visible))
            )
        )
    assertions = ordered_models(
        db,
        select(Assertion).where(*assertion_filters),
        model=Assertion,
        order_by=(Assertion.occurred_at.desc(),),
        limit=200,
    )
    assertion_cache = _assertion_serialization_cache(db, assertions)
    aliases = list(
        db.scalars(
            select(EntityAlias)
            .where(
                EntityAlias.entity_id == entity.id,
                EntityAlias.graph_id == entity.graph_id,
            )
            .order_by(EntityAlias.created_at.asc())
        ).all()
    )
    decisions = ordered_models(
        db,
        select(EntityResolutionDecision).where(
                EntityResolutionDecision.source_entity_id == entity.id,
                EntityResolutionDecision.graph_id == entity.graph_id,
        ),
        model=EntityResolutionDecision,
        order_by=(EntityResolutionDecision.created_at.desc(),),
        limit=1,
    )
    candidate_rows = ordered_models(
        db,
        select(EntityResolutionCandidate).where(
                EntityResolutionCandidate.space_id == space_id,
                EntityResolutionCandidate.graph_id == entity.graph_id,
                EntityResolutionCandidate.source_entity_id == entity.id,
        ),
        model=EntityResolutionCandidate,
        order_by=(
                EntityResolutionCandidate.created_at.desc(),
                EntityResolutionCandidate.rank.asc(),
                EntityResolutionCandidate.total_score.desc(),
        ),
        limit=200,
    )
    latest_candidates: dict[str, EntityResolutionCandidate] = {}
    for candidate in candidate_rows:
        latest_candidates.setdefault(candidate.candidate_entity_id, candidate)
    resolution_candidates = sorted(
        latest_candidates.values(),
        key=lambda item: (item.rank, -item.total_score),
    )[:20]
    report_ids = {item.report_id for item in mentions}
    classifications = {
        item.classification
        for item in (db.get(Report, report_id) for report_id in report_ids)
        if item is not None
    }
    classification = (
        "top_secret"
        if "top_secret" in classifications
        else "secret"
        if "secret" in classifications
        else "internal"
    )
    public_attributes = {
        key: value
        for key, value in (entity.attributes_json or {}).items()
        if not str(key).startswith("_")
    }
    return {
        **next(
            (
                item
                for item in list_entities(
                    db,
                    space_id=space_id,
                    viewer=viewer,
                    page=1,
                    page_size=1,
                    q=entity.canonical_name,
                    graph_id=entity.graph_id,
                )["entries"]
                if item["id"] == entity.id
            ),
            {
                "id": entity.id,
                "graph_id": entity.graph_id,
                "entity_type": entity.entity_type,
                "canonical_name": entity.canonical_name,
                "status": entity.status,
                "confidence": entity.confidence,
            },
        ),
        "aliases": [item.alias for item in aliases],
        "alias_records": [
            {
                "id": item.id,
                "alias": item.alias,
                "alias_type": item.alias_type,
                "scope": item.scope,
                "valid_from": _dt(item.valid_from),
                "valid_to": _dt(item.valid_to),
                "confidence": item.confidence,
                "review_status": item.review_status,
            }
            for item in aliases
        ],
        "attributes": redact(
            public_attributes,
            classification=classification,
            viewer=viewer,
        ),
        "attribute_evidence": attribute_evidence,
        "mentions": [
            _serialize_mention(
                db,
                item,
                evidence_cache=evidence_cache,
            )
            for item in mentions
        ],
        "assertions": [
            _serialize_assertion(db, item, cache=assertion_cache)
            for item in assertions
        ],
        "resolution_decisions": [
            {
                "id": item.id,
                "selected_entity_id": item.selected_entity_id,
                "decision": item.decision,
                "confidence": item.confidence,
                "automatic": item.automatic,
                "rationale": item.rationale,
                "review_status": item.review_status,
                "created_at": _dt(item.created_at),
            }
            for item in decisions
        ],
        "resolution_candidates": [
            {
                "id": item.id,
                "candidate_entity_id": item.candidate_entity_id,
                "candidate_name": (
                    db.get(Entity, item.candidate_entity_id).canonical_name
                    if db.get(Entity, item.candidate_entity_id)
                    else ""
                ),
                "candidate_type": (
                    db.get(Entity, item.candidate_entity_id).entity_type
                    if db.get(Entity, item.candidate_entity_id)
                    else ""
                ),
                "rank": item.rank,
                "recall_source": item.recall_source,
                "rule_score": item.rule_score,
                "lexical_score": item.lexical_score,
                "bm25_score": item.bm25_score,
                "vector_score": item.vector_score,
                "model_score": item.model_score,
                "total_score": item.total_score,
                "evidence": item.evidence_json or {},
            }
            for item in resolution_candidates
        ],
    }


def list_assertions(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    page: int,
    page_size: int,
    cursor: str = "",
    predicate: str = "",
    subject_entity_id: str = "",
    object_entity_id: str = "",
    status: str = "",
    q: str = "",
    graph_id: str = "",
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    as_of_system_time: datetime | None = None,
    include_history: bool = False,
    include_superseded: bool = False,
) -> dict[str, Any]:
    _validate_temporal_window(at, start_at, end_at)
    statement = select(Assertion).where(Assertion.space_id == space_id)
    if graph_id:
        statement = statement.where(Assertion.graph_id == graph_id)
    visible = _report_ids_from_clause(db, space_id=space_id, viewer=viewer)
    if graph_id:
        visible = _graph_report_ids(
            db,
            space_id=space_id,
            viewer=viewer,
            graph_id=graph_id,
        )
    if visible is not None:
        statement = statement.where(
            Assertion.report_version_id.in_(
                select(ReportVersion.id).where(ReportVersion.report_id.in_(visible))
            )
        )
    if predicate:
        statement = statement.join(
            Predicate,
            Predicate.id == Assertion.predicate_id,
        ).where(Predicate.canonical_name == predicate)
    if subject_entity_id:
        statement = statement.where(Assertion.subject_entity_id == subject_entity_id)
    if object_entity_id:
        statement = statement.where(Assertion.object_entity_id == object_entity_id)
    if not as_of_system_time:
        if status:
            if status == "all":
                statement = statement.where(
                    Assertion.status.notin_(("rejected", "withdrawn"))
                )
            else:
                statement = statement.where(Assertion.status == status)
        elif include_superseded or include_history:
            statement = statement.where(
                Assertion.status.in_(
                    ("published", "review", "candidate", "withdrawn", "rejected")
                )
            )
        else:
            statement = statement.where(Assertion.status == "published")
        if not include_history:
            statement = statement.where(Assertion.superseded_at.is_(None))
        statement = statement.where(
            *_assertion_time_clause(
                at=at,
                start_at=start_at,
                end_at=end_at,
            )
        )
    if q.strip():
        pattern = f"%{q.strip()}%"
        statement = statement.where(
            or_(
                Assertion.time_raw_text.ilike(pattern),
                Assertion.reported_source.ilike(pattern),
            )
        )
    snapshot_map: dict[str, tuple[dict[str, Any], FactRevision]] = {}
    if as_of_system_time:
        revision_target_ids = _revision_target_ids_as_of(
            db,
            space_id=space_id,
            target_type="assertion",
            as_of_system_time=as_of_system_time,
            graph_id=graph_id,
            at=at,
            start_at=start_at,
            end_at=end_at,
        )
        statement = statement.where(
            or_(
                Assertion.id.in_(revision_target_ids),
                and_(
                    Assertion.created_at <= as_of_system_time,
                    or_(
                        Assertion.superseded_at.is_(None),
                        Assertion.superseded_at > as_of_system_time,
                    ),
                    (
                        Assertion.status.in_(
                            (
                                "published",
                                "review",
                                "candidate",
                                "withdrawn",
                                "rejected",
                            )
                        )
                        if include_superseded or include_history
                        else Assertion.status == "published"
                    ),
                ),
            )
        )
    total = count_models(db, statement, model=Assertion)
    offset = _cursor_offset(cursor, page=page, page_size=page_size)
    assertions = ordered_models(
        db,
        statement,
        model=Assertion,
        order_by=(
            Assertion.occurred_at.desc(),
            Assertion.created_at.desc(),
            Assertion.id.desc(),
        ),
        offset=offset,
        limit=page_size,
    )
    if as_of_system_time:
        snapshot_map = _revision_snapshots_for_ids(
            db,
            space_id=space_id,
            target_type="assertion",
            target_ids=(item.id for item in assertions),
            as_of_system_time=as_of_system_time,
            graph_id=graph_id,
        )
        if not include_superseded and not include_history:
            snapshot_map = {
                target_id: item
                for target_id, item in snapshot_map.items()
                if item[0].get("status") == "published"
            }
            retained_ids = set(snapshot_map) | {
                item.id
                for item in assertions
                if item.id not in snapshot_map
                and item.status == "published"
                and item.created_at <= as_of_system_time
                and (
                    item.superseded_at is None or item.superseded_at > as_of_system_time
                )
            }
            assertions = [item for item in assertions if item.id in retained_ids]
            total = len(assertions)
    serialization_cache = _assertion_serialization_cache(db, assertions)
    entries = []
    for item in assertions:
        if as_of_system_time:
            snapshot, revision = snapshot_map.get(item.id, ({}, None))
            entries.append(
                _serialize_assertion(
                    db,
                    item,
                    snapshot=snapshot or None,
                    revision=revision,
                    cache=serialization_cache,
                )
            )
        else:
            entries.append(
                _serialize_assertion(
                    db,
                    item,
                    cache=serialization_cache,
                )
            )
    return _page_result(
        entries,
        page=page,
        page_size=page_size,
        total=int(total),
        offset=offset,
    )


def assertion_detail(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    assertion_id: str,
    graph_id: str = "",
) -> dict[str, Any]:
    assertion = db.get(Assertion, assertion_id)
    if (
        assertion is None
        or assertion.space_id != space_id
        or (graph_id and assertion.graph_id != graph_id)
    ):
        raise LookupError("关系事实不存在")
    version = db.get(ReportVersion, assertion.report_version_id)
    report = db.get(Report, version.report_id) if version else None
    if report is None:
        raise LookupError("关系事实来源报文不存在")
    if graph_id and report.graph_id != graph_id:
        raise LookupError("关系事实不属于当前图谱库")
    ensure_report_visible(db, report, viewer)
    return _serialize_assertion(db, assertion)


def list_events(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    page: int,
    page_size: int,
    cursor: str = "",
    q: str = "",
    status: str = "",
    event_type: str = "",
    graph_id: str = "",
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    as_of_system_time: datetime | None = None,
    include_history: bool = False,
    include_superseded: bool = False,
) -> dict[str, Any]:
    _validate_temporal_window(at, start_at, end_at)
    statement = select(ReportEvent).where(
        ReportEvent.space_id == space_id,
        ReportEvent.deleted_at.is_(None),
    )
    if graph_id:
        statement = statement.where(ReportEvent.graph_id == graph_id)
    if event_type:
        statement = statement.where(ReportEvent.event_type == event_type)
    visible = _report_ids_from_clause(db, space_id=space_id, viewer=viewer)
    if graph_id:
        visible = _graph_report_ids(
            db,
            space_id=space_id,
            viewer=viewer,
            graph_id=graph_id,
        )
    if visible is not None:
        statement = statement.where(
            _visible_event_source_clause(
                space_id=space_id,
                visible_report_ids=visible,
            )
        )
    if q.strip():
        statement = statement.where(ReportEvent.title.ilike(f"%{q.strip()}%"))
    if not as_of_system_time:
        if status:
            if status == "all":
                statement = statement.where(
                    ReportEvent.review_status.in_(("approved", "pending")),
                    ReportEvent.status.notin_(
                        ("rejected", "withdrawn", "superseded", "merged")
                    ),
                )
            else:
                statement = statement.where(
                    ReportEvent.review_status == status
                )
            if status == "pending":
                pending_alignment_sources = select(EventAlignment.source_event_id).where(
                    EventAlignment.space_id == space_id,
                    EventAlignment.review_status == "pending",
                )
                if graph_id:
                    pending_alignment_sources = pending_alignment_sources.where(
                        EventAlignment.graph_id == graph_id
                    )
                statement = statement.where(
                    ReportEvent.id.notin_(pending_alignment_sources)
                )
        elif include_superseded or include_history:
            statement = statement.where(
                ReportEvent.review_status.in_(
                    ("approved", "pending", "rejected", "superseded")
                )
            )
        else:
            statement = statement.where(ReportEvent.review_status == "approved")
            statement = statement.where(
                ReportEvent.status.notin_(
                    ("rejected", "withdrawn", "superseded", "merged")
                )
            )
        if not include_history:
            statement = statement.where(ReportEvent.superseded_at.is_(None))
        statement = statement.where(
            *_event_time_clause(
                at=at,
                start_at=start_at,
                end_at=end_at,
            )
        )
    snapshot_map: dict[str, tuple[dict[str, Any], FactRevision]] = {}
    if as_of_system_time:
        revision_target_ids = _revision_target_ids_as_of(
            db,
            space_id=space_id,
            target_type="event",
            as_of_system_time=as_of_system_time,
            graph_id=graph_id,
            at=at,
            start_at=start_at,
            end_at=end_at,
        )
        statement = statement.where(
            or_(
                ReportEvent.id.in_(revision_target_ids),
                and_(
                    ReportEvent.created_at <= as_of_system_time,
                    or_(
                        ReportEvent.superseded_at.is_(None),
                        ReportEvent.superseded_at > as_of_system_time,
                    ),
                    (
                        ReportEvent.review_status.in_(
                            ("approved", "pending", "rejected", "superseded")
                        )
                        if include_superseded or include_history
                        else and_(
                            ReportEvent.review_status == "approved",
                            ReportEvent.status.notin_(
                                ("rejected", "withdrawn", "superseded", "merged")
                            ),
                        )
                    ),
                ),
            )
        )
    total = count_models(db, statement, model=ReportEvent)
    offset = _cursor_offset(cursor, page=page, page_size=page_size)
    events = ordered_models(
        db,
        statement,
        model=ReportEvent,
        order_by=(
            ReportEvent.time_start.desc(),
            ReportEvent.created_at.desc(),
            ReportEvent.id.desc(),
        ),
        offset=offset,
        limit=page_size,
    )
    if as_of_system_time:
        snapshot_map = _revision_snapshots_for_ids(
            db,
            space_id=space_id,
            target_type="event",
            target_ids=(item.id for item in events),
            as_of_system_time=as_of_system_time,
            graph_id=graph_id,
        )
        if not include_superseded and not include_history:
            snapshot_map = {
                target_id: item
                for target_id, item in snapshot_map.items()
                if item[0].get("review_status") == "approved"
                and item[0].get("status")
                not in {"rejected", "withdrawn", "superseded", "merged"}
            }
            retained_ids = set(snapshot_map) | {
                item.id
                for item in events
                if item.id not in snapshot_map
                and item.review_status == "approved"
                and item.status not in {"rejected", "withdrawn", "superseded", "merged"}
                and item.created_at <= as_of_system_time
                and (
                    item.superseded_at is None or item.superseded_at > as_of_system_time
                )
            }
            events = [item for item in events if item.id in retained_ids]
            total = len(events)
    event_cache = _event_serialization_cache(db, events)
    entries = []
    for item in events:
        if as_of_system_time:
            snapshot, revision = snapshot_map.get(item.id, ({}, None))
            entries.append(
                _serialize_event(
                    db,
                    item,
                    snapshot=snapshot or None,
                    revision=revision,
                    cache=event_cache,
                )
            )
        else:
            entries.append(
                _serialize_event(
                    db,
                    item,
                    cache=event_cache,
                )
            )
    return _page_result(
        entries,
        page=page,
        page_size=page_size,
        total=int(total),
        offset=offset,
    )


def event_detail(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    event_id: str,
    graph_id: str = "",
) -> dict[str, Any]:
    event = db.get(ReportEvent, event_id)
    if (
        event is None
        or event.space_id != space_id
        or (graph_id and event.graph_id != graph_id)
    ):
        raise LookupError("事件不存在")
    visible = _report_ids_from_clause(
        db,
        space_id=space_id,
        viewer=viewer,
    )
    if graph_id:
        visible = _graph_report_ids(
            db,
            space_id=space_id,
            viewer=viewer,
            graph_id=graph_id,
        )
    assertion_filters = [
        Assertion.space_id == space_id,
        Assertion.graph_id == event.graph_id,
        Assertion.event_id == event.id,
    ]
    if visible is not None:
        assertion_filters.append(
            Assertion.report_version_id.in_(
                select(ReportVersion.id).where(ReportVersion.report_id.in_(visible))
            )
        )
    assertion = db.scalar(
        select(Assertion)
        .where(
            *assertion_filters,
        )
        .limit(1)
    )
    if visible is not None and assertion is None:
        visible_event = db.scalar(
            select(ReportEvent.id)
            .where(
                ReportEvent.id == event.id,
                _visible_event_source_clause(
                    space_id=space_id,
                    visible_report_ids=visible,
                ),
            )
            .limit(1)
        )
        if visible_event is None:
            raise LookupError("事件不存在")
    version = (
        db.get(ReportVersion, assertion.report_version_id)
        if assertion is not None
        else None
    )
    report = db.get(Report, version.report_id) if version else None
    if report is not None:
        ensure_report_visible(db, report, viewer)
    return _serialize_event(db, event)


def _serialize_fact_revision(revision: FactRevision) -> dict[str, Any]:
    return {
        "id": revision.id,
        "space_id": revision.space_id,
        "graph_id": revision.graph_id,
        "target_type": revision.target_type,
        "target_id": revision.target_id,
        "revision_no": revision.revision_no,
        "supersedes_revision_id": revision.supersedes_revision_id,
        "replacement_target_id": revision.replacement_target_id,
        "status": revision.status,
        "change_type": revision.change_type,
        "changed_fields": revision.changed_fields or [],
        "valid_from": _dt(revision.valid_from),
        "valid_to": _dt(revision.valid_to),
        "occurred_at": _dt(revision.occurred_at),
        "event_id": revision.event_id,
        "asserted_at": _dt(revision.asserted_at),
        "superseded_at": _dt(revision.superseded_at),
        "changed_at": _dt(revision.changed_at),
        "changed_by": revision.changed_by,
        "change_reason": revision.change_reason,
        "evidence_ids": revision.evidence_ids or [],
        "report_version_id": revision.report_version_id,
        "before_snapshot": revision.before_snapshot or {},
        "after_snapshot": revision.after_snapshot or {},
    }


def _ensure_fact_target_visible(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    target_type: str,
    target_id: str,
    graph_id: str = "",
) -> Assertion | ReportEvent:
    if target_type == "assertion":
        target: Assertion | ReportEvent | None = db.get(Assertion, target_id)
        report_version_id = target.report_version_id if target else ""
    else:
        target = db.get(ReportEvent, target_id)
        latest_rows = ordered_models(
            db,
            select(FactRevision).where(
                FactRevision.space_id == space_id,
                FactRevision.target_type == "event",
                FactRevision.target_id == target_id,
            ),
            model=FactRevision,
            order_by=(FactRevision.revision_no.desc(),),
            limit=1,
        )
        latest_revision = latest_rows[0] if latest_rows else None
        report_version_id = latest_revision.report_version_id if latest_revision else ""
    if (
        target is None
        or target.space_id != space_id
        or (graph_id and target.graph_id != graph_id)
    ):
        raise LookupError("事实不存在")
    version = db.get(ReportVersion, report_version_id) if report_version_id else None
    report = db.get(Report, version.report_id) if version else None
    if report is None:
        raise LookupError("事实来源报文不存在")
    ensure_report_visible(db, report, viewer)
    return target


def fact_revisions(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    target_type: str,
    target_id: str,
    graph_id: str = "",
    include_snapshots: bool = True,
    page: int = 1,
    page_size: int = GRAPH_HISTORY_PAGE_SIZE,
    cursor: str = "",
) -> dict[str, Any]:
    if target_type not in {"assertion", "event"}:
        raise ValueError("target_type 必须为 assertion 或 event")
    _ensure_fact_target_visible(
        db,
        space_id=space_id,
        viewer=viewer,
        target_type=target_type,
        target_id=target_id,
        graph_id=graph_id,
    )
    statement = select(FactRevision).where(
        FactRevision.space_id == space_id,
        FactRevision.target_type == target_type,
        FactRevision.target_id == target_id,
    )
    if graph_id:
        statement = statement.where(FactRevision.graph_id == graph_id)
    total = count_models(db, statement, model=FactRevision)
    resolved_page_size = max(
        1,
        min(GRAPH_HISTORY_MAX_PAGE_SIZE, page_size),
    )
    offset = _cursor_offset(
        cursor,
        page=max(1, page),
        page_size=resolved_page_size,
    )
    revisions = ordered_models(
        db,
        statement,
        model=FactRevision,
        order_by=(FactRevision.revision_no.asc(),),
        offset=offset,
        limit=resolved_page_size,
    )
    entries = []
    for revision in revisions:
        item = _serialize_fact_revision(revision)
        if not include_snapshots:
            item.pop("before_snapshot", None)
            item.pop("after_snapshot", None)
        entries.append(item)
    return {
        "target_type": target_type,
        "target_id": target_id,
        "revisions": entries,
        "total": int(total),
        "page": max(1, page),
        "page_size": resolved_page_size,
        "next_cursor": (
            _cursor_encode(offset + len(entries))
            if offset + len(entries) < total and entries
            else None
        ),
    }


def replace_event_identity(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    viewer: Viewer,
    event_id: str,
    payload: EventReplacementRequest,
) -> dict[str, Any]:
    if payload.replacement_event_id == event_id:
        raise ValueError("替代事件不能是原事件本身")
    source = db.get(ReportEvent, event_id)
    replacement = db.get(ReportEvent, payload.replacement_event_id)
    if (
        source is None
        or replacement is None
        or source.space_id != space_id
        or replacement.space_id != space_id
        or source.graph_id != graph_id
        or replacement.graph_id != graph_id
    ):
        raise LookupError("事件不存在")
    if source.status in {"superseded", "withdrawn", "rejected"}:
        raise ValueError("原事件已经撤回或被替代")
    source_report = _find_report_for_target(
        db,
        target_type="event",
        target_id=source.id,
        viewer=viewer,
    )
    if not can_review_report(db, source_report, viewer):
        raise PermissionError("无权替代该事件")
    now = utc_now()
    source_before = event_snapshot(source)
    linked_assertions = list(
        db.scalars(
            select(Assertion).where(
                Assertion.space_id == space_id,
                Assertion.graph_id == graph_id,
                Assertion.event_id == source.id,
                Assertion.deleted_at.is_(None),
            )
        ).all()
    )
    source_version_id = (
        linked_assertions[0].report_version_id
        if linked_assertions
        else source_report.current_version_id
    )
    source_version = (
        db.get(ReportVersion, source_version_id) if source_version_id else None
    )
    before_assertions = {
        assertion.id: assertion_snapshot(db, assertion)
        for assertion in linked_assertions
    }

    source.status = "superseded"
    source.review_status = "rejected"
    source.superseded_at = now
    source.version += 1
    source_after = event_snapshot(source)
    source_revision = record_fact_revision(
        db,
        target=source,
        change_type="identity_replacement",
        changed_fields=("status", "review_status"),
        before_snapshot=source_before,
        after_snapshot=source_after,
        changed_by=viewer.subject,
        change_reason=payload.reason,
        evidence_ids=payload.evidence_ids,
        report_version_id=source_version.id if source_version else "",
        replacement_target_id=replacement.id,
        asserted_at=now,
    )

    replacement_before = event_snapshot(replacement)
    replacement.status = "active"
    replacement.review_status = "approved"
    replacement.superseded_at = None
    replacement.version += 1
    replacement_after = event_snapshot(replacement)
    replacement_revision = record_fact_revision(
        db,
        target=replacement,
        change_type="replacement_activated",
        changed_fields=("status", "review_status"),
        before_snapshot=replacement_before,
        after_snapshot=replacement_after,
        changed_by=viewer.subject,
        change_reason=payload.reason,
        evidence_ids=payload.evidence_ids,
        report_version_id=source_version.id if source_version else "",
        asserted_at=now,
    )

    changed_assertions = []
    for assertion in linked_assertions:
        before = before_assertions[assertion.id]
        assertion.event_id = replacement.id
        assertion.version += 1
        assertion.graph_sync_status = "pending"
        after = assertion_snapshot(db, assertion)
        revision = record_fact_revision(
            db,
            target=assertion,
            change_type="event_identity_replacement",
            changed_fields=("event_id",),
            before_snapshot=before,
            after_snapshot=after,
            changed_by=viewer.subject,
            change_reason=payload.reason,
            evidence_ids=payload.evidence_ids,
            replacement_target_id=replacement.id,
            asserted_at=now,
        )
        _queue_assertion(db, assertion, space_id=space_id)
        changed_assertions.append(
            {
                "assertion_id": assertion.id,
                "revision_id": revision.id,
            }
        )
        if source_revision.report_version_id == "":
            source_revision.report_version_id = assertion.report_version_id

    _queue_delete(
        db,
        space_id=space_id,
        graph_id=graph_id,
        aggregate_type="event",
        aggregate_id=source.id,
        version=source.version,
    )
    _queue_event(db, replacement, space_id=space_id)
    decision = ReviewDecision(
        space_id=space_id,
        target_type="event",
        target_id=source.id,
        decision="replace",
        previous_status=source_before.get("status") or "",
        new_status=source.status,
        reason=payload.reason,
        reviewer=viewer.subject,
    )
    db.add(decision)
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.event.replace",
        target_type="event",
        target_id=source.id,
        detail={
            "replacement_event_id": replacement.id,
            "reason": payload.reason,
            "assertion_count": len(changed_assertions),
            "source_revision_id": source_revision.id,
            "replacement_revision_id": replacement_revision.id,
        },
    )
    db.commit()
    return {
        "source_event_id": source.id,
        "replacement_event_id": replacement.id,
        "source_revision_id": source_revision.id,
        "replacement_revision_id": replacement_revision.id,
        "changed_assertions": changed_assertions,
        "review_decision_id": decision.id,
    }


def timeline(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    report_id: str = "",
    graph_id: str = "",
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    as_of_system_time: datetime | None = None,
    include_history: bool = False,
    include_superseded: bool = False,
    mode: str = "interval",
    page: int = 1,
    page_size: int = GRAPH_TIMELINE_DEFAULT_LIMIT,
    limit: int | None = None,
    cursor: str = "",
) -> dict[str, Any]:
    _validate_temporal_window(at, start_at, end_at, mode=mode)
    requested_size = limit if limit is not None else page_size
    resolved_limit = max(
        1,
        min(GRAPH_TIMELINE_MAX_LIMIT, requested_size),
    )
    resolved_page = max(1, page)
    offset = _cursor_offset(
        cursor,
        page=resolved_page,
        page_size=resolved_limit,
    )
    query = {
        "mode": mode,
        "at": _dt(at),
        "start_at": _dt(start_at),
        "end_at": _dt(end_at),
        "as_of_system_time": _dt(as_of_system_time),
        "include_history": include_history,
        "include_superseded": include_superseded,
        "perspective": (
            "system_historical" if as_of_system_time is not None else "current"
        ),
    }
    report_filter_ids: set[str] | None = None
    if report_id:
        report = get_report(
            db,
            space_id=space_id,
            report_id=report_id,
            viewer=viewer,
        )
        report_filter_ids = {report.id}
    elif graph_id:
        visible_graph_ids = _graph_report_ids(
            db,
            space_id=space_id,
            viewer=viewer,
            graph_id=graph_id,
        )
        report_filter_ids = set(visible_graph_ids or [])
    else:
        visible = _report_ids_from_clause(
            db,
            space_id=space_id,
            viewer=viewer,
        )
        if visible is not None:
            report_filter_ids = set(visible)

    if as_of_system_time is not None or include_history:
        revision_statement = select(FactRevision).where(
            FactRevision.space_id == space_id,
            FactRevision.target_type.in_(("assertion", "event")),
        )
        if graph_id:
            revision_statement = revision_statement.where(
                FactRevision.graph_id == graph_id
            )
        if report_filter_ids is not None:
            revision_statement = revision_statement.where(
                FactRevision.report_version_id.in_(
                    select(ReportVersion.id).where(
                        ReportVersion.report_id.in_(report_filter_ids)
                    )
                )
            )
        if as_of_system_time is not None:
            revision_statement = revision_statement.where(
                FactRevision.asserted_at <= as_of_system_time,
                or_(
                    FactRevision.superseded_at.is_(None),
                    FactRevision.superseded_at > as_of_system_time,
                ),
            )
        if not include_superseded and as_of_system_time is None:
            revision_statement = revision_statement.where(
                FactRevision.status.in_(("published", "approved"))
            )
        total = count_models(db, revision_statement, model=FactRevision)
        revisions = ordered_models(
            db,
            revision_statement,
            model=FactRevision,
            order_by=(
                FactRevision.asserted_at.asc(),
                FactRevision.revision_no.asc(),
                FactRevision.id.asc(),
            ),
            offset=offset,
            limit=resolved_limit + 1,
        )
        has_more = len(revisions) > resolved_limit
        revisions = revisions[:resolved_limit]
        snapshot_entity_ids = {
            str(value)
            for revision in revisions
            for value in (
                (revision.after_snapshot or {}).get("subject_entity_id"),
                (revision.after_snapshot or {}).get("object_entity_id"),
            )
            if value
        }
        snapshot_predicate_ids = {
            str(value)
            for revision in revisions
            if (value := (revision.after_snapshot or {}).get("predicate_id"))
        }
        snapshot_entities = (
            {
                item.id: item
                for item in db.scalars(
                    select(Entity).where(Entity.id.in_(snapshot_entity_ids))
                ).all()
            }
            if snapshot_entity_ids
            else {}
        )
        snapshot_predicates = _predicates_by_id(
            db,
            snapshot_predicate_ids,
        )
        items: list[dict[str, Any]] = []
        seen_events: set[str] = set()
        for revision in revisions:
            snapshot = revision.after_snapshot or {}
            if revision.target_type == "assertion":
                snapshot_start = snapshot.get("valid_from") or snapshot.get(
                    "occurred_at"
                )
                snapshot_end = snapshot.get("valid_to") or snapshot.get("occurred_at")
                if at is not None and not _snapshot_assertion_at(snapshot, at):
                    continue
                if (start_at is not None or end_at is not None) and not (
                    _snapshot_assertion_overlaps(snapshot, start_at, end_at)
                ):
                    continue
                items.append(
                    {
                        "kind": "assertion",
                        "temporal_kind": "relation_interval",
                        "id": revision.target_id,
                        "title": _assertion_snapshot_title(
                            db,
                            snapshot,
                            entities=snapshot_entities,
                            predicates=snapshot_predicates,
                        ),
                        "start": snapshot_start,
                        "end": snapshot_end,
                        "occurred_at": snapshot.get("occurred_at"),
                        "observed_at": snapshot.get("observed_at"),
                        "reported_at": snapshot.get("reported_at"),
                        "processed_at": snapshot.get("processed_at"),
                        "lower_bound": snapshot.get("lower_bound"),
                        "upper_bound": snapshot.get("upper_bound"),
                        "validity_state": (snapshot.get("validity_state") or "unknown"),
                        "time_precision": (snapshot.get("time_precision") or "unknown"),
                        "granularity": (snapshot.get("time_granularity") or "unknown"),
                        "time_raw_text": snapshot.get("time_raw_text") or "",
                        "modality": snapshot.get("modality") or "actual",
                        "source_stance": (
                            snapshot.get("source_stance") or "unconfirmed"
                        ),
                        "confidence": snapshot.get("confidence") or 0.0,
                        "status": snapshot.get("status") or "unknown",
                        "evidence_ids": snapshot.get("evidence_ids") or [],
                        "report_version_id": revision.report_version_id,
                        "revision_id": revision.id,
                        "revision_no": revision.revision_no,
                        "change_type": revision.change_type,
                        "changed_fields": revision.changed_fields or [],
                        "asserted_at": _dt(revision.asserted_at),
                        "superseded_at": _dt(revision.superseded_at),
                        "replacement_target_id": (revision.replacement_target_id),
                    }
                )
            else:
                if at is not None and not _snapshot_event_at(snapshot, at):
                    continue
                if (start_at is not None or end_at is not None) and not (
                    _snapshot_event_overlaps(snapshot, start_at, end_at)
                ):
                    continue
                if revision.revision_no > 1 and revision.target_id in seen_events:
                    continue
                seen_events.add(revision.target_id)
                items.append(_timeline_event_snapshot_entry(revision, snapshot))
        items.sort(key=lambda item: item.get("start") or "")
        items = items[:resolved_limit]
        return {
            "query": query,
            "entries": items,
            "total": total,
            "next_cursor": (
                _cursor_encode(offset + len(revisions))
                if has_more and revisions
                else None
            ),
            "truncated": has_more,
            "window_truncated": has_more,
            "limit": resolved_limit,
            "page": resolved_page,
            "page_size": resolved_limit,
        }

    assertion_statement = select(Assertion).where(
        Assertion.space_id == space_id,
        Assertion.status == "published",
        Assertion.deleted_at.is_(None),
        Assertion.superseded_at.is_(None),
    )
    if graph_id:
        assertion_statement = assertion_statement.where(Assertion.graph_id == graph_id)
    if report_filter_ids is not None and report_id:
        assertion_statement = assertion_statement.where(
            Assertion.report_version_id.in_(
                select(ReportVersion.id).where(
                    ReportVersion.report_id.in_(report_filter_ids)
                )
            )
        )
    elif report_filter_ids is not None:
        assertion_statement = assertion_statement.where(
            Assertion.report_version_id.in_(
                select(ReportVersion.id).where(
                    ReportVersion.report_id.in_(report_filter_ids)
                )
            )
        )
    assertion_statement = assertion_statement.where(
        or_(
            Assertion.occurred_at.is_not(None),
            Assertion.valid_from.is_not(None),
            Assertion.valid_to.is_not(None),
        )
    )
    assertion_statement = assertion_statement.where(
        *_assertion_time_clause(
            at=at,
            start_at=start_at,
            end_at=end_at,
        )
    )
    assertions = ordered_models(
        db,
        assertion_statement,
        model=Assertion,
        order_by=(
            Assertion.occurred_at.asc(),
            Assertion.id.asc(),
        ),
        limit=offset + resolved_limit + 1,
    )
    assertion_subquery = assertion_statement.subquery()
    total_assertions = int(
        db.scalar(select(func.count()).select_from(assertion_subquery)) or 0
    )
    total_events = int(
        db.scalar(
            select(func.count(func.distinct(assertion_subquery.c.event_id))).where(
                assertion_subquery.c.event_id.is_not(None)
            )
        )
        or 0
    )
    assertions = assertions[: offset + resolved_limit + 1]
    timeline_assertion_revisions = _latest_revisions_by_target(
        db,
        space_id=space_id,
        target_type="assertion",
        target_ids=(item.id for item in assertions),
    )
    timeline_assertion_evidence = _assertion_evidence_ids(
        db,
        (item.id for item in assertions),
    )
    timeline_title_cache = _assertion_serialization_cache(db, assertions)
    timeline_event_ids = {item.event_id for item in assertions if item.event_id}
    timeline_event_revisions = _latest_revisions_by_target(
        db,
        space_id=space_id,
        target_type="event",
        target_ids=timeline_event_ids,
    )
    timeline_event_evidence = _event_evidence_ids(
        db,
        timeline_event_ids,
    )
    timeline_events = (
        {
            item.id: item
            for item in db.scalars(
                select(ReportEvent).where(ReportEvent.id.in_(timeline_event_ids))
            ).all()
        }
        if timeline_event_ids
        else {}
    )
    supplemental_event_statement = select(ReportEvent).where(
        ReportEvent.space_id == space_id,
        ReportEvent.deleted_at.is_(None),
        ReportEvent.superseded_at.is_(None),
        ReportEvent.review_status == "approved",
        ReportEvent.status.notin_(("rejected", "withdrawn", "superseded", "merged")),
        ReportEvent.id.notin_(
            select(Assertion.event_id).where(
                Assertion.space_id == space_id,
                Assertion.deleted_at.is_(None),
                Assertion.event_id.is_not(None),
                *([Assertion.graph_id == graph_id] if graph_id else []),
                *(
                    [
                        Assertion.report_version_id.in_(
                            select(ReportVersion.id).where(
                                ReportVersion.report_id.in_(report_filter_ids)
                            )
                        )
                    ]
                    if report_filter_ids is not None
                    else []
                ),
            )
        ),
        *_event_time_clause(
            at=at,
            start_at=start_at,
            end_at=end_at,
        ),
        or_(
            ReportEvent.time_start.is_not(None),
            ReportEvent.time_end.is_not(None),
        ),
    )
    if graph_id:
        supplemental_event_statement = supplemental_event_statement.where(
            ReportEvent.graph_id == graph_id
        )
    if report_filter_ids is not None:
        supplemental_event_statement = supplemental_event_statement.where(
            _visible_event_source_clause(
                space_id=space_id,
                visible_report_ids=report_filter_ids,
            )
        )
    total_independent_events = count_models(
        db,
        supplemental_event_statement,
        model=ReportEvent,
    )
    supplemental_events = ordered_models(
        db,
        supplemental_event_statement,
        model=ReportEvent,
        order_by=(
            ReportEvent.time_start.asc(),
            ReportEvent.id.asc(),
        ),
        limit=offset + resolved_limit + 1,
    )
    supplemental_event_revisions = _latest_revisions_by_target(
        db,
        space_id=space_id,
        target_type="event",
        target_ids=(item.id for item in supplemental_events),
    )
    supplemental_event_evidence = _event_evidence_ids(
        db,
        (item.id for item in supplemental_events),
    )
    items = []
    seen_events: set[str] = set()
    for assertion in assertions:
        assertion_items: list[dict[str, Any]] = []
        assertion_start = assertion.occurred_at or assertion.valid_from
        assertion_end = assertion.valid_to or assertion.occurred_at
        if assertion.event_id and assertion.event_id not in seen_events:
            seen_events.add(assertion.event_id)
            event = timeline_events.get(assertion.event_id)
            if event:
                event_revision = timeline_event_revisions.get(event.id)
                event_start = event.time_start or assertion_start
                event_end = event.time_end or assertion_end
                if event_start is not None or event_end is not None:
                    assertion_items.append(
                        {
                            "kind": "event",
                            "temporal_kind": (
                                "event_interval"
                                if event.time_end is not None
                                else "event_point"
                            ),
                            "id": event.id,
                            "title": event.title,
                            "start": _dt(event_start),
                            "end": _dt(event_end),
                            "granularity": (
                                event.time_granularity
                                if event.time_start is not None
                                else assertion.time_granularity
                            ),
                            "validity_state": event.validity_state,
                            "time_precision": event.time_precision,
                            "confidence": event.confidence,
                            "status": event.review_status,
                            "report_version_id": assertion.report_version_id,
                            "revision_no": event.revision_no,
                            "revision_id": (
                                event_revision.id if event_revision else ""
                            ),
                            "change_type": (
                                event_revision.change_type if event_revision else ""
                            ),
                            "changed_fields": (
                                event_revision.changed_fields if event_revision else []
                            ),
                            "asserted_at": _dt(event.asserted_at),
                            "superseded_at": _dt(event.superseded_at),
                            "evidence_ids": timeline_event_evidence.get(
                                event.id,
                                [],
                            ),
                        }
                    )
        if assertion_start is not None or assertion_end is not None:
            assertion_revision = timeline_assertion_revisions.get(assertion.id)
            assertion_items.append(
                {
                    "kind": "assertion",
                    "temporal_kind": "relation_interval",
                    "id": assertion.id,
                    "title": _assertion_title(
                        db,
                        assertion,
                        cache=timeline_title_cache,
                    ),
                    "start": _dt(assertion_start),
                    "end": _dt(assertion_end),
                    "occurred_at": _dt(assertion.occurred_at),
                    "observed_at": _dt(assertion.observed_at),
                    "reported_at": _dt(assertion.reported_at),
                    "processed_at": _dt(assertion.processed_at),
                    "lower_bound": _dt(assertion.lower_bound),
                    "upper_bound": _dt(assertion.upper_bound),
                    "validity_state": assertion.validity_state,
                    "time_precision": assertion.time_precision,
                    "granularity": assertion.time_granularity,
                    "time_raw_text": assertion.time_raw_text,
                    "modality": assertion.modality,
                    "source_stance": assertion.source_stance,
                    "confidence": assertion.confidence,
                    "status": assertion.status,
                    "revision_no": assertion.revision_no,
                    "revision_id": (
                        assertion_revision.id if assertion_revision else ""
                    ),
                    "change_type": (
                        assertion_revision.change_type if assertion_revision else ""
                    ),
                    "changed_fields": (
                        assertion_revision.changed_fields if assertion_revision else []
                    ),
                    "asserted_at": _dt(assertion.asserted_at),
                    "superseded_at": _dt(assertion.superseded_at),
                    "report_version_id": assertion.report_version_id,
                    "evidence_ids": timeline_assertion_evidence.get(
                        assertion.id,
                        [],
                    ),
                }
            )
        items.extend(assertion_items)

    for event in supplemental_events:
        if event.id in seen_events:
            continue
        seen_events.add(event.id)
        event_start = event.time_start or event.time_end
        if event_start is None:
            continue
        revision = supplemental_event_revisions.get(event.id)
        items.append(
            {
                "kind": "event",
                "temporal_kind": (
                    "event_interval" if event.time_end is not None else "event_point"
                ),
                "id": event.id,
                "title": event.title,
                "start": _dt(event_start),
                "end": _dt(event.time_end),
                "occurred_at": _dt(event.time_start),
                "observed_at": None,
                "reported_at": None,
                "processed_at": None,
                "lower_bound": None,
                "upper_bound": None,
                "validity_state": event.validity_state,
                "time_precision": event.time_precision,
                "granularity": event.time_granularity,
                "time_raw_text": "",
                "modality": "actual",
                "source_stance": "unconfirmed",
                "confidence": event.confidence,
                "status": event.review_status,
                "report_version_id": (
                    revision.report_version_id if revision is not None else ""
                ),
                "revision_no": event.revision_no,
                "revision_id": revision.id if revision is not None else "",
                "change_type": (revision.change_type if revision is not None else ""),
                "changed_fields": (
                    revision.changed_fields if revision is not None else []
                ),
                "asserted_at": _dt(event.asserted_at),
                "superseded_at": _dt(event.superseded_at),
                "evidence_ids": supplemental_event_evidence.get(event.id, []),
            }
        )
    items.sort(key=lambda item: item.get("start") or "")
    has_more = len(items) > offset + resolved_limit
    page_items = items[offset : offset + resolved_limit]
    return {
        "query": query,
        "entries": page_items,
        "total": total_assertions + total_events + total_independent_events,
        "next_cursor": (
            _cursor_encode(offset + len(page_items))
            if has_more and page_items
            else None
        ),
        "truncated": has_more,
        "window_truncated": has_more,
        "limit": resolved_limit,
        "page": resolved_page,
        "page_size": resolved_limit,
    }


def _assertion_snapshot_title(
    db: Session,
    snapshot: dict[str, Any],
    *,
    entities: dict[str, Entity] | None = None,
    predicates: dict[str, Predicate] | None = None,
) -> str:
    entities = entities or {}
    predicates = predicates or {}
    subject_id = str(snapshot.get("subject_entity_id") or "")
    object_id = str(snapshot.get("object_entity_id") or "")
    predicate_id = str(snapshot.get("predicate_id") or "")
    subject = entities.get(subject_id) or (
        db.get(Entity, subject_id) if subject_id else None
    )
    obj = entities.get(object_id) or (db.get(Entity, object_id) if object_id else None)
    predicate = predicates.get(predicate_id) or (
        db.get(Predicate, predicate_id) if predicate_id else None
    )
    return (
        f"{subject.canonical_name if subject else snapshot.get('subject_entity_id', '')} "
        f"{predicate.canonical_name if predicate else snapshot.get('predicate_id', '')} "
        f"{obj.canonical_name if obj else ''}"
    ).strip()


def _timeline_event_snapshot_entry(
    revision: FactRevision,
    snapshot: dict[str, Any],
) -> dict[str, Any]:
    return {
        "kind": "event",
        "temporal_kind": (
            "event_interval" if snapshot.get("time_end") else "event_point"
        ),
        "id": revision.target_id,
        "title": snapshot.get("title") or "",
        "start": snapshot.get("time_start"),
        "end": snapshot.get("time_end"),
        "occurred_at": snapshot.get("time_start"),
        "observed_at": None,
        "reported_at": None,
        "processed_at": None,
        "lower_bound": None,
        "upper_bound": None,
        "validity_state": snapshot.get("validity_state") or "unknown",
        "time_precision": snapshot.get("time_precision") or "unknown",
        "granularity": snapshot.get("time_granularity") or "unknown",
        "time_raw_text": "",
        "modality": "actual",
        "source_stance": "unconfirmed",
        "confidence": snapshot.get("confidence") or 0.0,
        "status": snapshot.get("review_status") or snapshot.get("status") or "",
        "evidence_ids": [],
        "report_version_id": revision.report_version_id,
        "revision_id": revision.id,
        "revision_no": revision.revision_no,
        "change_type": revision.change_type,
        "changed_fields": revision.changed_fields or [],
        "asserted_at": _dt(revision.asserted_at),
        "superseded_at": _dt(revision.superseded_at),
        "replacement_target_id": revision.replacement_target_id,
    }


def _assertion_title(
    db: Session,
    assertion: Assertion,
    *,
    cache: dict[str, dict[str, Any]] | None = None,
) -> str:
    cache = cache or {}
    subject = cache.get("entities", {}).get(assertion.subject_entity_id) or db.get(
        Entity, assertion.subject_entity_id
    )
    obj = (
        cache.get("entities", {}).get(assertion.object_entity_id)
        or db.get(Entity, assertion.object_entity_id)
        if assertion.object_entity_id
        else None
    )
    predicate = cache.get("predicates", {}).get(assertion.predicate_id) or db.get(
        Predicate, assertion.predicate_id
    )
    return (
        f"{subject.canonical_name if subject else assertion.subject_entity_id} "
        f"{predicate.canonical_name if predicate else assertion.predicate_id} "
        f"{obj.canonical_name if obj else ''}"
    ).strip()


def evidence_detail(
    db: Session,
    *,
    space_id: str,
    evidence_id: str,
    viewer: Viewer,
    graph_id: str = "",
) -> dict[str, Any]:
    evidence = db.get(Evidence, evidence_id)
    if evidence is None or evidence.space_id != space_id:
        raise LookupError("证据不存在")
    report = get_report(
        db,
        space_id=space_id,
        report_id=evidence.report_id,
        viewer=viewer,
    )
    if graph_id and report.graph_id != graph_id:
        raise LookupError("证据不属于当前图谱库")
    chunk = db.get(ReportChunk, evidence.chunk_id)
    return {
        "evidence": _serialize_evidence(evidence),
        "report": {
            "id": report.id,
            "title": report.title,
            "source_uri": report.source_uri,
            "classification": report.classification,
        },
        "chunk": {
            "id": chunk.id,
            "text": chunk.text,
            "char_start": chunk.char_start,
            "char_end": chunk.char_end,
            "page_start": chunk.page_start,
            "page_end": chunk.page_end,
            "paragraph_start": chunk.paragraph_start,
            "paragraph_end": chunk.paragraph_end,
        }
        if chunk
        else None,
    }


def subgraph(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    entity_id: str,
    hops: int = 1,
    max_nodes: int | None = None,
    page: int = 1,
    page_size: int = GRAPH_DEFAULT_PAGE_SIZE,
    include_unreviewed: bool = False,
    mode: str = "canonical",
    evidence_depth: str = "summary",
    relation_types: Iterable[str] = (),
    graph_id: str = "",
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    as_of_system_time: datetime | None = None,
    include_history: bool = False,
    include_superseded: bool = False,
    graph_adapter: GraphProjectionAdapter | None = None,
) -> dict[str, Any]:
    _validate_temporal_window(at, start_at, end_at)
    entity = db.get(Entity, entity_id)
    if (
        entity is None
        or entity.space_id != space_id
        or entity.deleted_at is not None
        or (graph_id and entity.graph_id != graph_id)
        or entity.entity_type in NON_GRAPH_ENTITY_TYPES
        or entity.canonical_name in GENERIC_GRAPH_ENTITY_LABELS
    ):
        raise LookupError("实体不存在")
    visible = _report_ids_from_clause(db, space_id=space_id, viewer=viewer)
    if graph_id:
        visible = _graph_report_ids(
            db,
            space_id=space_id,
            viewer=viewer,
            graph_id=graph_id,
        )
    allowed_statuses = (
        {"published", "review", "candidate"}
        if include_unreviewed and not include_superseded
        else {"published", "review", "candidate", "withdrawn", "rejected"}
        if include_superseded
        else {"published"}
    )
    relation_type_set = set(relation_types)
    entity_by_id: dict[str, Entity] = {entity.id: entity}
    hop_by_id: dict[str, int] = {entity.id: 0}
    frontier = {entity.id}
    selected_assertions: dict[str, Assertion] = {}
    selected_assertion_snapshots: dict[str, tuple[dict[str, Any], FactRevision]] = {}
    scan_limit = GRAPH_SUBGRAPH_SCAN_LIMIT
    scan_limit_hit = False
    for depth in range(1, max(1, min(3, hops)) + 1):
        if not frontier:
            break
        edge_filters = [
            Assertion.space_id == space_id,
            Assertion.graph_id == entity.graph_id,
            Assertion.deleted_at.is_(None),
            or_(
                Assertion.subject_entity_id.in_(frontier),
                Assertion.object_entity_id.in_(frontier),
            ),
        ]
        if as_of_system_time is None:
            edge_filters.append(Assertion.status.in_(allowed_statuses))
        else:
            edge_filters.append(
                Assertion.id.in_(
                    _revision_target_ids_as_of(
                        db,
                        space_id=space_id,
                        target_type="assertion",
                        as_of_system_time=as_of_system_time,
                        graph_id=entity.graph_id,
                        at=at,
                        start_at=start_at,
                        end_at=end_at,
                    )
                )
            )
        if mode != "evidence" and as_of_system_time is None:
            edge_filters.append(Assertion.confidence >= 0.72)
        if not include_history and as_of_system_time is None:
            edge_filters.append(Assertion.superseded_at.is_(None))
        if relation_type_set:
            edge_filters.append(
                Assertion.predicate_id.in_(
                    select(Predicate.id).where(
                        Predicate.space_id == space_id,
                        Predicate.canonical_name.in_(relation_type_set),
                    )
                )
            )
        if as_of_system_time is None:
            edge_filters.extend(
                _assertion_time_clause(
                    at=at,
                    start_at=start_at,
                    end_at=end_at,
                )
            )
        if visible is not None:
            edge_filters.append(
                Assertion.report_version_id.in_(
                    select(ReportVersion.id).where(ReportVersion.report_id.in_(visible))
                )
            )
        edges = ordered_models(
            db,
            select(Assertion).where(*edge_filters),
            model=Assertion,
            order_by=(Assertion.confidence.desc(),),
            limit=scan_limit,
        )
        if len(edges) >= scan_limit:
            scan_limit_hit = True
        if as_of_system_time is not None:
            selected_assertion_snapshots.update(
                _revision_snapshots_for_ids(
                    db,
                    space_id=space_id,
                    target_type="assertion",
                    target_ids=(item.id for item in edges),
                    as_of_system_time=as_of_system_time,
                    graph_id=entity.graph_id,
                )
            )
        boundary_ids: set[str] = set()
        for edge in edges:
            selected_assertions[edge.id] = edge
            snapshot = (
                selected_assertion_snapshots.get(edge.id, ({}, None))[0]
                if as_of_system_time is not None
                else {}
            )
            subject_id = str(
                snapshot.get("subject_entity_id") or edge.subject_entity_id
            )
            object_id = str(
                snapshot.get("object_entity_id") or edge.object_entity_id or ""
            )
            if subject_id:
                boundary_ids.add(subject_id)
            if object_id:
                boundary_ids.add(object_id)
        boundaries = (
            db.scalars(
                select(Entity).where(
                    Entity.space_id == space_id,
                    Entity.graph_id == entity.graph_id,
                    Entity.id.in_(boundary_ids),
                    Entity.deleted_at.is_(None),
                )
            ).all()
            if boundary_ids
            else []
        )
        next_frontier: set[str] = set()
        for boundary in boundaries:
            if not _graph_entity_is_visible(
                boundary,
                include_unreviewed=include_unreviewed,
                include_event_entities=True,
            ):
                continue
            if boundary.id not in entity_by_id:
                entity_by_id[boundary.id] = boundary
                hop_by_id[boundary.id] = depth
                next_frontier.add(boundary.id)
            if len(entity_by_id) >= scan_limit:
                scan_limit_hit = True
                break
        frontier = next_frontier
    event_by_id: dict[str, ReportEvent] = {}
    event_snapshot_by_id: dict[str, tuple[dict[str, Any], FactRevision]] = {}
    if as_of_system_time is not None:
        event_ids = {
            str(snapshot.get("event_id") or "")
            for snapshot, _revision in selected_assertion_snapshots.values()
            if snapshot.get("event_id")
        }
        if event_ids:
            event_snapshot_by_id = _revision_snapshots_for_ids(
                db,
                space_id=space_id,
                target_type="event",
                target_ids=event_ids,
                as_of_system_time=as_of_system_time,
                graph_id=entity.graph_id,
            )
    current_event_ids = {
        str(
            selected_assertion_snapshots.get(assertion.id, ({}, None))[0].get(
                "event_id"
            )
            or assertion.event_id
            or ""
        )
        for assertion in selected_assertions.values()
    }
    current_event_ids.discard("")
    current_events = (
        {
            item.id: item
            for item in db.scalars(
                select(ReportEvent).where(ReportEvent.id.in_(current_event_ids))
            ).all()
        }
        if current_event_ids
        else {}
    )
    for assertion in selected_assertions.values():
        snapshot = (
            selected_assertion_snapshots.get(assertion.id, ({}, None))[0]
            if as_of_system_time is not None
            else {}
        )
        event_id = str(snapshot.get("event_id") or assertion.event_id or "")
        if not event_id or event_id in event_by_id:
            continue
        if event_id in event_snapshot_by_id:
            hop_by_id[event_id] = min(
                hop_by_id.get(assertion.subject_entity_id, 1),
                hop_by_id.get(assertion.object_entity_id or "", 1),
            )
            continue
        event = current_events.get(event_id)
        if (
            event is not None
            and event.graph_id == entity.graph_id
            and _graph_event_is_visible(
                event,
                include_unreviewed=include_unreviewed,
            )
            and as_of_system_time is None
        ):
            event_by_id[event.id] = event
            hop_by_id[event.id] = min(
                hop_by_id.get(assertion.subject_entity_id, 1),
                hop_by_id.get(assertion.object_entity_id or "", 1),
            )
    context_only_event_ids: set[str] = set()
    context_events = (
        ordered_models(
            db,
            select(ReportEvent).where(
                ReportEvent.space_id == space_id,
                ReportEvent.graph_id == entity.graph_id,
                ReportEvent.deleted_at.is_(None),
                _event_entity_context_clause(entity_by_id),
                *_event_time_clause(
                    at=at,
                    start_at=start_at,
                    end_at=end_at,
                ),
            ),
            model=ReportEvent,
            order_by=(
                ReportEvent.updated_at.desc(),
                ReportEvent.id.asc(),
            ),
            limit=GRAPH_OVERVIEW_EVENT_LIMIT,
        )
        if as_of_system_time is None
        else []
    )
    if len(context_events) >= GRAPH_OVERVIEW_EVENT_LIMIT:
        scan_limit_hit = True
    for event in context_events:
        if event.id in event_by_id or not _graph_event_is_visible(
            event,
            include_unreviewed=include_unreviewed,
        ):
            continue
        linked_ids = [
            value
            for value in [
                event.location_entity_id,
                *(event.participant_entity_ids or []),
            ]
            if value and value in entity_by_id
        ]
        if not linked_ids:
            continue
        event_by_id[event.id] = event
        context_only_event_ids.add(event.id)
        hop_by_id[event.id] = min(hop_by_id.get(value, 99) for value in linked_ids)

    node_event_revisions = _latest_revisions_by_target(
        db,
        space_id=space_id,
        target_type="event",
        target_ids=event_by_id,
    )
    node_data: dict[str, dict[str, Any]] = {}
    for item in entity_by_id.values():
        node_data[item.id] = {
            "id": item.id,
            "kind": "entity",
            "label": item.canonical_name,
            "entity_type": item.entity_type,
            "status": item.status,
            "confidence": item.confidence,
            "is_manual": bool(item.is_manual),
        }
    for item in event_by_id.values():
        revision = node_event_revisions.get(item.id)
        node_data[item.id] = {
            "id": item.id,
            "kind": "event",
            "label": item.title,
            "entity_type": "Event",
            "status": item.review_status,
            "confidence": item.confidence,
            "revision_id": revision.id if revision else "",
            "revision_no": (revision.revision_no if revision else item.revision_no),
        }
    for item_id, (snapshot, _revision) in event_snapshot_by_id.items():
        node_data[item_id] = {
            "id": item_id,
            "kind": "event",
            "label": snapshot.get("title") or "",
            "entity_type": "Event",
            "status": snapshot.get("review_status") or snapshot.get("status") or "",
            "confidence": snapshot.get("confidence") or 0.0,
            "revision_id": _revision.id,
            "revision_no": _revision.revision_no,
        }

    def node_sort_key(node_id: str) -> tuple[Any, ...]:
        node = node_data[node_id]
        return (
            0 if node_id == entity.id else 1,
            hop_by_id.get(node_id, 99),
            0 if node["kind"] == "entity" else 1,
            -float(node.get("confidence") or 0),
            str(node.get("label") or ""),
            node_id,
        )

    ordered_node_ids = sorted(node_data, key=node_sort_key)
    total_nodes = len(ordered_node_ids)
    resolved_page_size = max(1, min(100, int(page_size or GRAPH_DEFAULT_PAGE_SIZE)))
    total_pages = (
        (total_nodes + resolved_page_size - 1) // resolved_page_size
        if total_nodes
        else 0
    )
    resolved_page = max(1, int(page or 1))
    if total_pages:
        resolved_page = min(resolved_page, total_pages)
    start = (resolved_page - 1) * resolved_page_size
    seed_ids = set(ordered_node_ids[start : start + resolved_page_size])
    rendered_ids = set(seed_ids)
    rendered_ids.add(entity.id)

    page_assertions: list[Assertion] = []
    for assertion in selected_assertions.values():
        snapshot = (
            selected_assertion_snapshots.get(assertion.id, ({}, None))[0]
            if as_of_system_time is not None
            else {}
        )
        endpoints = {
            value
            for value in (
                str(snapshot.get("subject_entity_id") or assertion.subject_entity_id),
                str(
                    snapshot.get("object_entity_id") or assertion.object_entity_id or ""
                ),
                str(snapshot.get("event_id") or assertion.event_id or ""),
            )
            if value
        }
        if endpoints.intersection(seed_ids):
            page_assertions.append(assertion)
            rendered_ids.update(
                endpoint for endpoint in endpoints if endpoint in node_data
            )

    assertion_revisions = _latest_revisions_by_target(
        db,
        space_id=space_id,
        target_type="assertion",
        target_ids=selected_assertions,
    )
    assertion_evidence = _assertion_evidence_ids(
        db,
        selected_assertions,
    )
    assertion_roles = _assertion_roles_by_id(
        db,
        selected_assertions,
    )
    assertion_title_cache = _assertion_serialization_cache(
        db,
        page_assertions,
    )
    assertion_titles = {
        assertion.id: _assertion_title(
            db,
            assertion,
            cache=assertion_title_cache,
        )
        for assertion in page_assertions
    }
    predicate_by_id = _predicates_by_id(
        db,
        [
            *(item.predicate_id for item in selected_assertions.values()),
            *(
                str(snapshot.get("predicate_id") or "")
                for snapshot, _revision in selected_assertion_snapshots.values()
                if snapshot.get("predicate_id")
            ),
        ],
    )
    graph_edges: list[dict[str, Any]] = []
    for assertion in page_assertions:
        snapshot, snapshot_revision = (
            selected_assertion_snapshots.get(assertion.id, ({}, None))
            if as_of_system_time is not None
            else ({}, None)
        )
        revision = snapshot_revision or assertion_revisions.get(assertion.id)
        predicate_id = str(snapshot.get("predicate_id") or assertion.predicate_id)
        predicate = predicate_by_id.get(predicate_id)
        subject_id = str(
            snapshot.get("subject_entity_id") or assertion.subject_entity_id
        )
        object_id = str(
            snapshot.get("object_entity_id") or assertion.object_entity_id or ""
        )
        event_id = str(snapshot.get("event_id") or assertion.event_id or "")
        target = object_id or event_id or None
        if subject_id not in rendered_ids or (target and target not in rendered_ids):
            continue
        occurred_at = (
            snapshot.get("occurred_at") if snapshot else _dt(assertion.occurred_at)
        )
        valid_from = (
            snapshot.get("valid_from") if snapshot else _dt(assertion.valid_from)
        )
        valid_to = snapshot.get("valid_to") if snapshot else _dt(assertion.valid_to)
        status = snapshot.get("status") if snapshot else assertion.status
        validity_state = (
            snapshot.get("validity_state") or "unknown"
            if snapshot
            else assertion.validity_state
        )
        time_precision = (
            snapshot.get("time_precision") or "unknown"
            if snapshot
            else assertion.time_precision
        )
        source_stance = (
            snapshot.get("source_stance") if snapshot else assertion.source_stance
        )
        fact_key = snapshot.get("fact_key") if snapshot else assertion.fact_key
        assertion_key = (
            snapshot.get("assertion_key") if snapshot else assertion.assertion_key
        )
        roles = (
            snapshot.get("roles") or []
            if snapshot
            else assertion_roles.get(assertion.id, [])
        )
        support_count = (
            snapshot.get("support_count") if snapshot else assertion.support_count
        )
        contradict_count = (
            snapshot.get("contradict_count") if snapshot else assertion.contradict_count
        )
        evidence_ids = (
            snapshot.get("evidence_ids") or []
            if snapshot
            else assertion_evidence.get(assertion.id, [])
        )
        modality = snapshot.get("modality") if snapshot else assertion.modality
        confidence = snapshot.get("confidence") if snapshot else assertion.confidence
        confidence = float(confidence or 0.0)
        graph_edges.append(
            {
                "id": assertion.id,
                "source": subject_id,
                "target": target,
                "label": predicate.canonical_name if predicate else "",
                "predicate_id": predicate_id,
                "assertion_id": assertion.id,
                "event_id": event_id or None,
                "kind": (
                    "event"
                    if event_id and not object_id
                    else "inferred"
                    if confidence < 0.85
                    else "direct"
                ),
                "occurred_at": occurred_at,
                "valid_from": valid_from,
                "valid_to": valid_to,
                "validity_state": validity_state,
                "time_precision": time_precision,
                "asserted_at": (
                    _dt(revision.asserted_at)
                    if revision and snapshot
                    else _dt(assertion.asserted_at)
                ),
                "superseded_at": (
                    _dt(revision.superseded_at)
                    if revision and snapshot
                    else _dt(assertion.superseded_at)
                ),
                "revision_no": (
                    revision.revision_no
                    if revision and snapshot
                    else assertion.revision_no
                ),
                "revision_id": revision.id if revision else "",
                "change_type": revision.change_type if revision else "",
                "changed_fields": revision.changed_fields if revision else [],
                "report_version_id": assertion.report_version_id,
                "evidence_ids": evidence_ids,
                "fact_key": fact_key,
                "assertion_key": assertion_key,
                "source_stance": source_stance,
                "speaker_entity_id": (
                    snapshot.get("speaker_entity_id")
                    if snapshot
                    else assertion.speaker_entity_id
                ),
                "support_count": support_count,
                "contradict_count": contradict_count,
                "roles": roles,
                "modality": modality,
                "confidence": confidence,
                "status": status,
            }
        )
        if object_id and event_id and event_id in rendered_ids:
            graph_edges.append(
                {
                    "id": f"{assertion.id}:event-context:{assertion.event_id}",
                    "source": subject_id,
                    "target": event_id,
                    "label": "关联事件",
                    "predicate_id": predicate_id,
                    "assertion_id": assertion.id,
                    "event_id": event_id,
                    "kind": "event",
                    "occurred_at": occurred_at,
                    "valid_from": valid_from,
                    "valid_to": valid_to,
                    "validity_state": validity_state,
                    "time_precision": time_precision,
                    "asserted_at": (
                        _dt(revision.asserted_at)
                        if revision and snapshot
                        else _dt(assertion.asserted_at)
                    ),
                    "superseded_at": (
                        _dt(revision.superseded_at)
                        if revision and snapshot
                        else _dt(assertion.superseded_at)
                    ),
                    "revision_no": (
                        revision.revision_no
                        if revision and snapshot
                        else assertion.revision_no
                    ),
                    "revision_id": revision.id if revision else "",
                    "change_type": revision.change_type if revision else "",
                    "changed_fields": revision.changed_fields if revision else [],
                    "report_version_id": assertion.report_version_id,
                    "evidence_ids": evidence_ids,
                    "fact_key": fact_key,
                    "assertion_key": assertion_key,
                    "source_stance": source_stance,
                    "speaker_entity_id": (
                        snapshot.get("speaker_entity_id")
                        if snapshot
                        else assertion.speaker_entity_id
                    ),
                    "support_count": support_count,
                    "contradict_count": contradict_count,
                    "roles": roles,
                    "modality": modality,
                    "confidence": confidence,
                    "status": status,
                    "assertion_ids": [assertion.id],
                }
            )
    event_revisions = _latest_revisions_by_target(
        db,
        space_id=space_id,
        target_type="event",
        target_ids=context_only_event_ids,
    )
    event_evidence = _event_evidence_ids(db, context_only_event_ids)
    for event_id in context_only_event_ids:
        event = event_by_id.get(event_id)
        if event is None:
            continue
        if event_id in seed_ids:
            rendered_ids.update(
                value
                for value in [
                    event.location_entity_id,
                    *(event.participant_entity_ids or []),
                ]
                if value and value in node_data
            )
        if event_id not in rendered_ids:
            continue
        revision = event_revisions.get(event_id)
        linked_ids = [
            value
            for value in [
                event.location_entity_id,
                *(event.participant_entity_ids or []),
            ]
            if value and value in rendered_ids
        ]
        for linked_id in dict.fromkeys(linked_ids):
            graph_edges.append(
                {
                    "id": f"{linked_id}:event-context:{event_id}",
                    "source": linked_id,
                    "target": event_id,
                    "label": (
                        "事件地点"
                        if linked_id == event.location_entity_id
                        else "参与事件"
                    ),
                    "predicate_id": "",
                    "assertion_id": "",
                    "event_id": event_id,
                    "kind": "event",
                    "occurred_at": _dt(event.time_start),
                    "valid_from": _dt(event.time_start),
                    "valid_to": _dt(event.time_end),
                    "validity_state": event.validity_state,
                    "time_precision": event.time_precision,
                    "asserted_at": _dt(event.asserted_at),
                    "superseded_at": _dt(event.superseded_at),
                    "revision_no": event.revision_no,
                    "change_type": revision.change_type if revision else "",
                    "changed_fields": revision.changed_fields if revision else [],
                    "evidence_ids": event_evidence.get(event_id, []),
                    "modality": "actual",
                    "confidence": event.confidence,
                    "status": event.review_status,
                    "support_count": 1,
                    "assertion_ids": [],
                }
            )
    graph_edges = _aggregate_semantic_edges(graph_edges)

    evidence_edges: list[dict[str, Any]] = []
    if mode == "evidence" and evidence_depth != "summary":
        graph_edges = []
        evidence_ids: set[str] = set()
        for assertion in page_assertions:
            assertion_node_id = f"assertion:{assertion.id}"
            snapshot, snapshot_revision = (
                selected_assertion_snapshots.get(assertion.id, ({}, None))
                if as_of_system_time is not None
                else ({}, None)
            )
            assertion_revision = snapshot_revision or assertion_revisions.get(
                assertion.id
            )
            node_status = snapshot.get("status") if snapshot else assertion.status
            node_confidence = float(
                (snapshot.get("confidence") if snapshot else assertion.confidence)
                or 0.0
            )
            node_title = (
                _assertion_snapshot_title(
                    db,
                    snapshot,
                    entities=entity_by_id,
                    predicates=predicate_by_id,
                )
                if snapshot
                else assertion_titles.get(assertion.id, "")
            )
            node_data[assertion_node_id] = {
                "id": assertion_node_id,
                "kind": "assertion",
                "label": node_title,
                "entity_type": "Assertion",
                "status": node_status,
                "confidence": node_confidence,
                "revision_id": (assertion_revision.id if assertion_revision else ""),
                "revision_no": (
                    assertion_revision.revision_no
                    if assertion_revision
                    else assertion.revision_no
                ),
            }
            rendered_ids.add(assertion_node_id)
            evidence_edges.extend(
                [
                    {
                        "id": f"{assertion.subject_entity_id}:subject:{assertion.id}",
                        "source": assertion.subject_entity_id,
                        "target": assertion_node_id,
                        "label": "SUBJECT",
                        "predicate_id": assertion.predicate_id,
                        "assertion_id": assertion.id,
                        "event_id": assertion.event_id,
                        "kind": "direct",
                        "occurred_at": None,
                        "valid_from": None,
                        "valid_to": None,
                        "modality": assertion.modality,
                        "confidence": assertion.confidence,
                        "status": assertion.status,
                        "support_count": 1,
                        "assertion_ids": [assertion.id],
                    },
                    {
                        "id": f"{assertion.id}:object:{assertion.object_entity_id or assertion.event_id}",
                        "source": assertion_node_id,
                        "target": assertion.object_entity_id or assertion.event_id,
                        "label": (
                            "OBJECT"
                            if assertion.object_entity_id
                            else "REFERS_TO_EVENT"
                        ),
                        "predicate_id": assertion.predicate_id,
                        "assertion_id": assertion.id,
                        "event_id": assertion.event_id,
                        "kind": "event" if assertion.event_id else "direct",
                        "occurred_at": _dt(assertion.occurred_at),
                        "valid_from": _dt(assertion.valid_from),
                        "valid_to": _dt(assertion.valid_to),
                        "modality": assertion.modality,
                        "confidence": assertion.confidence,
                        "status": assertion.status,
                        "support_count": 1,
                        "assertion_ids": [assertion.id],
                    },
                ]
            )
            if assertion.object_entity_id and assertion.event_id:
                evidence_edges.append(
                    {
                        "id": f"{assertion.id}:event-context:{assertion.event_id}",
                        "source": assertion_node_id,
                        "target": assertion.event_id,
                        "label": "关联事件",
                        "predicate_id": assertion.predicate_id,
                        "assertion_id": assertion.id,
                        "event_id": assertion.event_id,
                        "kind": "event",
                        "occurred_at": _dt(assertion.occurred_at),
                        "valid_from": _dt(assertion.valid_from),
                        "valid_to": _dt(assertion.valid_to),
                        "modality": assertion.modality,
                        "confidence": assertion.confidence,
                        "status": assertion.status,
                        "support_count": 1,
                        "assertion_ids": [assertion.id],
                    }
                )
            if evidence_depth == "evidence":
                for evidence_id in assertion_evidence.get(assertion.id, []):
                    evidence_ids.add(evidence_id)
                    evidence_edges.append(
                        {
                            "id": f"{assertion.id}:evidence:{evidence_id}",
                            "source": assertion_node_id,
                            "target": evidence_id,
                            "label": "SUPPORTED_BY",
                            "predicate_id": "",
                            "assertion_id": assertion.id,
                            "event_id": None,
                            "kind": "direct",
                            "occurred_at": None,
                            "valid_from": None,
                            "valid_to": None,
                            "modality": "actual",
                            "confidence": 1.0,
                            "status": "source",
                            "support_count": 1,
                            "assertion_ids": [assertion.id],
                        }
                    )
        evidence_rows = (
            {
                item.id: item
                for item in db.scalars(
                    select(Evidence).where(Evidence.id.in_(evidence_ids))
                ).all()
            }
            if evidence_ids
            else {}
        )
        for evidence_id in evidence_ids:
            evidence = evidence_rows.get(evidence_id)
            if evidence is None:
                continue
            node_data[evidence.id] = {
                "id": evidence.id,
                "kind": "evidence",
                "label": f"证据 {len(node_data) + 1}",
                "entity_type": "Evidence",
                "status": "source",
                "confidence": 1.0,
            }
            rendered_ids.add(evidence.id)
        graph_edges = evidence_edges

    sync = sync_status(
        db,
        space_id=space_id,
        projection_version=current_projection_version(
            db,
            space_id=space_id,
            graph_id=graph_id,
        ),
    )
    page_nodes = [
        node_data[node_id]
        for node_id in ordered_node_ids
        if node_id in seed_ids and node_id in node_data
    ]
    page_nodes.extend(
        node_data[node_id]
        for node_id in ordered_node_ids
        if node_id in rendered_ids
        and node_id not in seed_ids
        and node_id in node_data
    )
    extra_node_ids = sorted(
        (
            node_id
            for node_id in rendered_ids
            if node_id not in ordered_node_ids and node_id in node_data
        ),
        key=lambda node_id: (
            0 if node_data[node_id]["kind"] == "assertion" else 1,
            str(node_data[node_id]["label"]),
            node_id,
        ),
    )
    page_nodes.extend(node_data[node_id] for node_id in extra_node_ids)
    resolved_max_nodes = max(
        1,
        min(250, int(max_nodes or GRAPH_DEFAULT_PAGE_SIZE)),
    )
    # max_nodes never removes directly related context nodes: pagination and
    # scoped limits apply to seed nodes, while every edge endpoint needed to
    # preserve this page's relationships must stay in the returned node set.
    allowed_node_ids = {node["id"] for node in page_nodes}
    final_edges = [
        edge
        for edge in graph_edges
        if edge.get("source") in allowed_node_ids
        and (not edge.get("target") or edge.get("target") in allowed_node_ids)
    ]
    context_node_ids = sorted(
        rendered_ids.difference(seed_ids),
        key=lambda node_id: (0 if node_id == entity.id else 1, node_id),
    )
    context_node_ids = [
        node_id for node_id in context_node_ids if node_id in allowed_node_ids
    ]
    return {
        "root_entity_id": entity_id,
        "query": {
            "at": _dt(at),
            "start_at": _dt(start_at),
            "end_at": _dt(end_at),
            "as_of_system_time": _dt(as_of_system_time),
            "include_history": include_history,
            "include_superseded": include_superseded,
            "perspective": (
                "system_historical" if as_of_system_time is not None else "current"
            ),
        },
        "nodes": page_nodes,
        "edges": final_edges,
        "page": resolved_page,
        "page_size": resolved_page_size,
        "total_nodes": total_nodes,
        "total_pages": total_pages,
        "has_previous": resolved_page > 1,
        "has_next": resolved_page < total_pages,
        "seed_node_ids": sorted(seed_ids),
        "context_node_ids": context_node_ids,
        "seed_node_count": len(seed_ids),
        "rendered_node_count": len(page_nodes),
        "truncated": scan_limit_hit or total_nodes > len(page_nodes),
        "scan_limit_hit": scan_limit_hit,
        "max_nodes": resolved_max_nodes,
        "mode": mode,
        "evidence_depth": evidence_depth,
        "projection": {
            "lag_seconds": sync.lag_seconds,
            "failed": sync.failed + sync.dead_letter,
            "degraded": sync.failed + sync.dead_letter > 0,
        },
    }


def graph_overview(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    graph_id: str,
    max_nodes: int = 200,
    page: int = 1,
    page_size: int | None = None,
    include_unreviewed: bool = False,
    mode: str = "canonical",
    evidence_depth: str = "summary",
    relation_types: Iterable[str] = (),
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    as_of_system_time: datetime | None = None,
    include_history: bool = False,
    include_superseded: bool = False,
    include_events: bool = True,
) -> dict[str, Any]:
    _validate_temporal_window(at, start_at, end_at)
    resolved_page = max(1, page)
    resolved_max_nodes = max(1, min(500, max_nodes))
    resolved_page_size = max(1, min(resolved_max_nodes, page_size or resolved_max_nodes))
    report_ids = _graph_report_ids(
        db,
        space_id=space_id,
        viewer=viewer,
        graph_id=graph_id,
    )
    has_manual_entities = (
        db.scalar(
            select(Entity.id)
            .where(
                Entity.space_id == space_id,
                Entity.graph_id == graph_id,
                Entity.deleted_at.is_(None),
                Entity.is_manual.is_(True),
                Entity.entity_type.notin_(NON_GRAPH_ENTITY_TYPES),
                Entity.canonical_name.notin_(GENERIC_GRAPH_ENTITY_LABELS),
            )
            .limit(1)
        )
        is not None
    )
    sync = sync_status(
        db,
        space_id=space_id,
        projection_version=current_projection_version(
            db,
            space_id=space_id,
            graph_id=graph_id,
        ),
    )
    if not report_ids and not has_manual_entities:
        return {
            "root_entity_id": "",
            "query": {
                "at": _dt(at),
                "start_at": _dt(start_at),
                "end_at": _dt(end_at),
                "as_of_system_time": _dt(as_of_system_time),
                "include_history": include_history,
                "include_superseded": include_superseded,
                "perspective": (
                    "system_historical" if as_of_system_time is not None else "current"
                ),
            },
            "nodes": [],
            "edges": [],
            "truncated": False,
            "page": resolved_page,
            "page_size": resolved_page_size,
            "total_nodes": 0,
            "total_pages": 0,
            "has_previous": False,
            "has_next": False,
            "max_nodes": resolved_max_nodes,
            "seed_node_ids": [],
            "context_node_ids": [],
            "seed_node_count": 0,
            "rendered_node_count": 0,
            "scan_limit_hit": False,
            "mode": mode,
            "evidence_depth": evidence_depth,
            "projection": {
                "lag_seconds": sync.lag_seconds,
                "failed": sync.failed + sync.dead_letter,
                "degraded": sync.failed + sync.dead_letter > 0,
            },
        }

    allowed_statuses = (
        {"published", "review", "candidate"}
        if include_unreviewed and not include_superseded
        else {"published", "review", "candidate", "withdrawn", "rejected"}
        if include_superseded
        else {"published"}
    )
    allowed_entity_statuses = (
        {"active", "candidate"} if include_unreviewed else {"active"}
    )
    entity_mentions = select(EntityMention.entity_id).where(
        EntityMention.report_id.in_(report_ids),
        EntityMention.entity_id.is_not(None),
    )
    entity_statement = select(Entity).where(
        Entity.space_id == space_id,
        Entity.graph_id == graph_id,
        Entity.deleted_at.is_(None),
        Entity.status.in_(allowed_entity_statuses),
        Entity.entity_type.notin_(NON_GRAPH_ENTITY_TYPES),
        Entity.canonical_name.notin_(GENERIC_GRAPH_ENTITY_LABELS),
        or_(Entity.id.in_(entity_mentions), Entity.is_manual.is_(True)),
    )
    if not include_unreviewed:
        entity_statement = entity_statement.where(Entity.review_status == "approved")
    entities = ordered_models(
        db,
        entity_statement,
        model=Entity,
        order_by=(
            Entity.confidence.desc(),
            Entity.updated_at.desc(),
        ),
        limit=GRAPH_OVERVIEW_ENTITY_LIMIT + 1,
    )
    entity_limit_hit = len(entities) > GRAPH_OVERVIEW_ENTITY_LIMIT
    entities = entities[:GRAPH_OVERVIEW_ENTITY_LIMIT]

    assertion_filters = [
        Assertion.space_id == space_id,
        Assertion.graph_id == graph_id,
        Assertion.deleted_at.is_(None),
        Assertion.report_version_id.in_(
            select(ReportVersion.id).where(ReportVersion.report_id.in_(report_ids))
        ),
    ]
    if as_of_system_time is None:
        assertion_filters.append(Assertion.status.in_(allowed_statuses))
    else:
        assertion_filters.append(
            Assertion.id.in_(
                _revision_target_ids_as_of(
                    db,
                    space_id=space_id,
                    target_type="assertion",
                    as_of_system_time=as_of_system_time,
                    graph_id=graph_id,
                    at=at,
                    start_at=start_at,
                    end_at=end_at,
                )
            )
        )
    if mode != "evidence" and as_of_system_time is None:
        assertion_filters.append(Assertion.confidence >= 0.72)
    if not include_history and as_of_system_time is None:
        assertion_filters.append(Assertion.superseded_at.is_(None))
    relation_type_set = set(relation_types)
    if relation_type_set:
        assertion_filters.append(
            Assertion.predicate_id.in_(
                select(Predicate.id).where(
                    Predicate.space_id == space_id,
                    Predicate.canonical_name.in_(relation_type_set),
                )
            )
        )
    if as_of_system_time is None:
        assertion_filters.extend(
            _assertion_time_clause(
                at=at,
                start_at=start_at,
                end_at=end_at,
            )
        )
    assertions = ordered_models(
        db,
        select(Assertion).where(*assertion_filters),
        model=Assertion,
        order_by=(
            Assertion.confidence.desc(),
            Assertion.created_at.desc(),
        ),
        limit=GRAPH_OVERVIEW_RELATION_LIMIT + 1,
    )
    relation_limit_hit = len(assertions) > GRAPH_OVERVIEW_RELATION_LIMIT
    assertions = assertions[:GRAPH_OVERVIEW_RELATION_LIMIT]
    assertion_snapshots = (
        _revision_snapshots_for_ids(
            db,
            space_id=space_id,
            target_type="assertion",
            target_ids=(item.id for item in assertions),
            as_of_system_time=as_of_system_time,
            graph_id=graph_id,
        )
        if as_of_system_time is not None
        else {}
    )
    endpoint_ids = {
        value
        for assertion in assertions
        for value in (
            (
                assertion_snapshots.get(assertion.id, ({}, None))[0].get(
                    "subject_entity_id"
                )
                or assertion.subject_entity_id
            ),
            (
                assertion_snapshots.get(assertion.id, ({}, None))[0].get(
                    "object_entity_id"
                )
                or assertion.object_entity_id
            ),
        )
        if value
    }
    entity_by_id = {item.id: item for item in entities}
    if endpoint_ids:
        for item in db.scalars(
            select(Entity).where(
                Entity.space_id == space_id,
                Entity.graph_id == graph_id,
                Entity.id.in_(endpoint_ids),
                Entity.deleted_at.is_(None),
            )
        ).all():
            if _graph_entity_is_visible(
                item,
                include_unreviewed=include_unreviewed,
                include_event_entities=True,
            ):
                entity_by_id[item.id] = item
    entities = list(entity_by_id.values())

    nodes_by_id: dict[str, dict[str, Any]] = {
        entity.id: {
            "id": entity.id,
            "kind": "entity",
            "label": entity.canonical_name,
            "entity_type": entity.entity_type,
            "status": entity.status,
            "confidence": entity.confidence,
            "is_manual": bool(entity.is_manual),
        }
        for entity in entities
    }
    event_ids: set[str] = set()
    for assertion in assertions:
        snapshot = (
            assertion_snapshots.get(assertion.id, ({}, None))[0]
            if as_of_system_time is not None
            else {}
        )
        event_id = str(snapshot.get("event_id") or assertion.event_id or "")
        object_id = str(
            snapshot.get("object_entity_id")
            or assertion.object_entity_id
            or ""
        )
        if (
            event_id
            and event_id not in nodes_by_id
            and (include_events or not object_id)
        ):
            event_ids.add(event_id)
    event_snapshots = (
        _revision_snapshots_for_ids(
            db,
            space_id=space_id,
            target_type="event",
            target_ids=event_ids,
            as_of_system_time=as_of_system_time,
            graph_id=graph_id,
        )
        if as_of_system_time is not None
        else {}
    )
    overview_event_revisions = _latest_revisions_by_target(
        db,
        space_id=space_id,
        target_type="event",
        target_ids=event_ids,
    )
    current_event_rows = (
        {
            item.id: item
            for item in db.scalars(
                select(ReportEvent).where(ReportEvent.id.in_(event_ids))
            ).all()
        }
        if event_ids
        else {}
    )
    for event_id in event_ids:
        if event_id in event_snapshots:
            snapshot, snapshot_revision = event_snapshots[event_id]
            nodes_by_id[event_id] = {
                "id": event_id,
                "kind": "event",
                "label": snapshot.get("title") or "",
                "entity_type": "Event",
                "status": (
                    snapshot.get("review_status") or snapshot.get("status") or ""
                ),
                "confidence": snapshot.get("confidence") or 0.0,
                "revision_id": snapshot_revision.id,
                "revision_no": snapshot_revision.revision_no,
            }
            continue
        event = current_event_rows.get(event_id)
        if event is None or event.deleted_at is not None:
            continue
        if as_of_system_time is not None:
            continue
        if not _graph_event_is_visible(
            event,
            include_unreviewed=include_unreviewed,
        ):
            continue
        nodes_by_id[event.id] = {
            "id": event.id,
            "kind": "event",
            "label": event.title,
            "entity_type": "Event",
            "status": event.review_status,
            "confidence": event.confidence,
            "revision_id": (
                overview_event_revisions[event.id].id
                if event.id in overview_event_revisions
                else ""
            ),
            "revision_no": (
                overview_event_revisions[event.id].revision_no
                if event.id in overview_event_revisions
                else event.revision_no
            ),
        }
    context_only_event_ids: set[str] = set()
    context_events = (
        ordered_models(
            db,
            select(ReportEvent).where(
                ReportEvent.space_id == space_id,
                ReportEvent.graph_id == graph_id,
                ReportEvent.deleted_at.is_(None),
                _event_entity_context_clause(nodes_by_id),
                *_event_time_clause(
                    at=at,
                    start_at=start_at,
                    end_at=end_at,
                ),
            ),
            model=ReportEvent,
            order_by=(
                ReportEvent.updated_at.desc(),
                ReportEvent.id.asc(),
            ),
            limit=GRAPH_OVERVIEW_EVENT_LIMIT + 1,
        )
        if as_of_system_time is None and include_events
        else []
    )
    context_event_limit_hit = len(context_events) > GRAPH_OVERVIEW_EVENT_LIMIT
    context_event_by_id = {
        item.id: item for item in context_events[:GRAPH_OVERVIEW_EVENT_LIMIT]
    }
    context_event_revisions = _latest_revisions_by_target(
        db,
        space_id=space_id,
        target_type="event",
        target_ids=context_event_by_id,
    )
    for event in context_events[:GRAPH_OVERVIEW_EVENT_LIMIT]:
        if event.id in nodes_by_id or not _graph_event_is_visible(
            event,
            include_unreviewed=include_unreviewed,
        ):
            continue
        linked_ids = [
            value
            for value in [
                event.location_entity_id,
                *(event.participant_entity_ids or []),
            ]
            if value and value in nodes_by_id
        ]
        if not linked_ids:
            continue
        nodes_by_id[event.id] = {
            "id": event.id,
            "kind": "event",
            "label": event.title,
            "entity_type": "Event",
            "status": event.review_status,
            "confidence": event.confidence,
            "revision_id": (
                context_event_revisions[event.id].id
                if event.id in context_event_revisions
                else ""
            ),
            "revision_no": (
                context_event_revisions[event.id].revision_no
                if event.id in context_event_revisions
                else event.revision_no
            ),
        }
        context_only_event_ids.add(event.id)

    assertion_revisions = _latest_revisions_by_target(
        db,
        space_id=space_id,
        target_type="assertion",
        target_ids=(item.id for item in assertions),
    )
    assertion_evidence = _assertion_evidence_ids(
        db,
        (item.id for item in assertions),
    )
    assertion_roles = _assertion_roles_by_id(
        db,
        (item.id for item in assertions),
    )
    predicate_by_id = _predicates_by_id(
        db,
        [
            *(item.predicate_id for item in assertions),
            *(
                str(snapshot.get("predicate_id") or "")
                for snapshot, _revision in assertion_snapshots.values()
                if snapshot.get("predicate_id")
            ),
        ],
    )
    edges: list[dict[str, Any]] = []
    selected_assertions: list[Assertion] = []
    for assertion in assertions:
        snapshot, snapshot_revision = (
            assertion_snapshots.get(assertion.id, ({}, None))
            if as_of_system_time is not None
            else ({}, None)
        )
        subject_id = str(
            snapshot.get("subject_entity_id") or assertion.subject_entity_id
        )
        object_id = str(
            snapshot.get("object_entity_id") or assertion.object_entity_id or ""
        )
        event_id = str(snapshot.get("event_id") or assertion.event_id or "")
        target = object_id or event_id or None
        if subject_id not in nodes_by_id or (target and target not in nodes_by_id):
            continue
        predicate_id = str(snapshot.get("predicate_id") or assertion.predicate_id)
        predicate = predicate_by_id.get(predicate_id)
        revision = snapshot_revision or assertion_revisions.get(assertion.id)
        occurred_at = (
            snapshot.get("occurred_at") if snapshot else _dt(assertion.occurred_at)
        )
        valid_from = (
            snapshot.get("valid_from") if snapshot else _dt(assertion.valid_from)
        )
        valid_to = snapshot.get("valid_to") if snapshot else _dt(assertion.valid_to)
        status = snapshot.get("status") if snapshot else assertion.status
        validity_state = (
            snapshot.get("validity_state") or "unknown"
            if snapshot
            else assertion.validity_state
        )
        time_precision = (
            snapshot.get("time_precision") or "unknown"
            if snapshot
            else assertion.time_precision
        )
        source_stance = (
            snapshot.get("source_stance") if snapshot else assertion.source_stance
        )
        fact_key = snapshot.get("fact_key") if snapshot else assertion.fact_key
        assertion_key = (
            snapshot.get("assertion_key") if snapshot else assertion.assertion_key
        )
        roles = (
            snapshot.get("roles") or []
            if snapshot
            else assertion_roles.get(assertion.id, [])
        )
        support_count = (
            snapshot.get("support_count") if snapshot else assertion.support_count
        )
        contradict_count = (
            snapshot.get("contradict_count") if snapshot else assertion.contradict_count
        )
        evidence_ids = (
            snapshot.get("evidence_ids") or []
            if snapshot
            else assertion_evidence.get(assertion.id, [])
        )
        modality = snapshot.get("modality") if snapshot else assertion.modality
        confidence = float(
            (snapshot.get("confidence") if snapshot else assertion.confidence) or 0.0
        )
        selected_assertions.append(assertion)
        edges.append(
            {
                "id": assertion.id,
                "source": subject_id,
                "target": target,
                "label": predicate.canonical_name if predicate else "",
                "predicate_id": predicate_id,
                "assertion_id": assertion.id,
                "event_id": event_id or None,
                "kind": (
                    "event"
                    if event_id and not object_id
                    else "inferred"
                    if confidence < 0.85
                    else "direct"
                ),
                "occurred_at": occurred_at,
                "valid_from": valid_from,
                "valid_to": valid_to,
                "validity_state": validity_state,
                "time_precision": time_precision,
                "asserted_at": (
                    _dt(revision.asserted_at)
                    if revision and snapshot
                    else _dt(assertion.asserted_at)
                ),
                "superseded_at": (
                    _dt(revision.superseded_at)
                    if revision and snapshot
                    else _dt(assertion.superseded_at)
                ),
                "revision_no": (
                    revision.revision_no
                    if revision and snapshot
                    else assertion.revision_no
                ),
                "revision_id": revision.id if revision else "",
                "change_type": revision.change_type if revision else "",
                "changed_fields": revision.changed_fields if revision else [],
                "report_version_id": assertion.report_version_id,
                "evidence_ids": evidence_ids,
                "fact_key": fact_key,
                "assertion_key": assertion_key,
                "source_stance": source_stance,
                "speaker_entity_id": (
                    snapshot.get("speaker_entity_id")
                    if snapshot
                    else assertion.speaker_entity_id
                ),
                "support_count": support_count,
                "contradict_count": contradict_count,
                "roles": roles,
                "modality": modality,
                "confidence": confidence,
                "status": status,
            }
        )
        if object_id and event_id and event_id in nodes_by_id:
            edges.append(
                {
                    "id": f"{assertion.id}:event-context:{assertion.event_id}",
                    "source": subject_id,
                    "target": event_id,
                    "label": "关联事件",
                    "predicate_id": predicate_id,
                    "assertion_id": assertion.id,
                    "event_id": event_id,
                    "kind": "event",
                    "occurred_at": occurred_at,
                    "valid_from": valid_from,
                    "valid_to": valid_to,
                    "validity_state": validity_state,
                    "time_precision": time_precision,
                    "asserted_at": (
                        _dt(revision.asserted_at)
                        if revision and snapshot
                        else _dt(assertion.asserted_at)
                    ),
                    "superseded_at": (
                        _dt(revision.superseded_at)
                        if revision and snapshot
                        else _dt(assertion.superseded_at)
                    ),
                    "revision_no": (
                        revision.revision_no
                        if revision and snapshot
                        else assertion.revision_no
                    ),
                    "revision_id": revision.id if revision else "",
                    "change_type": revision.change_type if revision else "",
                    "changed_fields": revision.changed_fields if revision else [],
                    "report_version_id": assertion.report_version_id,
                    "evidence_ids": evidence_ids,
                    "fact_key": fact_key,
                    "assertion_key": assertion_key,
                    "source_stance": source_stance,
                    "speaker_entity_id": (
                        snapshot.get("speaker_entity_id")
                        if snapshot
                        else assertion.speaker_entity_id
                    ),
                    "support_count": support_count,
                    "contradict_count": contradict_count,
                    "roles": roles,
                    "modality": modality,
                    "confidence": confidence,
                    "status": status,
                    "assertion_ids": [assertion.id],
                }
            )
    event_revisions = _latest_revisions_by_target(
        db,
        space_id=space_id,
        target_type="event",
        target_ids=context_only_event_ids,
    )
    event_evidence = _event_evidence_ids(db, context_only_event_ids)
    for event_id in context_only_event_ids:
        event = context_event_by_id.get(event_id)
        if event is None:
            continue
        linked_ids = [
            value
            for value in [
                event.location_entity_id,
                *(event.participant_entity_ids or []),
            ]
            if value and value in nodes_by_id
        ]
        revision = event_revisions.get(event_id)
        for linked_id in dict.fromkeys(linked_ids):
            edges.append(
                {
                    "id": f"{linked_id}:event-context:{event_id}",
                    "source": linked_id,
                    "target": event_id,
                    "label": (
                        "事件地点"
                        if linked_id == event.location_entity_id
                        else "参与事件"
                    ),
                    "predicate_id": "",
                    "assertion_id": "",
                    "event_id": event_id,
                    "kind": "event",
                    "occurred_at": _dt(event.time_start),
                    "valid_from": _dt(event.time_start),
                    "valid_to": _dt(event.time_end),
                    "validity_state": event.validity_state,
                    "time_precision": event.time_precision,
                    "asserted_at": _dt(event.asserted_at),
                    "superseded_at": _dt(event.superseded_at),
                    "revision_no": event.revision_no,
                    "change_type": revision.change_type if revision else "",
                    "changed_fields": revision.changed_fields if revision else [],
                    "evidence_ids": event_evidence.get(event_id, []),
                    "modality": "actual",
                    "confidence": event.confidence,
                    "status": event.review_status,
                    "support_count": 1,
                    "assertion_ids": [],
                }
            )

    if mode == "evidence" and evidence_depth != "summary":
        edges = []
        assertion_evidence_map = _assertion_evidence_ids(
            db,
            (item.id for item in selected_assertions),
        )
        evidence_ids = (
            {
                evidence_id
                for values in assertion_evidence_map.values()
                for evidence_id in values
            }
            if evidence_depth == "evidence"
            else set()
        )
        evidence_rows = (
            {
                item.id: item
                for item in db.scalars(
                    select(Evidence).where(Evidence.id.in_(evidence_ids))
                ).all()
            }
            if evidence_ids
            else {}
        )
        chunk_ids = {item.chunk_id for item in evidence_rows.values() if item.chunk_id}
        chunks_by_id = (
            {
                item.id: item
                for item in db.scalars(
                    select(ReportChunk).where(ReportChunk.id.in_(chunk_ids))
                ).all()
            }
            if chunk_ids
            else {}
        )
        report_ids = {
            item.report_id for item in evidence_rows.values() if item.report_id
        }
        report_cache = (
            {
                item.id: item
                for item in db.scalars(
                    select(Report).where(Report.id.in_(report_ids))
                ).all()
            }
            if report_ids
            else {}
        )
        for evidence_id in evidence_ids:
            evidence = evidence_rows.get(evidence_id)
            if evidence is None:
                continue
            chunk = chunks_by_id.get(evidence.chunk_id)
            report = report_cache.get(evidence.report_id)
            nodes_by_id[evidence.id] = {
                "id": evidence.id,
                "kind": "evidence",
                "label": evidence.quote[:80],
                "entity_type": "Evidence",
                "status": "source",
                "confidence": 1.0,
            }
            if chunk is not None:
                nodes_by_id[chunk.id] = {
                    "id": chunk.id,
                    "kind": "report_chunk",
                    "label": f"Chunk {chunk.chunk_index}",
                    "entity_type": "ReportChunk",
                    "status": "source",
                    "confidence": 1.0,
                }
                edges.append(
                    {
                        "id": f"{chunk.id}:evidence:{evidence.id}",
                        "source": chunk.id,
                        "target": evidence.id,
                        "label": "EVIDENCE_FOR",
                        "predicate_id": "",
                        "assertion_id": "",
                        "event_id": None,
                        "kind": "direct",
                        "occurred_at": None,
                        "valid_from": None,
                        "valid_to": None,
                        "modality": "actual",
                        "confidence": 1.0,
                        "status": "source",
                    }
                )
            if report is not None and chunk is not None:
                nodes_by_id[report.id] = {
                    "id": report.id,
                    "kind": "report",
                    "label": report.title,
                    "entity_type": "Report",
                    "status": report.parse_status,
                    "confidence": 1.0,
                }
                edges.append(
                    {
                        "id": f"{report.id}:contains:{chunk.id}",
                        "source": report.id,
                        "target": chunk.id,
                        "label": "CONTAINS",
                        "predicate_id": "",
                        "assertion_id": "",
                        "event_id": None,
                        "kind": "direct",
                        "occurred_at": None,
                        "valid_from": None,
                        "valid_to": None,
                        "modality": "actual",
                        "confidence": 1.0,
                        "status": "source",
                    }
                )
        evidence_assertion_cache = _assertion_serialization_cache(
            db,
            selected_assertions,
        )
        evidence_assertion_titles = {
            assertion.id: _assertion_title(
                db,
                assertion,
                cache=evidence_assertion_cache,
            )
            for assertion in selected_assertions
        }
        for assertion in selected_assertions:
            snapshot, snapshot_revision = (
                assertion_snapshots.get(assertion.id, ({}, None))
                if as_of_system_time is not None
                else ({}, None)
            )
            assertion_revision = snapshot_revision or assertion_revisions.get(
                assertion.id
            )
            assertion_title = (
                _assertion_snapshot_title(
                    db,
                    snapshot,
                    entities=entity_by_id,
                    predicates=predicate_by_id,
                )
                if snapshot
                else evidence_assertion_titles.get(assertion.id, "")
            )
            nodes_by_id[assertion.id] = {
                "id": assertion.id,
                "kind": "assertion",
                "label": assertion_title,
                "entity_type": "Assertion",
                "status": (snapshot.get("status") if snapshot else assertion.status),
                "confidence": (
                    snapshot.get("confidence") if snapshot else assertion.confidence
                ),
                "revision_id": (assertion_revision.id if assertion_revision else ""),
                "revision_no": (
                    assertion_revision.revision_no
                    if assertion_revision
                    else assertion.revision_no
                ),
            }
            edges.extend(
                [
                    {
                        "id": f"{assertion.subject_entity_id}:subject:{assertion.id}",
                        "source": assertion.subject_entity_id,
                        "target": assertion.id,
                        "label": "SUBJECT",
                        "predicate_id": assertion.predicate_id,
                        "assertion_id": assertion.id,
                        "event_id": assertion.event_id,
                        "kind": "direct",
                        "occurred_at": None,
                        "valid_from": None,
                        "valid_to": None,
                        "modality": assertion.modality,
                        "confidence": assertion.confidence,
                        "status": assertion.status,
                    },
                    {
                        "id": f"{assertion.id}:object:{assertion.object_entity_id or assertion.event_id}",
                        "source": assertion.id,
                        "target": assertion.object_entity_id or assertion.event_id,
                        "label": (
                            "OBJECT"
                            if assertion.object_entity_id
                            else "REFERS_TO_EVENT"
                        ),
                        "predicate_id": assertion.predicate_id,
                        "assertion_id": assertion.id,
                        "event_id": assertion.event_id,
                        "kind": "event" if assertion.event_id else "direct",
                        "occurred_at": _dt(assertion.occurred_at),
                        "valid_from": _dt(assertion.valid_from),
                        "valid_to": _dt(assertion.valid_to),
                        "modality": assertion.modality,
                        "confidence": assertion.confidence,
                        "status": assertion.status,
                    },
                ]
            )
            if (
                assertion.object_entity_id
                and assertion.event_id
                and assertion.event_id in nodes_by_id
            ):
                edges.append(
                    {
                        "id": f"{assertion.id}:event-context:{assertion.event_id}",
                        "source": assertion.id,
                        "target": assertion.event_id,
                        "label": "关联事件",
                        "predicate_id": assertion.predicate_id,
                        "assertion_id": assertion.id,
                        "event_id": assertion.event_id,
                        "kind": "event",
                        "occurred_at": _dt(assertion.occurred_at),
                        "valid_from": _dt(assertion.valid_from),
                        "valid_to": _dt(assertion.valid_to),
                        "modality": assertion.modality,
                        "confidence": assertion.confidence,
                        "status": assertion.status,
                        "support_count": 1,
                        "assertion_ids": [assertion.id],
                    }
                )
            if evidence_depth == "evidence":
                for evidence_id in assertion_evidence_map.get(
                    assertion.id,
                    [],
                ):
                    edges.append(
                        {
                            "id": f"{assertion.id}:evidence:{evidence_id}",
                            "source": assertion.id,
                            "target": evidence_id,
                            "label": "SUPPORTED_BY",
                            "predicate_id": "",
                            "assertion_id": assertion.id,
                            "event_id": None,
                            "kind": "direct",
                            "occurred_at": None,
                            "valid_from": None,
                            "valid_to": None,
                            "modality": "actual",
                            "confidence": 1.0,
                            "status": "source",
                            "support_count": 1,
                            "assertion_ids": [assertion.id],
                        }
                    )

    if mode == "canonical" or evidence_depth == "summary":
        edges = _aggregate_semantic_edges(edges)

    ordered_nodes = sorted(
        nodes_by_id.values(),
        key=lambda node: (
            1 if node["kind"] == "event" else 0,
            -float(node["confidence"] or 0),
            str(node["id"]),
        ),
    )
    semantic_node_ids = [
        node["id"] for node in ordered_nodes if node["kind"] in {"entity", "event"}
    ]
    total_nodes = len(semantic_node_ids)
    total_pages = (
        (total_nodes + resolved_page_size - 1) // resolved_page_size
        if total_nodes
        else 0
    )
    offset = (resolved_page - 1) * resolved_page_size
    seed_ids = set(semantic_node_ids[offset : offset + resolved_page_size])
    rendered_ids = set(seed_ids)
    node_kinds = {node["id"]: node["kind"] for node in ordered_nodes}
    adjacency: dict[str, list[str]] = {}
    for edge in edges:
        source = edge["source"]
        target = edge["target"]
        if target:
            adjacency.setdefault(source, []).append(target)
            adjacency.setdefault(target, []).append(source)
    frontier = set(seed_ids)
    while frontier:
        next_frontier: set[str] = set()
        for node_id in frontier:
            for linked_id in adjacency.get(node_id, []):
                if linked_id in rendered_ids:
                    continue
                rendered_ids.add(linked_id)
                if node_kinds.get(linked_id) not in {"entity", "event"}:
                    next_frontier.add(linked_id)
        frontier = next_frontier
    seed_nodes = [node for node in ordered_nodes if node["id"] in seed_ids]
    context_nodes = [
        node
        for node in ordered_nodes
        if node["id"] in rendered_ids and node["id"] not in seed_ids
    ]
    # Keep every directly related context node. Pagination limits seed nodes;
    # trimming context here would remove real relations from a page.
    nodes = [*seed_nodes, *context_nodes]
    allowed_ids = rendered_ids
    edges = [
        edge
        for edge in edges
        if edge["source"] in allowed_ids
        and (not edge["target"] or edge["target"] in allowed_ids)
    ]
    final_node_ids = {node["id"] for node in nodes}
    edges = [
        edge
        for edge in edges
        if edge["source"] in final_node_ids
        and (not edge["target"] or edge["target"] in final_node_ids)
    ]
    context_node_ids = sorted(final_node_ids.difference(seed_ids))
    return {
        "root_entity_id": "",
        "query": {
            "at": _dt(at),
            "start_at": _dt(start_at),
            "end_at": _dt(end_at),
            "as_of_system_time": _dt(as_of_system_time),
            "include_history": include_history,
            "include_superseded": include_superseded,
            "perspective": (
                "system_historical" if as_of_system_time is not None else "current"
            ),
        },
        "nodes": nodes,
        "edges": edges,
        "truncated": (
            entity_limit_hit
            or relation_limit_hit
            or context_event_limit_hit
            or total_nodes > len(nodes)
        ),
        "page": resolved_page,
        "page_size": resolved_page_size,
        "total_nodes": total_nodes,
        "total_pages": total_pages,
        "has_previous": resolved_page > 1,
        "has_next": resolved_page < total_pages,
        "seed_node_ids": sorted(seed_ids),
        "context_node_ids": context_node_ids,
        "seed_node_count": len(seed_ids),
        "rendered_node_count": len(nodes),
        "scan_limit_hit": (
            entity_limit_hit or relation_limit_hit or context_event_limit_hit
        ),
        "max_nodes": resolved_max_nodes,
        "limits": {
            "entities": GRAPH_OVERVIEW_ENTITY_LIMIT,
            "relations": GRAPH_OVERVIEW_RELATION_LIMIT,
            "events": GRAPH_OVERVIEW_EVENT_LIMIT,
        },
        "mode": mode,
        "evidence_depth": evidence_depth,
        "projection": {
            "lag_seconds": sync.lag_seconds,
            "failed": sync.failed + sync.dead_letter,
            "degraded": sync.failed + sync.dead_letter > 0,
        },
    }


def _entity_candidate_evidence(
    *,
    source: Entity,
    candidate: Entity | None,
    item: EntityResolutionCandidate,
    candidate_margin: float,
) -> dict[str, Any]:
    evidence = dict(item.evidence_json or {})
    policy = dict(evidence.get("policy") or {})
    checks = policy.get("checks")
    if not isinstance(checks, list):
        checks = [
            {
                "code": "same_type",
                "label": "实体主类型",
                "status": "passed",
                "passed": True,
                "message": "候选仅从同主类型实体中召回",
            },
            *identity_checks(
                incoming_attributes=source.attributes_json or {},
                existing_attributes=(
                    candidate.attributes_json if candidate is not None else {}
                ),
                entity_type=source.entity_type,
            ),
        ]
    blockers = policy.get("candidate_blockers")
    if not isinstance(blockers, list):
        blockers = conflict_messages(checks)
    policy.update(
        {
            "version": policy.get("version") or REVIEW_POLICY_VERSION,
            "mode": policy.get("mode") or "candidate_ranking",
            "thresholds": policy.get("thresholds") or thresholds_for("entity"),
            "candidate_margin": policy.get(
                "candidate_margin",
                candidate_margin,
            ),
            "candidate_blockers": blockers,
            "checks": checks,
            "score_breakdown": policy.get("score_breakdown")
            or {
                "lexical": item.lexical_score,
                "bm25": item.bm25_score,
                "character_hash_vector": item.vector_score,
                "phonetic": item.rule_score,
                "model": item.model_score,
                "combined": item.total_score,
            },
        }
    )
    evidence["policy"] = policy
    return evidence


def list_entity_alignments(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    graph_id: str,
    page: int,
    page_size: int,
) -> dict[str, Any]:
    visible = _graph_report_ids(
        db,
        space_id=space_id,
        viewer=viewer,
        graph_id=graph_id,
    )
    filters = [
        Entity.space_id == space_id,
        Entity.graph_id == graph_id,
        Entity.deleted_at.is_(None),
        Entity.review_status == "pending",
        Entity.status == "review",
        Entity.id.in_(
            select(EntityResolutionCandidate.source_entity_id).where(
                EntityResolutionCandidate.space_id == space_id,
                EntityResolutionCandidate.graph_id == graph_id,
                EntityResolutionCandidate.source_entity_id == Entity.id,
                EntityResolutionCandidate.candidate_entity_id != Entity.id,
                EntityResolutionCandidate.total_score >= MEDIUM_THRESHOLD,
            )
        ),
    ]
    if visible is not None:
        filters.append(
            Entity.id.in_(
                select(EntityMention.entity_id).where(
                    EntityMention.report_id.in_(visible),
                    EntityMention.entity_id.is_not(None),
                )
            )
        )
    total = db.scalar(select(func.count(Entity.id)).where(*filters)) or 0
    sources = ordered_models(
        db,
        select(Entity).where(*filters),
        model=Entity,
        order_by=(
            Entity.created_at.desc(),
            Entity.id.desc(),
        ),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    entries: list[dict[str, Any]] = []
    for source in sources:
        candidates = ordered_models(
            db,
            select(EntityResolutionCandidate).where(
                    EntityResolutionCandidate.space_id == space_id,
                    EntityResolutionCandidate.graph_id == graph_id,
                    EntityResolutionCandidate.source_entity_id == source.id,
                    EntityResolutionCandidate.candidate_entity_id != source.id,
                    EntityResolutionCandidate.total_score >= MEDIUM_THRESHOLD,
            ),
            model=EntityResolutionCandidate,
            order_by=(
                EntityResolutionCandidate.rank.asc(),
                EntityResolutionCandidate.total_score.desc(),
            ),
        )
        decision_rows = ordered_models(
            db,
            select(EntityResolutionDecision).where(
                EntityResolutionDecision.space_id == space_id,
                EntityResolutionDecision.graph_id == graph_id,
                EntityResolutionDecision.source_entity_id == source.id,
                or_(
                    EntityResolutionDecision.selected_entity_id.is_(None),
                    EntityResolutionDecision.selected_entity_id != source.id,
                ),
            ),
            model=EntityResolutionDecision,
            order_by=(EntityResolutionDecision.created_at.desc(),),
            limit=1,
        )
        decision = decision_rows[0] if decision_rows else None
        candidate_margin = (
            max(0.0, candidates[0].total_score - candidates[1].total_score)
            if len(candidates) > 1
            else 1.0
            if candidates
            else 0.0
        )
        entries.append(
            {
                "source_entity": {
                    "id": source.id,
                    "name": source.canonical_name,
                    "entity_type": source.entity_type,
                    "status": source.status,
                    "confidence": source.confidence,
                },
                "decision": (
                    {
                        "id": decision.id,
                        "selected_entity_id": decision.selected_entity_id,
                        "decision": decision.decision,
                        "confidence": decision.confidence,
                        "rationale": decision.rationale,
                        "review_status": decision.review_status,
                    }
                    if decision is not None
                    else None
                ),
                "candidates": [
                    {
                        "id": item.id,
                        "candidate_entity_id": item.candidate_entity_id,
                        "candidate_name": (
                            candidate_entity.canonical_name if candidate_entity else ""
                        ),
                        "candidate_type": (
                            candidate_entity.entity_type if candidate_entity else ""
                        ),
                        "rank": item.rank,
                        "recall_source": item.recall_source,
                        "rule_score": item.rule_score,
                        "lexical_score": item.lexical_score,
                        "bm25_score": item.bm25_score,
                        "vector_score": item.vector_score,
                        "model_score": item.model_score,
                        "total_score": item.total_score,
                        "evidence": _entity_candidate_evidence(
                            source=source,
                            candidate=candidate_entity,
                            item=item,
                            candidate_margin=candidate_margin,
                        ),
                    }
                    for item in candidates
                    for candidate_entity in [db.get(Entity, item.candidate_entity_id)]
                ],
            }
        )
    return _page_result(
        entries,
        page=page,
        page_size=page_size,
        total=int(total),
    )


def decide_entity_alignment(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    viewer: Viewer,
    payload: EntityAlignmentDecisionRequest,
    reject_hard_conflict: bool = False,
) -> dict[str, Any]:
    source = db.scalar(
        select(Entity).where(Entity.id == payload.source_entity_id).with_for_update()
    )
    candidate = db.get(Entity, payload.candidate_entity_id)
    if source is not None and candidate is not None and source.id == candidate.id:
        raise ValueError("实体对齐候选不能指向实体自身")
    if (
        source is None
        or candidate is None
        or source.space_id != space_id
        or candidate.space_id != space_id
        or source.graph_id != graph_id
        or candidate.graph_id != graph_id
    ):
        raise LookupError("实体对齐候选不存在")
    if (
        source.review_status != "pending"
        or source.status not in {"review", "candidate"}
        or source.redirect_to_id
    ):
        raise ValueError("该实体对齐任务已处理")
    relation = db.scalar(
        select(EntityResolutionCandidate).where(
            EntityResolutionCandidate.space_id == space_id,
            EntityResolutionCandidate.graph_id == graph_id,
            EntityResolutionCandidate.source_entity_id == source.id,
            EntityResolutionCandidate.candidate_entity_id == candidate.id,
        )
    )
    if relation is None:
        raise LookupError("实体对齐候选不存在")
    policy = (relation.evidence_json or {}).get("policy") or {}
    blockers = [
        str(item)
        for item in (policy.get("candidate_blockers") or policy.get("blockers") or [])
        if item
    ]
    if payload.decision == "approve" and reject_hard_conflict and blockers:
        raise ValueError(
            "该候选命中硬冲突，不能批量确认，请逐项人工核对：" + "；".join(blockers)
        )
    report = _find_report_for_target(
        db,
        target_type="entity",
        target_id=source.id,
    )
    if not can_review_report(db, report, viewer):
        raise PermissionError("无权审核实体对齐候选")
    if payload.decision == "approve":
        merged = merge_entities(
            db,
            space_id=space_id,
            graph_id=graph_id,
            viewer=viewer,
            payload=EntityMergeRequest(
                source_entity_id=source.id,
                target_entity_id=candidate.id,
                reason=payload.reason or "人工确认实体对齐候选",
                redirection_alias=source.canonical_name,
            ),
        )
        decision_rows = ordered_models(
            db,
            select(EntityResolutionDecision).where(
                EntityResolutionDecision.source_entity_id == source.id,
                EntityResolutionDecision.selected_entity_id == candidate.id,
            ),
            model=EntityResolutionDecision,
            order_by=(EntityResolutionDecision.created_at.desc(),),
            limit=1,
        )
        decision = decision_rows[0] if decision_rows else None
        if decision is None:
            decision = EntityResolutionDecision(
                space_id=space_id,
                graph_id=graph_id,
                source_entity_id=source.id,
                selected_entity_id=candidate.id,
                decision="manual_merge",
                confidence=source.confidence,
                automatic=False,
                rationale=payload.reason,
            )
            db.add(decision)
        decision.decision = "manual_merge"
        decision.review_status = "approved"
        decision.reviewer = viewer.subject
        db.commit()
        return {
            "decision": "approve",
            "source_entity_id": source.id,
            "candidate_entity_id": candidate.id,
            "merge": merged,
        }

    source.review_status = "approved"
    source.status = "active"
    source.version += 1
    _queue_entity(db, source, space_id=space_id)
    db.add(
        EntityResolutionDecision(
            space_id=space_id,
            graph_id=graph_id,
            source_entity_id=source.id,
            selected_entity_id=None,
            decision="manual_keep_separate",
            confidence=source.confidence,
            automatic=False,
            rationale=payload.reason,
            reviewer=viewer.subject,
            review_status="approved",
        )
    )
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.entity_alignment.keep_separate",
        target_type="entity",
        target_id=source.id,
        detail={"candidate_entity_id": candidate.id, "reason": payload.reason},
    )
    db.commit()
    return {
        "decision": "reject",
        "source_entity_id": source.id,
        "candidate_entity_id": candidate.id,
    }


def list_event_alignments(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    graph_id: str,
    page: int,
    page_size: int,
) -> dict[str, Any]:
    visible = _graph_report_ids(
        db,
        space_id=space_id,
        viewer=viewer,
        graph_id=graph_id,
    )
    filters = [
        EventAlignment.space_id == space_id,
        EventAlignment.graph_id == graph_id,
        EventAlignment.review_status == "pending",
    ]
    if visible is not None:
        visible_event_clause = _visible_event_source_clause(
            space_id=space_id,
            visible_report_ids=visible,
        )
        filters.extend(
            [
                EventAlignment.source_event_id.in_(
                    select(ReportEvent.id).where(visible_event_clause)
                ),
                EventAlignment.target_event_id.in_(
                    select(ReportEvent.id).where(visible_event_clause)
                ),
            ]
        )
    total = db.scalar(select(func.count(EventAlignment.id)).where(*filters)) or 0
    rows = ordered_models(
        db,
        select(EventAlignment).where(*filters),
        model=EventAlignment,
        order_by=(EventAlignment.created_at.desc(),),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    entries = []
    event_thresholds = thresholds_for("event")
    for item in rows:
        source = db.get(ReportEvent, item.source_event_id)
        target = db.get(ReportEvent, item.target_event_id)
        rationale = item.rationale
        if "自动阈值" not in rationale:
            rationale = (
                f"{rationale}；阈值解释：总分 {item.score:.3f}；"
                f"自动合并阈值 {float(event_thresholds['auto']):.3f}；"
                f"人工审核阈值 {float(event_thresholds['review']):.3f}；"
                f"安全分差 {float(event_thresholds['min_margin']):.3f}；"
                f"自动合并还要求抽取置信度≥0.90，且时间、地点、"
                f"关键参与方无冲突；当前状态为{('自动通过' if item.review_status == 'approved' else '人工审核')}"
            )
        entries.append(
            {
                "id": item.id,
                "graph_id": item.graph_id,
                "source_event": _serialize_event(db, source) if source else None,
                "target_event": _serialize_event(db, target) if target else None,
                "same_event": item.same_event,
                "method": item.method,
                "score": item.score,
                "rationale": rationale,
                "model_reason": item.model_reason,
                "review_status": item.review_status,
                "created_at": _dt(item.created_at),
            }
        )
    return _page_result(
        entries,
        page=page,
        page_size=page_size,
        total=int(total),
    )


def decide_event_alignment(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    viewer: Viewer,
    payload: EventAlignmentDecisionRequest,
) -> dict[str, Any]:
    alignment = db.scalar(
        select(EventAlignment)
        .where(EventAlignment.id == payload.alignment_id)
        .with_for_update()
    )
    if (
        alignment is None
        or alignment.space_id != space_id
        or alignment.graph_id != graph_id
        or alignment.review_status != "pending"
    ):
        raise LookupError("待审核事件对齐不存在")
    source = db.scalar(
        select(ReportEvent)
        .where(ReportEvent.id == alignment.source_event_id)
        .with_for_update()
    )
    target = db.scalar(
        select(ReportEvent)
        .where(ReportEvent.id == alignment.target_event_id)
        .with_for_update()
    )
    if source is None or target is None:
        raise LookupError("事件对齐目标不存在")
    report = _find_report_for_target(
        db,
        target_type="event",
        target_id=source.id,
        viewer=viewer,
    )
    if not can_review_report(db, report, viewer):
        raise PermissionError("无权审核事件对齐")
    target_report = _find_report_for_target(
        db,
        target_type="event",
        target_id=target.id,
        viewer=viewer,
    )
    if not can_review_report(db, target_report, viewer):
        raise PermissionError("无权访问事件对齐目标")
    if payload.decision == "approve":
        moved_assertions = list(
            db.scalars(
                select(Assertion).where(
                    Assertion.event_id == source.id,
                    Assertion.deleted_at.is_(None),
                )
            ).all()
        )
        for assertion in moved_assertions:
            assertion.event_id = target.id
            assertion.version += 1
            assertion.graph_sync_status = "pending"
            _queue_assertion(db, assertion, space_id=space_id)
        source.status = "merged"
        source.review_status = "approved"
        source.version += 1
        target.status = "active"
        target.review_status = "approved"
        target.version += 1
        alignment.same_event = True
        alignment.review_status = "approved"
        alignment.rationale = f"{alignment.rationale}；人工确认：{payload.reason}"
        _queue_event(db, target, space_id=space_id)
        _queue_delete(
            db,
            space_id=space_id,
            graph_id=graph_id,
            aggregate_type="event",
            aggregate_id=source.id,
            version=source.version,
        )
        result = {
            "decision": "approve",
            "moved_assertions": len(moved_assertions),
        }
    else:
        alignment.same_event = False
        alignment.review_status = "approved"
        alignment.rationale = f"{alignment.rationale}；人工驳回：{payload.reason}"
        source.status = "review"
        source.review_status = "pending"
        source.version += 1
        result = {"decision": "reject", "moved_assertions": 0}
    db.add(
        ReviewDecision(
            space_id=space_id,
            target_type="event",
            target_id=source.id,
            decision=f"alignment_{payload.decision}",
            previous_status="pending",
            new_status=alignment.review_status,
            reason=payload.reason,
            reviewer=viewer.subject,
        )
    )
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action=f"report.event_alignment.{payload.decision}",
        target_type="event_alignment",
        target_id=alignment.id,
        detail={
            "source_event_id": source.id,
            "target_event_id": target.id,
            "reason": payload.reason,
        },
    )
    db.commit()
    return {
        **result,
        "alignment_id": alignment.id,
        "source_event_id": source.id,
        "target_event_id": target.id,
    }


def _find_report_for_target(
    db: Session,
    *,
    target_type: str,
    target_id: str,
    viewer: Viewer | None = None,
) -> Report:
    event_report_ids: list[str] = []
    if target_type == "entity":
        mention_rows = ordered_models(
            db,
            select(EntityMention).where(EntityMention.entity_id == target_id),
            model=EntityMention,
            order_by=(EntityMention.created_at.desc(),),
            limit=1,
        )
        mention = mention_rows[0] if mention_rows else None
        report_id = mention.report_id if mention else ""
    elif target_type in {"assertion", "time"}:
        assertion = db.get(Assertion, target_id)
        version = (
            db.get(ReportVersion, assertion.report_version_id) if assertion else None
        )
        report_id = version.report_id if version else ""
    elif target_type == "event":
        event = db.get(ReportEvent, target_id)
        report_id = ""
        if event is not None:
            revision_report_version_ids = list(
                db.scalars(
                    select(FactRevision.report_version_id)
                    .where(
                        FactRevision.target_type == "event",
                        FactRevision.target_id == target_id,
                        FactRevision.report_version_id != "",
                    )
                    .order_by(
                        FactRevision.revision_no.desc(),
                        FactRevision.asserted_at.desc(),
                    )
                ).all()
            )
            for report_version_id in revision_report_version_ids:
                version = db.get(ReportVersion, report_version_id)
                if version is not None and version.report_id not in event_report_ids:
                    event_report_ids.append(version.report_id)
            for assertion_version_id in db.scalars(
                select(Assertion.report_version_id)
                .where(Assertion.event_id == target_id)
                .order_by(Assertion.created_at.desc())
            ).all():
                version = db.get(ReportVersion, assertion_version_id)
                if version is not None and version.report_id not in event_report_ids:
                    event_report_ids.append(version.report_id)
            for alignment_report_id in db.scalars(
                select(Evidence.report_id)
                .join(
                    EventAlignmentEvidence,
                    EventAlignmentEvidence.evidence_id == Evidence.id,
                )
                .join(
                    EventAlignment,
                    EventAlignment.id == EventAlignmentEvidence.alignment_id,
                )
                .where(
                    or_(
                        EventAlignment.source_event_id == target_id,
                        EventAlignment.target_event_id == target_id,
                    )
                )
            ).all():
                if alignment_report_id not in event_report_ids:
                    event_report_ids.append(alignment_report_id)
            if not event_report_ids:
                linked_entity_ids = {
                    entity_id
                    for entity_id in [
                        event.location_entity_id,
                        *(event.participant_entity_ids or []),
                    ]
                    if entity_id
                }
                if linked_entity_ids:
                    for mention_report_id in db.scalars(
                        select(EntityMention.report_id)
                        .where(
                            EntityMention.space_id == event.space_id,
                            EntityMention.entity_id.in_(linked_entity_ids),
                        )
                        .order_by(
                            EntityMention.created_at.desc(),
                            EntityMention.id.desc(),
                        )
                    ).all():
                        if mention_report_id not in event_report_ids:
                            event_report_ids.append(mention_report_id)
            if viewer is not None:
                for candidate_report_id in event_report_ids:
                    candidate = db.get(Report, candidate_report_id)
                    if candidate is not None and can_review_report(
                        db,
                        candidate,
                        viewer,
                    ):
                        return candidate
            report_id = event_report_ids[0] if event_report_ids else ""
    elif target_type == "publish":
        assertion = db.get(Assertion, target_id)
        version = (
            db.get(ReportVersion, assertion.report_version_id) if assertion else None
        )
        report_id = version.report_id if version else ""
    else:
        report_id = ""
    report = db.get(Report, report_id) if report_id else None
    if report is None:
        raise LookupError("审核目标不存在")
    return report


def _review_expected_status(target_type: str, decision: str) -> str:
    if decision in {"approve", "publish"}:
        return "published" if target_type in {"assertion", "publish"} else "approved"
    if decision == "reject":
        return "rejected"
    if decision == "withdraw":
        return "withdrawn"
    return ""


def _idempotent_review_result(
    db: Session,
    *,
    space_id: str,
    target_type: str,
    target_id: str,
    decision: str,
    current_status: str,
) -> dict[str, Any] | None:
    expected = _review_expected_status(target_type, decision)
    if not expected or current_status != expected:
        return None
    previous_rows = ordered_models(
        db,
        select(ReviewDecision).where(
            ReviewDecision.space_id == space_id,
            ReviewDecision.target_type == target_type,
            ReviewDecision.target_id == target_id,
            ReviewDecision.decision == decision,
        ),
        model=ReviewDecision,
        order_by=(ReviewDecision.reviewed_at.desc(),),
        limit=1,
    )
    previous = previous_rows[0] if previous_rows else None
    return {
        "id": previous.id if previous is not None else "",
        "target_type": target_type,
        "target_id": target_id,
        "decision": decision,
        "previous_status": expected,
        "new_status": expected,
        "reviewer": previous.reviewer if previous is not None else "",
        "reviewed_at": _dt(previous.reviewed_at) if previous is not None else None,
        "revision_id": "",
        "idempotent": True,
    }


def decide_review(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    viewer: Viewer,
    payload: ReviewRequest,
) -> dict[str, Any]:
    report = _find_report_for_target(
        db,
        target_type=payload.target_type,
        target_id=payload.target_id,
        viewer=viewer,
    )
    if (
        report.space_id != space_id
        or report.graph_id != graph_id
        or not can_review_report(db, report, viewer)
    ):
        raise PermissionError("无权审核该目标")
    target: Entity | Assertion | ReportEvent | None = None
    previous_status = ""
    new_status = ""
    before_snapshot: dict[str, Any] | None = None
    if payload.target_type == "entity":
        target = db.scalar(
            select(Entity).where(Entity.id == payload.target_id).with_for_update()
        )
        if target is None:
            raise LookupError("实体不存在")
        idempotent = _idempotent_review_result(
            db,
            space_id=space_id,
            target_type=payload.target_type,
            target_id=payload.target_id,
            decision=payload.decision,
            current_status=target.review_status,
        )
        if idempotent is not None:
            return idempotent
        previous_status = target.review_status
        _apply_entity_correction(db, target, payload)
        if payload.decision in {"approve", "publish"}:
            target.review_status = "approved"
            target.status = "active"
            new_status = "approved"
            target.version += 1
            _queue_entity(db, target, space_id=space_id)
        elif payload.decision == "reject":
            target.review_status = "rejected"
            target.status = "rejected"
            new_status = "rejected"
            target.version += 1
            _queue_delete(
                db,
                space_id=space_id,
                graph_id=target.graph_id,
                aggregate_type="entity",
                aggregate_id=target.id,
                version=target.version,
            )
        elif payload.decision == "withdraw":
            target.review_status = "withdrawn"
            target.status = "withdrawn"
            new_status = "withdrawn"
            target.version += 1
            _queue_delete(
                db,
                space_id=space_id,
                graph_id=target.graph_id,
                aggregate_type="entity",
                aggregate_id=target.id,
                version=target.version,
            )
        elif payload.decision.startswith("correct"):
            target.review_status = "pending"
            target.status = "candidate"
            new_status = "candidate"
            target.version += 1
    elif payload.target_type in {"assertion", "time"}:
        target = db.scalar(
            select(Assertion).where(Assertion.id == payload.target_id).with_for_update()
        )
        if target is None:
            raise LookupError("关系事实不存在")
        idempotent = _idempotent_review_result(
            db,
            space_id=space_id,
            target_type=payload.target_type,
            target_id=payload.target_id,
            decision=payload.decision,
            current_status=target.status,
        )
        if idempotent is not None:
            return idempotent
        before_snapshot = assertion_snapshot(db, target)
        previous_status = target.status
        _apply_assertion_correction(db, target, payload)
        _rebuild_assertion_identity(db, target)
        if payload.decision in {"approve", "publish"}:
            target.status = "published"
            new_status = "published"
            target.version += 1
            target.graph_sync_status = "pending"
            _queue_assertion(db, target, space_id=space_id)
        elif payload.decision in {"reject", "withdraw"}:
            target.status = "rejected" if payload.decision == "reject" else "withdrawn"
            new_status = target.status
            target.version += 1
            target.graph_sync_status = "pending"
            _queue_delete(
                db,
                space_id=space_id,
                graph_id=target.graph_id,
                aggregate_type="assertion",
                aggregate_id=target.id,
                version=target.version,
            )
        elif payload.decision.startswith("correct"):
            target.status = "review"
            new_status = "review"
            target.version += 1
    elif payload.target_type == "event":
        target = db.scalar(
            select(ReportEvent)
            .where(ReportEvent.id == payload.target_id)
            .with_for_update()
        )
        if target is None:
            raise LookupError("事件不存在")
        idempotent = _idempotent_review_result(
            db,
            space_id=space_id,
            target_type=payload.target_type,
            target_id=payload.target_id,
            decision=payload.decision,
            current_status=target.review_status,
        )
        if idempotent is not None:
            return idempotent
        before_snapshot = event_snapshot(target)
        previous_status = target.review_status
        _apply_event_correction(db, target, payload)
        if payload.decision in {"approve", "publish"}:
            target.review_status = "approved"
            target.status = "active"
            new_status = "approved"
            target.version += 1
            _queue_event(db, target, space_id=space_id)
        elif payload.decision == "reject":
            target.review_status = "rejected"
            target.status = "rejected"
            new_status = "rejected"
            target.version += 1
            _queue_delete(
                db,
                space_id=space_id,
                graph_id=target.graph_id,
                aggregate_type="event",
                aggregate_id=target.id,
                version=target.version,
            )
        elif payload.decision == "withdraw":
            target.review_status = "withdrawn"
            target.status = "withdrawn"
            new_status = "withdrawn"
            target.version += 1
            _queue_delete(
                db,
                space_id=space_id,
                graph_id=target.graph_id,
                aggregate_type="event",
                aggregate_id=target.id,
                version=target.version,
            )
        elif payload.decision.startswith("correct"):
            target.review_status = "pending"
            target.status = "candidate"
            new_status = "candidate"
            target.version += 1
    elif payload.target_type == "publish":
        target = db.scalar(
            select(Assertion).where(Assertion.id == payload.target_id).with_for_update()
        )
        if target is None:
            raise LookupError("发布目标不存在")
        idempotent = _idempotent_review_result(
            db,
            space_id=space_id,
            target_type=payload.target_type,
            target_id=payload.target_id,
            decision=payload.decision,
            current_status=target.status,
        )
        if idempotent is not None:
            return idempotent
        before_snapshot = assertion_snapshot(db, target)
        previous_status = target.status
        target.status = (
            "published" if payload.decision in {"approve", "publish"} else "withdrawn"
        )
        new_status = target.status
        target.version += 1
        target.graph_sync_status = "pending"
        if target.status == "published":
            _queue_assertion(db, target, space_id=space_id)
        else:
            _queue_delete(
                db,
                space_id=space_id,
                graph_id=target.graph_id,
                aggregate_type="assertion",
                aggregate_id=target.id,
                version=target.version,
            )
    if target is None:
        raise LookupError("审核目标不存在")
    revision: FactRevision | None = None
    if before_snapshot is not None and isinstance(target, (Assertion, ReportEvent)):
        after_snapshot = (
            assertion_snapshot(db, target)
            if isinstance(target, Assertion)
            else event_snapshot(target)
        )
        revision = record_fact_revision(
            db,
            target=target,
            change_type=_revision_change_type(payload.decision),
            changed_fields=_snapshot_changed_fields(
                before_snapshot,
                after_snapshot,
            ),
            before_snapshot=before_snapshot,
            after_snapshot=after_snapshot,
            changed_by=viewer.subject,
            change_reason=payload.reason,
            report_version_id=(
                target.report_version_id
                if isinstance(target, Assertion)
                else report.current_version_id
            ),
        )
    if isinstance(target, Assertion) and target.status in {
        "published",
        "review",
        "candidate",
    }:
        coalesce_graph_assertions(
            db,
            space_id=space_id,
            graph_id=graph_id,
            preferred_assertion_id=target.id,
        )
    decision = ReviewDecision(
        space_id=space_id,
        target_type=payload.target_type,
        target_id=payload.target_id,
        decision=payload.decision,
        previous_status=previous_status,
        new_status=new_status,
        reason=payload.reason,
        reviewer=viewer.subject,
    )
    db.add(decision)
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action=f"report.review.{payload.decision}",
        target_type=payload.target_type,
        target_id=payload.target_id,
        detail={
            "previous_status": previous_status,
            "new_status": new_status,
            "reason": payload.reason,
        },
    )
    db.commit()
    db.refresh(decision)
    return {
        "id": decision.id,
        "target_type": decision.target_type,
        "target_id": decision.target_id,
        "decision": decision.decision,
        "previous_status": decision.previous_status,
        "new_status": decision.new_status,
        "reviewer": decision.reviewer,
        "reviewed_at": _dt(decision.reviewed_at),
        "revision_id": revision.id if revision is not None else "",
    }


def _apply_assertion_correction(
    db: Session,
    assertion: Assertion,
    payload: ReviewRequest,
) -> None:
    correction = payload.correction
    if payload.decision == "correct_direction":
        assertion.subject_entity_id, assertion.object_entity_id = (
            assertion.object_entity_id or assertion.subject_entity_id,
            assertion.subject_entity_id,
        )
    if not correction:
        return
    for field in ("subject_entity_id", "object_entity_id"):
        value = correction.get(field)
        if isinstance(value, str) and value:
            setattr(assertion, field, value)
    event_id = correction.get("event_id")
    if isinstance(event_id, str):
        assertion.event_id = event_id or None
    predicate_name = str(correction.get("predicate") or "").strip()
    if predicate_name:
        predicate = db.scalar(
            select(Predicate)
            .where(
                Predicate.space_id == assertion.space_id,
                Predicate.canonical_name == predicate_name,
            )
            .limit(1)
        )
        if predicate:
            assertion.predicate_id = predicate.id
            raw = str(correction.get("predicate_raw") or "").strip()
            if raw and raw not in (predicate.examples or []):
                predicate.examples = [*(predicate.examples or []), raw]
                predicate.version += 1
                previous_version = (
                    db.scalar(
                        select(func.max(RelationLexicon.version)).where(
                            RelationLexicon.space_id == assertion.space_id,
                            RelationLexicon.surface_form == raw,
                            RelationLexicon.scope == "default",
                        )
                    )
                    or 0
                )
                db.add(
                    RelationLexicon(
                        space_id=assertion.space_id,
                        surface_form=raw,
                        canonical_predicate_name=predicate.canonical_name,
                        inverse_predicate_id=predicate.inverse_predicate_id,
                        source_type_constraint=predicate.source_type_constraint or [],
                        target_type_constraint=predicate.target_type_constraint or [],
                        scope="default",
                        examples=[raw],
                        negative_examples=[],
                        review_status="approved",
                        version=previous_version + 1,
                    )
                )
    for field in (
        "occurred_at",
        "valid_from",
        "valid_to",
        "observed_at",
        "reported_at",
        "lower_bound",
        "upper_bound",
    ):
        value = correction.get(field)
        if isinstance(value, str) and value:
            setattr(assertion, field, _parse_datetime(value))
    for field in (
        "modality",
        "source_stance",
        "time_granularity",
        "time_precision",
        "validity_state",
        "timezone",
    ):
        value = correction.get(field)
        if isinstance(value, str) and value:
            setattr(assertion, field, value)
    if "valid_to" in correction and "validity_state" not in correction:
        assertion.validity_state = (
            "closed" if assertion.valid_to is not None else "unknown"
        )
    roles = correction.get("roles")
    if isinstance(roles, dict):
        db.execute(
            delete(AssertionRole).where(AssertionRole.assertion_id == assertion.id)
        )
        for role_name, entity_id in roles.items():
            normalized_role = str(role_name).strip()
            normalized_entity = str(entity_id or "").strip()
            if not normalized_role:
                continue
            db.add(
                AssertionRole(
                    assertion_id=assertion.id,
                    role_name=normalized_role,
                    entity_id=normalized_entity or None,
                    value={},
                )
            )
        db.flush()
    credibility = correction.get("credibility")
    if isinstance(credibility, (int, float)):
        assertion.credibility = max(0.0, min(1.0, float(credibility)))


def _rebuild_assertion_identity(
    db: Session,
    assertion: Assertion,
) -> None:
    roles = [
        {
            "role_name": item.role_name,
            "entity_id": item.entity_id or "",
            "value": item.value or {},
        }
        for item in db.scalars(
            select(AssertionRole)
            .where(AssertionRole.assertion_id == assertion.id)
            .order_by(
                AssertionRole.role_name.asc(),
                AssertionRole.entity_id.asc(),
            )
        ).all()
    ]
    role_digest = hashlib.sha256(
        json.dumps(roles, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    fact_key = hashlib.sha256(
        "\0".join(
            (
                assertion.subject_entity_id,
                assertion.predicate_id,
                assertion.object_entity_id or "",
                assertion.event_id or "",
                assertion.valid_from.isoformat() if assertion.valid_from else "",
                assertion.valid_to.isoformat() if assertion.valid_to else "",
                role_digest,
            )
        ).encode("utf-8")
    ).hexdigest()
    assertion_key = hashlib.sha256(
        "\0".join(
            (
                fact_key,
                assertion.modality,
                assertion.source_stance,
                "",
            )
        ).encode("utf-8")
    ).hexdigest()
    duplicate = db.scalar(
        select(Assertion.id)
        .where(
            Assertion.space_id == assertion.space_id,
            Assertion.graph_id == assertion.graph_id,
            Assertion.assertion_key == assertion_key,
            Assertion.id != assertion.id,
        )
        .limit(1)
    )
    if duplicate is not None:
        raise ValueError("修正后的关系与现有事实重复，请改为修订已有事实")
    assertion.relation_role_digest = role_digest
    assertion.fact_key = fact_key
    assertion.assertion_key = assertion_key


def _apply_entity_correction(
    db: Session,
    entity: Entity,
    payload: ReviewRequest,
) -> None:
    correction = payload.correction
    if not correction:
        return
    old_name = entity.canonical_name
    new_type = _normalized_entity_type(
        correction.get("entity_type") or entity.entity_type
    )
    new_name = str(correction.get("canonical_name") or entity.canonical_name)
    new_key = canonical_entity_key(new_type, new_name)
    duplicate = db.scalar(
        select(Entity.id)
        .where(
            Entity.space_id == entity.space_id,
            Entity.graph_id == entity.graph_id,
            Entity.entity_type == new_type,
            Entity.canonical_key == new_key,
            Entity.id != entity.id,
        )
        .limit(1)
    )
    if duplicate:
        raise ValueError("修正后的实体与现有实体重复，请先执行合并")
    entity.entity_type = new_type
    entity.canonical_name = new_name
    entity.canonical_key = new_key
    attributes = correction.get("attributes")
    if isinstance(attributes, dict):
        entity.attributes_json = {
            **(entity.attributes_json or {}),
            **attributes,
        }
    if old_name != new_name:
        existing = db.scalar(
            select(EntityAlias.id)
            .where(
                EntityAlias.graph_id == entity.graph_id,
                EntityAlias.entity_id == entity.id,
                EntityAlias.alias == old_name,
            )
            .limit(1)
        )
        if existing is None:
            db.add(
                EntityAlias(
                    space_id=entity.space_id,
                    graph_id=entity.graph_id,
                    entity_id=entity.id,
                    alias=old_name,
                    alias_type="corrected",
                    confidence=1.0,
                    review_status="approved",
                )
            )
    surface = str(correction.get("lexicon_surface") or "").strip()
    meaning = str(correction.get("lexicon_meaning") or "").strip()
    if surface and meaning:
        _append_lexicon_feedback(
            db,
            space_id=entity.space_id,
            surface=surface,
            meaning=meaning,
            entity_type=new_type,
        )


def _apply_event_correction(
    db: Session,
    event: ReportEvent,
    payload: ReviewRequest,
) -> None:
    correction = payload.correction
    if not correction:
        return
    for field in (
        "time_start",
        "time_end",
        "occurred_at",
        "observed_at",
        "reported_at",
        "processed_at",
        "lower_bound",
        "upper_bound",
    ):
        value = correction.get(field)
        if isinstance(value, str) and value:
            if field in {"time_start", "time_end"}:
                setattr(event, field, _parse_datetime(value))
            else:
                attributes = dict(event.attributes_json or {})
                attributes[field] = _parse_datetime(value).isoformat()
                event.attributes_json = attributes
    location_entity_id = correction.get("location_entity_id")
    if isinstance(location_entity_id, str):
        event.location_entity_id = location_entity_id or None
    participant_ids = correction.get("participant_entity_ids")
    if isinstance(participant_ids, list):
        event.participant_entity_ids = [
            str(item) for item in participant_ids if str(item).strip()
        ]
    event_type = correction.get("event_type")
    if isinstance(event_type, str) and event_type.strip():
        event.event_type = event_type.strip()
    title = correction.get("title")
    if isinstance(title, str) and title.strip():
        event.title = title.strip()
    attributes = correction.get("attributes")
    if isinstance(attributes, dict):
        event.attributes_json = {
            **(event.attributes_json or {}),
            **attributes,
        }
    for field in (
        "time_granularity",
        "time_precision",
        "validity_state",
    ):
        value = correction.get(field)
        if isinstance(value, str) and value:
            setattr(event, field, value)
    if "time_end" in correction and "validity_state" not in correction:
        event.validity_state = "closed" if event.time_end is not None else "unknown"


def _append_lexicon_feedback(
    db: Session,
    *,
    space_id: str,
    surface: str,
    meaning: str,
    entity_type: str,
) -> None:
    previous_version = (
        db.scalar(
            select(func.max(TermLexicon.version)).where(
                TermLexicon.space_id == space_id,
                TermLexicon.surface_form == surface,
                TermLexicon.scope == "default",
            )
        )
        or 0
    )
    normalized_surface = normalize_term(surface)
    latest_rows = ordered_models(
        db,
        select(TermLexicon).where(
            TermLexicon.space_id == space_id,
            TermLexicon.scope == "default",
        ),
        model=TermLexicon,
        order_by=(TermLexicon.version.desc(),),
        limit=1,
    )
    latest = latest_rows[0] if latest_rows else None
    if (
        latest is not None
        and normalize_term(latest.surface_form) == normalized_surface
        and latest.canonical_meaning == meaning
        and latest.entity_type == entity_type
    ):
        return
    db.add(
        TermLexicon(
            space_id=space_id,
            surface_form=surface,
            canonical_meaning=meaning,
            entity_type=entity_type,
            aliases=[],
            abbreviations=[],
            phonetic_keys=[],
            scope="default",
            confidence=1.0,
            examples=[],
            negative_examples=[],
            review_status="approved",
            version=previous_version + 1,
        )
    )


def _parse_datetime(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _queue_entity(db: Session, entity: Entity, *, space_id: str) -> None:
    projection_version = current_projection_version(
        db,
        space_id=space_id,
        graph_id=entity.graph_id,
    )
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


def _queue_event(db: Session, event: ReportEvent, *, space_id: str) -> None:
    projection_version = current_projection_version(
        db,
        space_id=space_id,
        graph_id=event.graph_id,
    )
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


def _queue_assertion(db: Session, assertion: Assertion, *, space_id: str) -> None:
    projection_version = current_projection_version(
        db,
        space_id=space_id,
        graph_id=assertion.graph_id,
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
            ),
        )
    )
    time_value = assertion.occurred_at or assertion.valid_from
    if assertion.status == "published" and time_value is not None:
        _queue_time_point(
            db,
            space_id=space_id,
            graph_id=assertion.graph_id,
            projection_version=projection_version,
            value=time_value,
            granularity=assertion.time_granularity,
        )


def _queue_time_point(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    projection_version: str,
    value: datetime,
    granularity: str,
) -> None:
    time_id = hashlib.sha256(
        f"{space_id}:{graph_id}:{value.isoformat()}:{granularity}".encode("utf-8")
    ).hexdigest()[:16]
    existing = db.scalar(
        select(GraphOutbox.id)
        .where(
            GraphOutbox.space_id == space_id,
            GraphOutbox.projection_version == projection_version,
            GraphOutbox.aggregate_type == "time_point",
            GraphOutbox.aggregate_id == time_id,
            GraphOutbox.version == 1,
        )
        .limit(1)
    )
    if existing is not None:
        return
    db.add(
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
        )
    )


def _queue_delete(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    aggregate_type: str,
    aggregate_id: str,
    version: int,
) -> None:
    projection_version = current_projection_version(
        db,
        space_id=space_id,
        graph_id=graph_id,
    )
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


def _manual_graph_anchor(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    viewer: Viewer,
) -> tuple[Report, ReportVersion, ExtractionRun]:
    fingerprint = f"manual-edit:{graph_id}"
    report = db.scalar(
        select(Report)
        .where(
            Report.space_id == space_id,
            Report.graph_id == graph_id,
            Report.report_type == MANUAL_EDIT_REPORT_TYPE,
            Report.file_fingerprint == fingerprint,
            Report.deleted_at.is_(None),
        )
        .limit(1)
    )
    now = utc_now()
    if report is None:
        report = Report(
            space_id=space_id,
            graph_id=graph_id,
            title="人工修改",
            report_type=MANUAL_EDIT_REPORT_TYPE,
            issuer="",
            receiver="",
            issued_at=now,
            received_at=now,
            source_uri="",
            file_fingerprint=fingerprint,
            media_type="application/x-manual-edit",
            page_count=0,
            classification="internal",
            security_scope="default",
            parse_status="success",
            parse_error="",
            extraction_model="manual",
            extraction_version="manual-v1",
            prompt_version="",
            lexicon_version="",
            ontology_version="",
            owner_subject=viewer.subject,
        )
        db.add(report)
        db.flush()
    elif not report.owner_subject:
        report.owner_subject = viewer.subject
    version = db.get(ReportVersion, report.current_version_id or "")
    if version is None:
        version = db.scalar(
            select(ReportVersion)
            .where(ReportVersion.report_id == report.id)
            .order_by(ReportVersion.version_number.desc())
            .limit(1)
        )
    if version is None:
        version = ReportVersion(
            report_id=report.id,
            version_number=1,
            original_name="人工修改",
            source_uri="",
            file_fingerprint=fingerprint,
            media_type="application/x-manual-edit",
            file_size=0,
            parser_version="manual",
            pipeline_version="manual-v1",
            model_version="manual",
            status="active",
            activated_at=now,
            parse_metadata={"manual": True},
            parse_warnings=[],
        )
        db.add(version)
        db.flush()
    if report.current_version_id != version.id:
        report.current_version_id = version.id
    run = db.scalar(
        select(ExtractionRun)
        .where(
            ExtractionRun.space_id == space_id,
            ExtractionRun.report_id == report.id,
            ExtractionRun.report_version_id == version.id,
        )
        .order_by(ExtractionRun.created_at.desc())
        .limit(1)
    )
    if run is None:
        run = ExtractionRun(
            space_id=space_id,
            report_id=report.id,
            report_version_id=version.id,
            pipeline_code="manual_graph_edit",
            pipeline_version="manual-v1",
            parser_version="manual",
            model_version="manual",
            timezone="Asia/Shanghai",
            dedupe_key=fingerprint,
            status="success",
            current_stage="done",
            stage_status={"manual_edit": {"status": "success"}},
            counts={},
            warnings=[],
            started_at=now,
            finished_at=now,
        )
        db.add(run)
        db.flush()
    return report, version, run


def _manual_graph_collection(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    viewer: Viewer,
) -> ReportGraphCollection:
    collection = _get_graph_collection(db, space_id=space_id, graph_id=graph_id)
    if collection.lifecycle_status == "deleted":
        raise ValueError("图谱库已删除，请先恢复后再编辑")
    return collection


def _manual_entities(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    entity_ids: Iterable[str | None],
) -> dict[str, Entity]:
    normalized = [str(item).strip() for item in entity_ids if str(item or "").strip()]
    if not normalized:
        return {}
    rows = list(
        db.scalars(
            select(Entity).where(
                Entity.space_id == space_id,
                Entity.graph_id == graph_id,
                Entity.id.in_(normalized),
                Entity.deleted_at.is_(None),
            )
        ).all()
    )
    by_id = {item.id: item for item in rows}
    missing = [item for item in normalized if item not in by_id]
    if missing:
        raise LookupError(f"实体不存在：{missing[0]}")
    return by_id


def _manual_predicate(
    db: Session,
    *,
    space_id: str,
    name: str,
    subject: Entity,
    obj: Entity | None,
) -> Predicate:
    normalized = name.strip()
    if not normalized:
        raise ValueError("关系类型不能为空")
    predicate = db.scalar(
        select(Predicate)
        .where(
            Predicate.space_id == space_id,
            Predicate.canonical_name == normalized,
        )
        .limit(1)
    )
    if predicate is not None:
        return predicate
    predicate = Predicate(
        space_id=space_id,
        canonical_name=normalized,
        source_type_constraint=[subject.entity_type],
        target_type_constraint=[obj.entity_type] if obj is not None else [],
        review_status="approved",
        version=1,
    )
    db.add(predicate)
    db.flush()
    return predicate


def _manual_assertion_keys(assertion: Assertion) -> tuple[str, str, str]:
    role_digest = hashlib.sha256(b"[]").hexdigest()
    fact_key = hashlib.sha256(
        "\0".join(
            (
                assertion.subject_entity_id,
                assertion.predicate_id,
                assertion.object_entity_id or "",
                assertion.event_id or "",
                assertion.valid_from.isoformat() if assertion.valid_from else "",
                assertion.valid_to.isoformat() if assertion.valid_to else "",
                role_digest,
            )
        ).encode("utf-8")
    ).hexdigest()
    assertion_key = hashlib.sha256(
        "\0".join(
            (
                fact_key,
                assertion.modality,
                assertion.source_stance,
                "",
            )
        ).encode("utf-8")
    ).hexdigest()
    return role_digest, fact_key, assertion_key


def create_manual_entity(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    viewer: Viewer,
    payload: ManualEntityCreateRequest,
) -> dict[str, Any]:
    collection = _manual_graph_collection(
        db,
        space_id=space_id,
        graph_id=graph_id,
        viewer=viewer,
    )
    entity_type = _normalized_entity_type(payload.entity_type)
    canonical_name = payload.canonical_name.strip()
    if not canonical_name:
        raise ValueError("实体名称不能为空")
    canonical_key = canonical_entity_key(entity_type, canonical_name)
    duplicate = db.scalar(
        select(Entity.id)
        .where(
            Entity.space_id == space_id,
            Entity.graph_id == graph_id,
            Entity.entity_type == entity_type,
            Entity.canonical_key == canonical_key,
            Entity.deleted_at.is_(None),
        )
        .limit(1)
    )
    if duplicate:
        raise ValueError("图谱库中已存在同名同类型实体")
    entity = Entity(
        space_id=space_id,
        graph_id=graph_id,
        entity_type=entity_type,
        canonical_name=canonical_name,
        canonical_key=canonical_key,
        attributes_json={**(payload.attributes or {}), "_manual": True},
        is_manual=True,
        status="active",
        confidence=1.0,
        version=1,
        review_status="approved",
        graph_sync_status="pending",
    )
    db.add(entity)
    db.flush()
    _queue_entity(db, entity, space_id=space_id)
    reason = payload.reason.strip() or "人工新增节点"
    version = _bump_graph_collection_version(
        db,
        collection=collection,
        operation_type="manual_entity_create",
        reason=reason,
        actor=viewer.subject,
        details={"entity_id": entity.id, "name": entity.canonical_name},
    )
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.entity.manual_create",
        target_type="entity",
        target_id=entity.id,
        detail={"graph_id": graph_id, "version": version, "reason": reason},
    )
    db.commit()
    return entity_detail(
        db,
        space_id=space_id,
        entity_id=entity.id,
        viewer=viewer,
        graph_id=graph_id,
    )


def update_manual_entity(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    entity_id: str,
    viewer: Viewer,
    payload: ManualEntityUpdateRequest,
) -> dict[str, Any]:
    collection = _manual_graph_collection(
        db,
        space_id=space_id,
        graph_id=graph_id,
        viewer=viewer,
    )
    entity = _manual_entities(
        db,
        space_id=space_id,
        graph_id=graph_id,
        entity_ids=[entity_id],
    ).get(entity_id)
    if entity is None:
        raise LookupError("实体不存在")
    before = {
        "entity_type": entity.entity_type,
        "canonical_name": entity.canonical_name,
        "attributes": dict(entity.attributes_json or {}),
    }
    correction: dict[str, Any] = {}
    if payload.entity_type is not None:
        correction["entity_type"] = payload.entity_type.strip()
    if payload.canonical_name is not None:
        correction["canonical_name"] = payload.canonical_name.strip()
    if correction:
        correction_payload = ReviewRequest(
            target_type="entity",
            target_id=entity.id,
            decision="correct_type",
            correction=correction,
            reason=payload.reason.strip() or "人工编辑节点",
        )
        _apply_entity_correction(db, entity, correction_payload)
    if payload.attributes is not None:
        existing_attributes = dict(entity.attributes_json or {})
        preserved_internal = {
            key: value
            for key, value in existing_attributes.items()
            if str(key).startswith("_")
        }
        editable_attributes = {
            key: value
            for key, value in payload.attributes.items()
            if not str(key).startswith("_")
        }
        entity.attributes_json = {
            **editable_attributes,
            **preserved_internal,
            "_manual": True,
        }
    else:
        entity.attributes_json = {
            **(entity.attributes_json or {}),
            "_manual": True,
        }
    entity.is_manual = True
    entity.status = "active"
    entity.review_status = "approved"
    entity.version += 1
    entity.graph_sync_status = "pending"
    _queue_entity(db, entity, space_id=space_id)
    reason = payload.reason.strip() or "人工编辑节点"
    after = {
        "entity_type": entity.entity_type,
        "canonical_name": entity.canonical_name,
        "attributes": dict(entity.attributes_json or {}),
    }
    version = _bump_graph_collection_version(
        db,
        collection=collection,
        operation_type="manual_entity_update",
        reason=reason,
        actor=viewer.subject,
        details={
            "entity_id": entity.id,
            "before": before,
            "after": after,
        },
    )
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.entity.manual_update",
        target_type="entity",
        target_id=entity.id,
        detail={"graph_id": graph_id, "version": version, "reason": reason},
    )
    db.commit()
    return entity_detail(
        db,
        space_id=space_id,
        entity_id=entity.id,
        viewer=viewer,
        graph_id=graph_id,
    )


def delete_manual_entity(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    entity_id: str,
    viewer: Viewer,
    reason: str,
) -> dict[str, Any]:
    collection = _manual_graph_collection(
        db,
        space_id=space_id,
        graph_id=graph_id,
        viewer=viewer,
    )
    entity = _manual_entities(
        db,
        space_id=space_id,
        graph_id=graph_id,
        entity_ids=[entity_id],
    ).get(entity_id)
    if entity is None:
        raise LookupError("实体不存在")
    normalized_reason = reason.strip() or "人工删除节点"
    now = utc_now()
    related_assertions = list(
        db.scalars(
            select(Assertion).where(
                Assertion.space_id == space_id,
                Assertion.graph_id == graph_id,
                Assertion.deleted_at.is_(None),
                or_(
                    Assertion.subject_entity_id == entity.id,
                    Assertion.object_entity_id == entity.id,
                    Assertion.speaker_entity_id == entity.id,
                ),
            )
        ).all()
    )
    removed_relations = len(related_assertions)
    for assertion in related_assertions:
        before = assertion_snapshot(db, assertion)
        assertion.status = "withdrawn"
        assertion.version += 1
        assertion.graph_sync_status = "pending"
        assertion.deleted_at = now
        after = assertion_snapshot(db, assertion)
        record_fact_revision(
            db,
            target=assertion,
            change_type="manual_delete",
            changed_fields=_snapshot_changed_fields(before, after),
            before_snapshot=before,
            after_snapshot=after,
            changed_by=viewer.subject,
            change_reason=normalized_reason,
            report_version_id=assertion.report_version_id,
        )
        _queue_delete(
            db,
            space_id=space_id,
            graph_id=graph_id,
            aggregate_type="assertion",
            aggregate_id=assertion.id,
            version=assertion.version,
        )
    updated_events = 0
    related_events = list(
        db.scalars(
            select(ReportEvent).where(
                ReportEvent.space_id == space_id,
                ReportEvent.graph_id == graph_id,
                ReportEvent.deleted_at.is_(None),
            )
        ).all()
    )
    for event in related_events:
        participants = list(event.participant_entity_ids or [])
        changed = event.location_entity_id == entity.id or entity.id in participants
        if not changed:
            continue
        if event.location_entity_id == entity.id:
            event.location_entity_id = None
        event.participant_entity_ids = [item for item in participants if item != entity.id]
        event.version += 1
        event.graph_sync_status = "pending"
        _queue_event(db, event, space_id=space_id)
        updated_events += 1
    entity.status = "withdrawn"
    entity.review_status = "withdrawn"
    entity.version += 1
    entity.graph_sync_status = "pending"
    entity.deleted_at = now
    _queue_delete(
        db,
        space_id=space_id,
        graph_id=graph_id,
        aggregate_type="entity",
        aggregate_id=entity.id,
        version=entity.version,
    )
    version = _bump_graph_collection_version(
        db,
        collection=collection,
        operation_type="manual_entity_delete",
        reason=normalized_reason,
        actor=viewer.subject,
        details={
            "entity_id": entity.id,
            "name": entity.canonical_name,
            "removed_relations": removed_relations,
            "updated_events": updated_events,
        },
    )
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.entity.manual_delete",
        target_type="entity",
        target_id=entity.id,
        detail={
            "graph_id": graph_id,
            "version": version,
            "reason": normalized_reason,
            "removed_relations": removed_relations,
            "updated_events": updated_events,
        },
    )
    db.commit()
    return {
        "deleted_entity_id": entity.id,
        "graph_id": graph_id,
        "removed_relations": removed_relations,
        "updated_events": updated_events,
        "current_version_number": version,
    }


def create_manual_assertion(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    viewer: Viewer,
    payload: ManualAssertionCreateRequest,
) -> dict[str, Any]:
    collection = _manual_graph_collection(
        db,
        space_id=space_id,
        graph_id=graph_id,
        viewer=viewer,
    )
    entity_ids = [payload.subject_entity_id, payload.object_entity_id]
    entities = _manual_entities(
        db,
        space_id=space_id,
        graph_id=graph_id,
        entity_ids=entity_ids,
    )
    subject = entities[payload.subject_entity_id]
    obj = entities.get(payload.object_entity_id or "")
    if payload.object_entity_id and obj is None:
        raise LookupError("关系终点实体不存在")
    modality = payload.modality.strip() or "actual"
    source_stance = payload.source_stance.strip() or "unconfirmed"
    if modality not in MODALITIES:
        raise ValueError(f"不支持的情态：{modality}")
    if source_stance not in SOURCE_STANCES:
        raise ValueError(f"不支持的信息来源立场：{source_stance}")
    predicate = _manual_predicate(
        db,
        space_id=space_id,
        name=payload.predicate,
        subject=subject,
        obj=obj,
    )
    report, report_version, run = _manual_graph_anchor(
        db,
        space_id=space_id,
        graph_id=graph_id,
        viewer=viewer,
    )
    assertion = Assertion(
        space_id=space_id,
        graph_id=graph_id,
        subject_entity_id=subject.id,
        predicate_id=predicate.id,
        object_entity_id=obj.id if obj is not None else None,
        extraction_run_id=run.id,
        report_version_id=report_version.id,
        valid_from=payload.valid_from,
        valid_to=payload.valid_to,
        occurred_at=payload.occurred_at,
        validity_state=_manual_assertion_validity_state(
            payload.valid_from,
            payload.valid_to,
            payload.occurred_at,
        ),
        modality=modality,
        source_stance=source_stance,
        certainty=payload.confidence,
        confidence=payload.confidence,
        credibility=payload.confidence,
        status="published",
        evidence_count=0,
        assertion_key="",
        version=1,
        revision_no=1,
        time_granularity="unknown",
        time_precision=_manual_assertion_time_precision(
            payload.valid_from,
            payload.valid_to,
            payload.occurred_at,
        ),
        asserted_at=utc_now(),
        graph_sync_status="pending",
    )
    role_digest, fact_key, assertion_key = _manual_assertion_keys(assertion)
    assertion.relation_role_digest = role_digest
    assertion.fact_key = fact_key
    assertion.assertion_key = assertion_key
    duplicate = db.scalar(
        select(Assertion.id)
        .where(
            Assertion.space_id == space_id,
            Assertion.graph_id == graph_id,
            Assertion.assertion_key == assertion_key,
            Assertion.deleted_at.is_(None),
        )
        .limit(1)
    )
    if duplicate:
        raise ValueError("图谱库中已存在相同关系事实")
    db.add(assertion)
    db.flush()
    _queue_assertion(db, assertion, space_id=space_id)
    coalesced = coalesce_graph_assertions(
        db,
        space_id=space_id,
        graph_id=graph_id,
    )
    canonical_id = coalesced["merged_into"].get(assertion.id, assertion.id)
    canonical = db.get(Assertion, canonical_id) or assertion
    reason = payload.reason.strip() or "人工新增关系"
    version = _bump_graph_collection_version(
        db,
        collection=collection,
        operation_type="manual_assertion_create",
        reason=reason,
        actor=viewer.subject,
        details={"assertion_id": canonical.id},
    )
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.assertion.manual_create",
        target_type="assertion",
        target_id=canonical.id,
        detail={"graph_id": graph_id, "version": version, "reason": reason},
    )
    db.commit()
    return assertion_detail(
        db,
        space_id=space_id,
        viewer=viewer,
        assertion_id=canonical.id,
        graph_id=graph_id,
    )


def update_manual_assertion(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    assertion_id: str,
    viewer: Viewer,
    payload: ManualAssertionUpdateRequest,
) -> dict[str, Any]:
    collection = _manual_graph_collection(
        db,
        space_id=space_id,
        graph_id=graph_id,
        viewer=viewer,
    )
    assertion = db.get(Assertion, assertion_id)
    if (
        assertion is None
        or assertion.space_id != space_id
        or assertion.graph_id != graph_id
        or assertion.deleted_at is not None
        or assertion.superseded_at is not None
        or assertion.status == "superseded"
    ):
        raise LookupError("关系事实不存在")
    subject_id = payload.subject_entity_id or assertion.subject_entity_id
    object_id = (
        payload.object_entity_id
        if payload.object_entity_id is not None
        else assertion.object_entity_id
    )
    entities = _manual_entities(
        db,
        space_id=space_id,
        graph_id=graph_id,
        entity_ids=[subject_id, object_id],
    )
    subject = entities[subject_id]
    obj = entities.get(object_id or "")
    if object_id and obj is None:
        raise LookupError("关系终点实体不存在")
    current_predicate = db.get(Predicate, assertion.predicate_id)
    predicate_name = (
        payload.predicate.strip()
        if payload.predicate is not None
        else (current_predicate.canonical_name if current_predicate else "")
    )
    predicate = _manual_predicate(
        db,
        space_id=space_id,
        name=predicate_name,
        subject=subject,
        obj=obj,
    )
    modality = payload.modality.strip() if payload.modality is not None else assertion.modality
    source_stance = (
        payload.source_stance.strip()
        if payload.source_stance is not None
        else assertion.source_stance
    )
    if modality not in MODALITIES:
        raise ValueError(f"不支持的情态：{modality}")
    if source_stance not in SOURCE_STANCES:
        raise ValueError(f"不支持的信息来源立场：{source_stance}")
    before = assertion_snapshot(db, assertion)
    assertion.subject_entity_id = subject.id
    assertion.predicate_id = predicate.id
    assertion.object_entity_id = obj.id if obj is not None else None
    if "occurred_at" in payload.model_fields_set:
        assertion.occurred_at = payload.occurred_at
    if "valid_from" in payload.model_fields_set:
        assertion.valid_from = payload.valid_from
    if "valid_to" in payload.model_fields_set:
        assertion.valid_to = payload.valid_to
    assertion.time_precision = _manual_assertion_time_precision(
        assertion.valid_from,
        assertion.valid_to,
        assertion.occurred_at,
    )
    assertion.validity_state = _manual_assertion_validity_state(
        assertion.valid_from,
        assertion.valid_to,
        assertion.occurred_at,
    )
    assertion.modality = modality
    assertion.source_stance = source_stance
    if payload.confidence is not None:
        assertion.confidence = payload.confidence
        assertion.certainty = payload.confidence
        assertion.credibility = payload.confidence
    assertion.status = "published"
    assertion.deleted_at = None
    assertion.version += 1
    assertion.revision_no = int(assertion.revision_no or 1) + 1
    assertion.graph_sync_status = "pending"
    _rebuild_assertion_identity(db, assertion)
    after = assertion_snapshot(db, assertion)
    record_fact_revision(
        db,
        target=assertion,
        change_type="manual_edit",
        changed_fields=_snapshot_changed_fields(before, after),
        before_snapshot=before,
        after_snapshot=after,
        changed_by=viewer.subject,
        change_reason=payload.reason.strip() or "人工编辑关系",
        report_version_id=assertion.report_version_id,
    )
    _queue_assertion(db, assertion, space_id=space_id)
    coalesced = coalesce_graph_assertions(
        db,
        space_id=space_id,
        graph_id=graph_id,
        preferred_assertion_id=assertion.id,
    )
    canonical_id = coalesced["merged_into"].get(assertion.id, assertion.id)
    reason = payload.reason.strip() or "人工编辑关系"
    version = _bump_graph_collection_version(
        db,
        collection=collection,
        operation_type="manual_assertion_update",
        reason=reason,
        actor=viewer.subject,
        details={
            "assertion_id": canonical_id,
            "before": before,
            "after": after,
        },
    )
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.assertion.manual_update",
        target_type="assertion",
        target_id=canonical_id,
        detail={"graph_id": graph_id, "version": version, "reason": reason},
    )
    db.commit()
    return assertion_detail(
        db,
        space_id=space_id,
        viewer=viewer,
        assertion_id=canonical_id,
        graph_id=graph_id,
    )


def delete_manual_assertion(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    assertion_id: str,
    viewer: Viewer,
    reason: str,
) -> dict[str, Any]:
    result = delete_manual_assertions_batch(
        db,
        space_id=space_id,
        graph_id=graph_id,
        assertion_ids=[assertion_id],
        viewer=viewer,
        reason=reason,
    )
    return {
        "deleted_assertion_id": assertion_id,
        "graph_id": graph_id,
        "current_version_number": result["current_version_number"],
    }


def delete_manual_assertions_batch(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    assertion_ids: list[str],
    viewer: Viewer,
    reason: str,
) -> dict[str, Any]:
    collection = _manual_graph_collection(
        db,
        space_id=space_id,
        graph_id=graph_id,
        viewer=viewer,
    )
    normalized_ids = list(
        dict.fromkeys(item.strip() for item in assertion_ids if item.strip())
    )
    if not normalized_ids:
        raise ValueError("至少选择一条关系事实")
    assertions = list(
        db.scalars(
            select(Assertion).where(
                Assertion.space_id == space_id,
                Assertion.graph_id == graph_id,
                Assertion.id.in_(normalized_ids),
                Assertion.deleted_at.is_(None),
            )
        ).all()
    )
    if not assertions:
        raise LookupError("关系事实不存在")
    normalized_reason = reason.strip() or (
        "人工删除关系" if len(assertions) == 1 else "人工删除关系连线"
    )
    now = utc_now()
    deleted_ids: list[str] = []
    for assertion in assertions:
        before = assertion_snapshot(db, assertion)
        assertion.status = "withdrawn"
        assertion.deleted_at = now
        assertion.version += 1
        assertion.revision_no = int(assertion.revision_no or 1) + 1
        assertion.graph_sync_status = "pending"
        after = assertion_snapshot(db, assertion)
        record_fact_revision(
            db,
            target=assertion,
            change_type="manual_delete",
            changed_fields=_snapshot_changed_fields(before, after),
            before_snapshot=before,
            after_snapshot=after,
            changed_by=viewer.subject,
            change_reason=normalized_reason,
            report_version_id=assertion.report_version_id,
        )
        _queue_delete(
            db,
            space_id=space_id,
            graph_id=graph_id,
            aggregate_type="assertion",
            aggregate_id=assertion.id,
            version=assertion.version,
        )
        deleted_ids.append(assertion.id)
    version = _bump_graph_collection_version(
        db,
        collection=collection,
        operation_type="manual_assertion_delete",
        reason=normalized_reason,
        actor=viewer.subject,
        details={
            "assertion_ids": deleted_ids,
            "deleted_count": len(deleted_ids),
        },
    )
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.assertion.manual_batch_delete",
        target_type="graph_collection",
        target_id=graph_id,
        detail={
            "graph_id": graph_id,
            "version": version,
            "reason": normalized_reason,
            "deleted_count": len(deleted_ids),
            "assertion_ids": deleted_ids,
        },
    )
    db.commit()
    return {
        "deleted_assertion_ids": deleted_ids,
        "deleted_count": len(deleted_ids),
        "graph_id": graph_id,
        "current_version_number": version,
    }


def record_graph_ingest_version(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    viewer: Viewer,
    filename: str,
    report_id: str,
    report_version_id: str,
    run_id: str,
    operation_type: str,
) -> int | None:
    if graph_id == DEFAULT_GRAPH_ID:
        ensure_default_graph_collection(db, space_id=space_id)
    collection = db.get(ReportGraphCollection, graph_id)
    if collection is None or collection.space_id != space_id:
        return None
    if collection.lifecycle_status == "deleted":
        raise ValueError("图谱库已删除，不能继续入库")
    reason = f"入库报文：{Path(filename).name}" if filename else "报文入库"
    return _bump_graph_collection_version(
        db,
        collection=collection,
        operation_type=operation_type,
        reason=reason,
        actor=viewer.subject,
        details={
            "report_id": report_id,
            "report_version_id": report_version_id,
            "extraction_run_id": run_id,
            "filename": filename,
        },
    )


def merge_entities(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    viewer: Viewer,
    payload: EntityMergeRequest,
) -> dict[str, Any]:
    if payload.source_entity_id == payload.target_entity_id:
        raise ValueError("合并源和目标不能相同")
    source = db.get(Entity, payload.source_entity_id)
    target = db.get(Entity, payload.target_entity_id)
    if (
        source is None
        or target is None
        or source.space_id != space_id
        or target.space_id != space_id
        or source.graph_id != graph_id
        or target.graph_id != graph_id
    ):
        raise LookupError("实体不存在")
    report = _find_report_for_target(
        db,
        target_type="entity",
        target_id=source.id,
    )
    if not can_review_report(db, report, viewer):
        raise PermissionError("无权合并该实体")
    target_report = _find_report_for_target(
        db,
        target_type="entity",
        target_id=target.id,
    )
    if not can_review_report(db, target_report, viewer):
        raise PermissionError("无权访问合并目标实体")
    mentions = list(
        db.scalars(
            select(EntityMention).where(
                EntityMention.space_id == space_id,
                EntityMention.entity_id == source.id,
            )
        ).all()
    )
    relation_count = (
        db.scalar(
            select(func.count(Assertion.id)).where(
                Assertion.space_id == space_id,
                Assertion.graph_id == graph_id,
                or_(
                    Assertion.subject_entity_id == source.id,
                    Assertion.object_entity_id == source.id,
                    Assertion.speaker_entity_id == source.id,
                ),
            )
        )
        or 0
    )
    location_events = list(
        db.scalars(
            select(ReportEvent).where(
                ReportEvent.space_id == space_id,
                ReportEvent.graph_id == graph_id,
                ReportEvent.location_entity_id == source.id,
                ReportEvent.deleted_at.is_(None),
            )
        ).all()
    )
    before = {
        "source_name": source.canonical_name,
        "target_name": target.canonical_name,
        "mention_count": len(mentions),
        "relation_count": relation_count,
        "location_event_count": len(location_events),
    }
    for mention in mentions:
        mention.entity_id = target.id
    for assertion in db.scalars(
        select(Assertion).where(
            Assertion.space_id == space_id,
            Assertion.graph_id == graph_id,
            or_(
                Assertion.subject_entity_id == source.id,
                Assertion.object_entity_id == source.id,
                Assertion.speaker_entity_id == source.id,
            ),
        )
    ).all():
        if assertion.subject_entity_id == source.id:
            assertion.subject_entity_id = target.id
        if assertion.object_entity_id == source.id:
            assertion.object_entity_id = target.id
        if assertion.speaker_entity_id == source.id:
            assertion.speaker_entity_id = target.id
        assertion.version += 1
        assertion.graph_sync_status = "pending"
        _queue_assertion(db, assertion, space_id=space_id)
    for role in db.scalars(
        select(AssertionRole).where(AssertionRole.entity_id == source.id)
    ).all():
        role.entity_id = target.id
    affected_event_ids = {event.id for event in location_events}
    for event in location_events:
        event.location_entity_id = target.id
        participants = [
            target.id if item == source.id else item
            for item in (event.participant_entity_ids or [])
        ]
        event.participant_entity_ids = list(dict.fromkeys(participants))
        event.version = int(event.version or 1) + 1
        _queue_event(db, event, space_id=space_id)
    for event in db.scalars(
        select(ReportEvent).where(
            ReportEvent.space_id == space_id,
            ReportEvent.graph_id == graph_id,
            ReportEvent.deleted_at.is_(None),
        )
    ).all():
        participants = list(event.participant_entity_ids or [])
        if source.id not in participants:
            continue
        event.participant_entity_ids = list(
            dict.fromkeys(
                target.id if item == source.id else item
                for item in participants
            )
        )
        event.version = int(event.version or 1) + 1
        _queue_event(db, event, space_id=space_id)
        affected_event_ids.add(event.id)
    derived_states = list(
        db.scalars(
            select(ReportDerivedState).where(
                ReportDerivedState.space_id == space_id,
                ReportDerivedState.graph_id == graph_id,
                ReportDerivedState.subject_entity_id == source.id,
                ReportDerivedState.deleted_at.is_(None),
            )
        ).all()
    )
    for state in derived_states:
        state.status = "withdrawn"
        state.deleted_at = utc_now()
    old_alias = payload.redirection_alias.strip() or source.canonical_name
    if not db.scalar(
        select(EntityAlias.id)
        .where(
            EntityAlias.graph_id == graph_id,
            EntityAlias.entity_id == target.id,
            EntityAlias.alias == old_alias,
        )
        .limit(1)
    ):
        db.add(
            EntityAlias(
                space_id=space_id,
                graph_id=graph_id,
                entity_id=target.id,
                alias=old_alias,
                alias_type="merged_redirect",
                confidence=1.0,
                review_status="approved",
            )
        )
    source.status = "merged"
    source.review_status = "approved"
    source.redirect_to_id = target.id
    source.version += 1
    target.version += 1
    _queue_entity(db, target, space_id=space_id)
    _queue_delete(
        db,
        space_id=space_id,
        graph_id=source.graph_id,
        aggregate_type="entity",
        aggregate_id=source.id,
        version=source.version,
    )
    history = EntityMergeHistory(
        space_id=space_id,
        graph_id=graph_id,
        source_entity_id=source.id,
        target_entity_id=target.id,
        reason=payload.reason,
        operator=viewer.subject,
        affected_relation_count=int(relation_count),
        before_snapshot=before,
        after_snapshot={
            "source_status": source.status,
            "target_name": target.canonical_name,
            "redirect_to_id": target.id,
            "affected_event_count": len(affected_event_ids),
            "withdrawn_derived_state_count": len(derived_states),
        },
    )
    db.add(history)
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.entity.merge",
        target_type="entity",
        target_id=source.id,
        detail={"target_entity_id": target.id, "reason": payload.reason},
    )
    db.commit()
    return {
        "source_entity_id": source.id,
        "target_entity_id": target.id,
        "affected_mentions": len(mentions),
        "affected_relations": int(relation_count),
        "affected_events": len(affected_event_ids),
        "withdrawn_derived_states": len(derived_states),
        "redirect_to_id": target.id,
        "graph_source_version": source.version,
        "graph_target_version": target.version,
    }


def split_entity(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    viewer: Viewer,
    payload: EntitySplitRequest,
) -> dict[str, Any]:
    source = db.get(Entity, payload.source_entity_id)
    if source is None or source.space_id != space_id or source.graph_id != graph_id:
        raise LookupError("实体不存在")
    report = _find_report_for_target(
        db,
        target_type="entity",
        target_id=source.id,
    )
    if not can_review_report(db, report, viewer):
        raise PermissionError("无权拆分该实体")
    mentions = list(
        db.scalars(
            select(EntityMention).where(
                EntityMention.space_id == space_id,
                EntityMention.entity_id == source.id,
                EntityMention.id.in_(payload.mention_ids),
            )
        ).all()
    )
    if len(mentions) != len(set(payload.mention_ids)):
        raise ValueError("部分提及不属于该实体")
    new_entity = Entity(
        space_id=space_id,
        graph_id=graph_id,
        entity_type=payload.entity_type,
        canonical_name=payload.canonical_name,
        canonical_key=canonical_entity_key(
            payload.entity_type,
            payload.canonical_name,
        ),
        attributes_json={},
        status="active",
        confidence=1.0,
        review_status="approved",
        version=1,
    )
    db.add(new_entity)
    db.flush()
    db.add(
        EntityAlias(
            space_id=space_id,
            graph_id=graph_id,
            entity_id=new_entity.id,
            alias=payload.canonical_name,
            alias_type="canonical",
            confidence=1.0,
            review_status="approved",
        )
    )
    mention_ids = {item.id for item in mentions}
    for mention in mentions:
        mention.entity_id = new_entity.id
    affected_assertions: set[str] = set()
    for association in db.scalars(
        select(AssertionRelationMention)
        .join(
            RelationMention,
            RelationMention.id == AssertionRelationMention.relation_mention_id,
        )
        .where(
            or_(
                RelationMention.subject_mention_id.in_(mention_ids),
                RelationMention.object_mention_id.in_(mention_ids),
            )
        )
    ).all():
        assertion = db.get(Assertion, association.assertion_id)
        relation = db.get(RelationMention, association.relation_mention_id)
        if assertion is None or relation is None:
            continue
        if relation.subject_mention_id in mention_ids:
            assertion.subject_entity_id = new_entity.id
        if relation.object_mention_id in mention_ids:
            assertion.object_entity_id = new_entity.id
        assertion.version += 1
        assertion.graph_sync_status = "pending"
        affected_assertions.add(assertion.id)
        _queue_assertion(db, assertion, space_id=space_id)
    source.version += 1
    _queue_entity(db, source, space_id=space_id)
    _queue_entity(db, new_entity, space_id=space_id)
    history = EntitySplitHistory(
        space_id=space_id,
        graph_id=graph_id,
        source_entity_id=source.id,
        new_entity_id=new_entity.id,
        mention_ids=sorted(mention_ids),
        reason=payload.reason,
        operator=viewer.subject,
        affected_relation_count=len(affected_assertions),
        before_snapshot={
            "source_name": source.canonical_name,
            "source_relation_count": db.scalar(
                select(func.count(Assertion.id)).where(
                    or_(
                        Assertion.subject_entity_id == source.id,
                        Assertion.object_entity_id == source.id,
                    )
                )
            )
            or 0,
        },
        after_snapshot={
            "new_entity_id": new_entity.id,
            "new_entity_name": new_entity.canonical_name,
        },
    )
    db.add(history)
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.entity.split",
        target_type="entity",
        target_id=source.id,
        detail={
            "new_entity_id": new_entity.id,
            "mention_ids": sorted(mention_ids),
            "reason": payload.reason,
        },
    )
    db.commit()
    return {
        "source_entity_id": source.id,
        "new_entity_id": new_entity.id,
        "affected_mentions": len(mentions),
        "affected_relations": len(affected_assertions),
    }


def list_terms(
    db: Session,
    *,
    space_id: str,
    q: str = "",
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    filters = [TermLexicon.space_id == space_id]
    if q.strip():
        pattern = f"%{q.strip()}%"
        filters.append(
            or_(
                TermLexicon.surface_form.ilike(pattern),
                TermLexicon.canonical_meaning.ilike(pattern),
            )
        )
    total = db.scalar(select(func.count(TermLexicon.id)).where(*filters)) or 0
    terms = ordered_models(
        db,
        select(TermLexicon).where(*filters),
        model=TermLexicon,
        order_by=(
            TermLexicon.surface_form.asc(),
            TermLexicon.version.desc(),
        ),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    return _page_result(
        [_serialize_term(item) for item in terms],
        page=page,
        page_size=page_size,
        total=int(total),
    )


def _serialize_term(term: TermLexicon) -> dict[str, Any]:
    return {
        "id": term.id,
        "surface_form": term.surface_form,
        "canonical_meaning": term.canonical_meaning,
        "entity_type": term.entity_type,
        "aliases": term.aliases or [],
        "abbreviations": term.abbreviations or [],
        "phonetic_keys": term.phonetic_keys or [],
        "scope": term.scope,
        "valid_from": _dt(term.valid_from),
        "valid_to": _dt(term.valid_to),
        "confidence": term.confidence,
        "examples": term.examples or [],
        "negative_examples": term.negative_examples or [],
        "review_status": term.review_status,
        "version": term.version,
        "updated_at": _dt(term.updated_at),
    }


def create_term(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    payload: LexiconEntryInput,
) -> dict[str, Any]:
    previous_version = (
        db.scalar(
            select(func.max(TermLexicon.version)).where(
                TermLexicon.space_id == space_id,
                TermLexicon.surface_form == payload.surface_form,
                TermLexicon.scope == payload.scope,
            )
        )
        or 0
    )
    term = TermLexicon(
        space_id=space_id,
        surface_form=payload.surface_form,
        canonical_meaning=payload.canonical_meaning,
        entity_type=payload.entity_type,
        aliases=payload.aliases,
        abbreviations=payload.abbreviations,
        phonetic_keys=payload.phonetic_keys,
        scope=payload.scope,
        valid_from=payload.valid_from,
        valid_to=payload.valid_to,
        confidence=payload.confidence,
        examples=payload.examples,
        negative_examples=payload.negative_examples,
        review_status=payload.review_status,
        version=previous_version + 1,
    )
    db.add(term)
    db.flush()
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.lexicon.create",
        target_type="term",
        target_id=term.id,
        detail={"surface_form": payload.surface_form, "version": term.version},
    )
    db.commit()
    db.refresh(term)
    return _serialize_term(term)


def update_term(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    term_id: str,
    payload: LexiconEntryInput,
) -> dict[str, Any]:
    term = db.get(TermLexicon, term_id)
    if term is None or term.space_id != space_id:
        raise LookupError("术语不存在")
    requested = payload.model_copy(update={"surface_form": term.surface_form})
    return create_term(
        db,
        space_id=space_id,
        viewer=viewer,
        payload=requested,
    )


def sync_overview(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
) -> dict[str, Any]:
    projection_version = current_projection_version(
        db,
        space_id=space_id,
        graph_id=graph_id,
    )
    status = sync_status(
        db,
        space_id=space_id,
        projection_version=projection_version,
    )
    history = projection_history(
        db,
        space_id=space_id,
        graph_id=graph_id,
        page=1,
        page_size=20,
    )
    return {
        **status.__dict__,
        "active_projection_version": projection_version,
        "projection_versions": [
            {
                "id": item.id,
                "version": item.version,
                "resource_id": item.resource_id,
                "status": item.status,
                "summary": item.summary or {},
                "error": item.error,
                "started_at": _dt(item.started_at),
                "activated_at": _dt(item.activated_at),
                "finished_at": _dt(item.finished_at),
            }
            for item in ordered_models(
                db,
                select(GraphProjectionVersion).where(
                    GraphProjectionVersion.space_id == space_id,
                    GraphProjectionVersion.graph_id == graph_id,
                ),
                model=GraphProjectionVersion,
                order_by=(GraphProjectionVersion.started_at.desc(),),
                limit=20,
            )
        ],
        "projection_history": history["items"],
    }


def projection_history(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    page: int = 1,
    page_size: int = 20,
    kind: str = "",
) -> dict[str, Any]:
    """Return ordinary sync batches and full rebuilds in one time-ordered list."""
    normalized_kind = kind.strip().lower()
    include_sync = normalized_kind in {"", "sync"}
    include_rebuild = normalized_kind in {"", "rebuild", "projection"}
    sync_filters = [
        GraphProjectionSyncHistory.space_id == space_id,
        GraphProjectionSyncHistory.graph_id == graph_id,
    ]
    rebuild_filters = [
        GraphProjectionVersion.space_id == space_id,
        GraphProjectionVersion.graph_id == graph_id,
    ]
    sync_total = (
        int(
            db.scalar(
                select(func.count(GraphProjectionSyncHistory.id)).where(
                    *sync_filters
                )
            )
            or 0
        )
        if include_sync
        else 0
    )
    rebuild_total = (
        int(
            db.scalar(
                select(func.count(GraphProjectionVersion.id)).where(
                    *rebuild_filters
                )
            )
            or 0
        )
        if include_rebuild
        else 0
    )
    needed = page * page_size
    combined: list[dict[str, Any]] = []
    if include_sync:
        sync_rows = list(
            db.scalars(
                select(GraphProjectionSyncHistory)
                .where(*sync_filters)
                .order_by(
                    GraphProjectionSyncHistory.created_at.desc(),
                    GraphProjectionSyncHistory.id.desc(),
                )
                .limit(needed)
            ).all()
        )
        combined.extend(
            {
                "kind": "sync",
                "id": item.id,
                "graph_id": item.graph_id,
                "projection_version": item.projection_version,
                "trigger": item.trigger,
                "batch_key": item.batch_key,
                "run_ids": list(item.run_ids or []),
                "status": item.status,
                "processed": item.processed,
                "succeeded": item.succeeded,
                "skipped": item.skipped,
                "failed": item.failed,
                "dead_lettered": item.dead_lettered,
                "deferred": item.deferred,
                "reason": item.reason,
                "error": item.error_message,
                "created_at": _dt(item.created_at),
                "started_at": _dt(item.started_at),
                "finished_at": _dt(item.finished_at),
                "can_activate": False,
                "can_rollback": False,
            }
            for item in sync_rows
        )
    if include_rebuild:
        rebuild_rows = ordered_models(
            db,
            select(GraphProjectionVersion).where(*rebuild_filters),
            model=GraphProjectionVersion,
            order_by=(
                GraphProjectionVersion.started_at.desc(),
                GraphProjectionVersion.id.desc(),
            ),
            limit=needed,
        )
        combined.extend(
            {
                "kind": "rebuild",
                "id": item.id,
                "graph_id": item.graph_id,
                "projection_version": item.version,
                "trigger": "full_rebuild",
                "batch_key": "",
                "run_ids": [],
                "status": item.status,
                "processed": int((item.summary or {}).get("record_count") or 0),
                "succeeded": int((item.summary or {}).get("record_count") or 0),
                "skipped": 0,
                "failed": 0,
                "dead_lettered": 0,
                "deferred": 0,
                "reason": "",
                "error": item.error,
                "resource_id": item.resource_id,
                "summary": item.summary or {},
                "created_at": _dt(item.started_at),
                "started_at": _dt(item.started_at),
                "finished_at": _dt(item.finished_at),
                "can_activate": item.status in {"ready", "inactive", "rolled_back"},
                "can_rollback": item.status in {"ready", "inactive", "rolled_back"},
            }
            for item in rebuild_rows
        )
    combined.sort(
        key=lambda item: str(item.get("created_at") or ""),
        reverse=True,
    )
    offset = (page - 1) * page_size
    return {
        "items": combined[offset : offset + page_size],
        "total": sync_total + rebuild_total,
        "page": page,
        "page_size": page_size,
        "sync_total": sync_total,
        "rebuild_total": rebuild_total,
        "retention_days": 90,
    }


def list_dead_letters(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    projection_version: str = "",
    page: int,
    page_size: int,
) -> dict[str, Any]:
    filters = [
        GraphDeadLetter.space_id == space_id,
        GraphDeadLetter.graph_id == graph_id,
        GraphDeadLetter.replayed.is_(False),
    ]
    if projection_version:
        filters.append(GraphDeadLetter.projection_version == projection_version)
    total = db.scalar(select(func.count(GraphDeadLetter.id)).where(*filters)) or 0
    entries = [
        {
            "id": item.id,
            "projection_version": item.projection_version,
            "outbox_id": item.outbox_id,
            "aggregate_type": item.aggregate_type,
            "aggregate_id": item.aggregate_id,
            "version": item.version,
            "error": item.error,
            "retry_count": item.retry_count,
            "created_at": _dt(item.created_at),
        }
        for item in ordered_models(
            db,
            select(GraphDeadLetter).where(*filters),
            model=GraphDeadLetter,
            order_by=(GraphDeadLetter.created_at.desc(),),
            offset=(page - 1) * page_size,
            limit=page_size,
        )
    ]
    return _page_result(
        entries,
        page=page,
        page_size=page_size,
        total=int(total),
    )


def reconcile_projection(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
) -> dict[str, Any]:
    return reconcile(
        db,
        space_id=space_id,
        graph_id=graph_id,
        projection_version=current_projection_version(
            db,
            space_id=space_id,
            graph_id=graph_id,
        ),
    )


def list_audit_logs(
    db: Session,
    *,
    space_id: str,
    page: int,
    page_size: int,
    action: str = "",
) -> dict[str, Any]:
    filters = [AuditLog.space_id == space_id]
    if action:
        filters.append(AuditLog.action == action)
    total = db.scalar(select(func.count(AuditLog.id)).where(*filters)) or 0
    entries = [
        {
            "id": item.id,
            "actor": item.actor,
            "action": item.action,
            "target_type": item.target_type,
            "target_id": item.target_id,
            "detail": item.detail or {},
            "trace_id": item.trace_id,
            "created_at": _dt(item.created_at),
        }
        for item in ordered_models(
            db,
            select(AuditLog).where(*filters),
            model=AuditLog,
            order_by=(AuditLog.created_at.desc(),),
            offset=(page - 1) * page_size,
            limit=page_size,
        )
    ]
    return _page_result(
        entries,
        page=page,
        page_size=page_size,
        total=int(total),
    )


def set_report_acl(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    report_id: str,
    payload: ReportAclRequest,
) -> dict[str, Any]:
    report = db.get(Report, report_id)
    if report is None or report.space_id != space_id:
        raise LookupError("报文不存在")
    if not viewer.is_admin and report.owner_subject != viewer.subject:
        raise PermissionError("只有报文所有者或管理员可以配置访问权限")
    acl = db.scalar(
        select(ReportAcl)
        .where(
            ReportAcl.report_id == report_id,
            ReportAcl.subject == payload.subject,
        )
        .limit(1)
    )
    if acl is None:
        acl = ReportAcl(
            space_id=space_id,
            report_id=report_id,
            subject=payload.subject,
        )
        db.add(acl)
    acl.can_view = payload.can_view
    acl.can_review = payload.can_review
    acl.can_export = payload.can_export
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.acl.set",
        target_type="report",
        target_id=report_id,
        detail=payload.model_dump(),
    )
    db.commit()
    return {
        "id": acl.id,
        "report_id": report_id,
        "subject": acl.subject,
        "can_view": acl.can_view,
        "can_review": acl.can_review,
        "can_export": acl.can_export,
    }


def report_acls(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    report_id: str,
) -> list[dict[str, Any]]:
    report = db.get(Report, report_id)
    if report is None or report.space_id != space_id:
        raise LookupError("报文不存在")
    if not viewer.is_admin and report.owner_subject != viewer.subject:
        raise PermissionError("只有报文所有者或管理员可以查看访问权限")
    return [
        {
            "id": item.id,
            "subject": item.subject,
            "can_view": item.can_view,
            "can_review": item.can_review,
            "can_export": item.can_export,
            "created_at": _dt(item.created_at),
        }
        for item in db.scalars(
            select(ReportAcl)
            .where(
                ReportAcl.space_id == space_id,
                ReportAcl.report_id == report_id,
            )
            .order_by(ReportAcl.created_at.asc())
        ).all()
    ]


def create_hard_case(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    payload: HardCaseRequest,
) -> dict[str, Any]:
    report = None
    if payload.report_id:
        report = get_report(
            db,
            space_id=space_id,
            report_id=payload.report_id,
            viewer=viewer,
        )
    else:
        try:
            report = _find_report_for_target(
                db,
                target_type=payload.target_type,
                target_id=payload.target_id,
            )
        except LookupError:
            report = None
        if report is not None:
            if report.space_id != space_id:
                raise PermissionError("无权访问该困难样本目标")
            ensure_report_visible(db, report, viewer)
    hard_case = HardCase(
        space_id=space_id,
        report_id=payload.report_id,
        target_type=payload.target_type,
        target_id=payload.target_id,
        reason=payload.reason,
        notes=payload.notes,
        tags=payload.tags,
        status="open",
        created_by=viewer.subject,
    )
    db.add(hard_case)
    db.flush()
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.hard_case.create",
        target_type=payload.target_type,
        target_id=payload.target_id,
        detail={
            "hard_case_id": hard_case.id,
            "report_id": report.id if report else None,
            "tags": payload.tags,
        },
    )
    db.commit()
    return _serialize_hard_case(hard_case)


def list_hard_cases(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    status: str = "",
    page: int = 1,
    page_size: int = 20,
) -> dict[str, Any]:
    filters = [HardCase.space_id == space_id]
    visible = _report_ids_from_clause(db, space_id=space_id, viewer=viewer)
    if visible is not None:
        filters.append(
            or_(
                HardCase.report_id.in_(visible),
                HardCase.report_id.is_(None),
            )
        )
    if status:
        filters.append(HardCase.status == status)
    total = db.scalar(select(func.count(HardCase.id)).where(*filters)) or 0
    entries = [
        _serialize_hard_case(item)
        for item in ordered_models(
            db,
            select(HardCase).where(*filters),
            model=HardCase,
            order_by=(HardCase.created_at.desc(),),
            offset=(page - 1) * page_size,
            limit=page_size,
        )
    ]
    return _page_result(
        entries,
        page=page,
        page_size=page_size,
        total=int(total),
    )


def resolve_hard_case(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    hard_case_id: str,
) -> dict[str, Any]:
    hard_case = db.get(HardCase, hard_case_id)
    if hard_case is None or hard_case.space_id != space_id:
        raise LookupError("困难样本不存在")
    report = db.get(Report, hard_case.report_id) if hard_case.report_id else None
    if report is None:
        try:
            report = _find_report_for_target(
                db,
                target_type=hard_case.target_type,
                target_id=hard_case.target_id,
            )
        except LookupError:
            report = None
    if report is not None:
        if report.space_id != space_id:
            raise PermissionError("无权解决该困难样本")
        ensure_report_visible(db, report, viewer)
    hard_case.status = "resolved"
    hard_case.resolved_at = utc_now()
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.hard_case.resolve",
        target_type="hard_case",
        target_id=hard_case.id,
        detail={"target_type": hard_case.target_type, "target_id": hard_case.target_id},
    )
    db.commit()
    return _serialize_hard_case(hard_case)


def _serialize_hard_case(item: HardCase) -> dict[str, Any]:
    return {
        "id": item.id,
        "report_id": item.report_id,
        "target_type": item.target_type,
        "target_id": item.target_id,
        "reason": item.reason,
        "notes": item.notes,
        "tags": item.tags or [],
        "status": item.status,
        "created_by": item.created_by,
        "created_at": _dt(item.created_at),
        "resolved_at": _dt(item.resolved_at),
    }
