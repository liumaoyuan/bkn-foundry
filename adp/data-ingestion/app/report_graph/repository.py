from __future__ import annotations

from datetime import UTC, datetime
import hashlib
from typing import Any, Iterable

from sqlalchemy import delete, func, or_, select
from sqlalchemy.orm import Session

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
    GraphDeadLetter,
    GraphOutbox,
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
    ReportEvent,
    ReportGraphCollection,
    ReportVersion,
    ReviewDecision,
    TermLexicon,
)
from .schemas import (
    CANONICAL_ENTITY_TYPES,
    ENTITY_TYPES,
    EntityAlignmentDecisionRequest,
    EntityMergeRequest,
    EntitySplitRequest,
    EventAlignmentDecisionRequest,
    HardCaseRequest,
    LexiconEntryInput,
    ReportAclRequest,
    ReviewRequest,
)
from .security import (
    Viewer,
    audit,
    can_review_report,
    ensure_report_visible,
    redact,
    visible_report_ids,
)

GRAPH_ENTITY_TYPES = CANONICAL_ENTITY_TYPES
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
GRAPH_SUBGRAPH_SCAN_LIMIT = 10_000


def _graph_entity_is_visible(entity: Entity, *, include_unreviewed: bool) -> bool:
    allowed_statuses = {"active", "candidate"} if include_unreviewed else {"active"}
    return bool(
        entity.deleted_at is None
        and entity.status in allowed_statuses
        and entity.entity_type in GRAPH_ENTITY_TYPES
        and entity.canonical_name not in GENERIC_GRAPH_ENTITY_LABELS
        and (include_unreviewed or entity.review_status == "approved")
    )


def _graph_event_is_visible(event: ReportEvent, *, include_unreviewed: bool) -> bool:
    allowed_review_statuses = (
        {"approved", "pending"} if include_unreviewed else {"approved"}
    )
    return bool(
        event.deleted_at is None
        and event.status != "rejected"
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
        )
        if key not in grouped:
            item = {**edge, "assertion_ids": [edge.get("assertion_id") or edge.get("id")]}
            item["support_count"] = 1
            grouped[key] = item
            order.append(key)
            continue
        item = grouped[key]
        assertion_id = edge.get("assertion_id") or edge.get("id")
        if assertion_id:
            item["assertion_ids"].append(assertion_id)
        item["support_count"] = int(item["support_count"]) + 1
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
) -> dict[str, Any]:
    return {
        "entries": entries,
        "total": total,
        "page": page,
        "page_size": page_size,
        "next_cursor": None,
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
    return db.scalar(
        select(ExtractionRun)
        .where(ExtractionRun.report_id == report_id)
        .order_by(ExtractionRun.created_at.desc())
        .limit(1)
    )


def _serialize_run(run: ExtractionRun | None) -> dict[str, Any] | None:
    if run is None:
        return None
    return {
        "id": run.id,
        "status": run.status,
        "stage": run.current_stage,
        "stage_status": run.stage_status or {},
        "pipeline_version": run.pipeline_version,
        "model_version": run.model_version,
        "prompt_version": run.prompt_version,
        "lexicon_version": run.lexicon_version,
        "ontology_version": run.ontology_version,
        "counts": run.counts or {},
        "warnings": run.warnings or [],
        "error_message": run.error_message,
        "retry_count": run.retry_count,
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
    db.commit()
    db.refresh(collection)
    return collection


def list_graph_collections(
    db: Session,
    *,
    space_id: str,
) -> list[dict[str, Any]]:
    ensure_default_graph_collection(db, space_id=space_id)
    collections = list(
        db.scalars(
            select(ReportGraphCollection)
            .where(ReportGraphCollection.space_id == space_id)
            .order_by(
                ReportGraphCollection.is_default.desc(),
                ReportGraphCollection.created_at.asc(),
            )
        ).all()
    )
    counts = dict(
        db.execute(
            select(Report.graph_id, func.count(Report.id))
            .where(
                Report.space_id == space_id,
                Report.deleted_at.is_(None),
            )
            .group_by(Report.graph_id)
        ).all()
    )
    return [
        {
            "id": collection.id,
            "space_id": collection.space_id,
            "name": collection.name,
            "description": collection.description,
            "status": collection.status,
            "is_default": collection.is_default,
            "report_count": int(counts.get(collection.id, 0)),
            "created_by": collection.created_by,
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
    existing = db.scalar(
        select(ReportGraphCollection.id)
        .where(
            ReportGraphCollection.space_id == space_id,
            ReportGraphCollection.name == normalized,
        )
        .limit(1)
    )
    if existing is not None:
        raise ValueError("图谱库名称已存在")
    collection = ReportGraphCollection(
        space_id=space_id,
        name=normalized,
        description=description.strip(),
        status="active",
        is_default=False,
        created_by=viewer.subject,
    )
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
    db.refresh(collection)
    return {
        "id": collection.id,
        "space_id": collection.space_id,
        "name": collection.name,
        "description": collection.description,
        "status": collection.status,
        "is_default": collection.is_default,
        "report_count": 0,
        "created_by": collection.created_by,
        "created_at": _dt(collection.created_at),
        "updated_at": _dt(collection.updated_at),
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
        report_sync = db.scalar(
            select(GraphOutbox)
            .where(
                GraphOutbox.space_id == space_id,
                GraphOutbox.aggregate_type == "report",
                GraphOutbox.aggregate_id == report.id,
            )
            .order_by(GraphOutbox.created_at.desc())
            .limit(1)
        )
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
                    Entity.entity_type.in_(CANONICAL_ENTITY_TYPES),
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
                        select(Assertion.event_id).where(
                            Assertion.space_id == space_id,
                            Assertion.graph_id == report.graph_id,
                            Assertion.deleted_at.is_(None),
                            Assertion.report_version_id.in_(
                                select(ReportVersion.id).where(
                                    ReportVersion.report_id == report.id
                                )
                            ),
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
                select(func.count(func.distinct(ReportEvent.id)))
                .select_from(ReportEvent)
                .join(Assertion, Assertion.event_id == ReportEvent.id)
                .where(
                    Assertion.space_id == space_id,
                    Assertion.graph_id == report.graph_id,
                    Assertion.deleted_at.is_(None),
                    Assertion.report_version_id == report.current_version_id,
                    ReportEvent.deleted_at.is_(None),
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
                "time_count": int(time_count),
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
    runs = list(
        db.scalars(
            select(ExtractionRun)
            .where(ExtractionRun.report_id == report.id)
            .order_by(ExtractionRun.created_at.desc())
        ).all()
    )
    current_run = next(
        (
            item
            for item in runs
            if item.report_version_id == report.current_version_id
        ),
        runs[0] if runs else None,
    )
    chunk_filters = [
        ReportChunk.report_id == report.id,
        ReportChunk.report_version_id == report.current_version_id,
    ]
    chunks = list(
        db.scalars(
            select(ReportChunk)
            .where(*chunk_filters)
            .order_by(ReportChunk.chunk_index.asc())
            .limit(max(1, min(200, page_size)))
        ).all()
    )
    mention_filters = [
        EntityMention.report_id == report.id,
        EntityMention.report_version_id == report.current_version_id,
    ]
    if current_run is not None:
        mention_filters.append(EntityMention.extraction_run_id == current_run.id)
    mentions = list(
        db.scalars(
            select(EntityMention)
            .where(*mention_filters)
            .order_by(EntityMention.created_at.asc())
            .limit(max(1, min(200, page_size)))
        ).all()
    )
    assertion_filters = [
        Assertion.report_version_id == report.current_version_id,
        Assertion.graph_id == report.graph_id,
        Assertion.deleted_at.is_(None),
    ]
    assertions = list(
        db.scalars(
            select(Assertion)
            .where(*assertion_filters)
            .order_by(Assertion.occurred_at.desc(), Assertion.created_at.desc())
            .limit(max(1, min(200, page_size)))
        ).all()
    )
    events = list(
        db.scalars(
            select(ReportEvent)
            .join(Assertion, Assertion.event_id == ReportEvent.id)
            .join(
                ReportVersion,
                ReportVersion.id == Assertion.report_version_id,
            )
            .where(
                ReportVersion.report_id == report.id,
                Assertion.graph_id == report.graph_id,
                ReportEvent.deleted_at.is_(None),
            )
            .distinct()
            .limit(max(1, min(200, page_size)))
        ).all()
    )
    reviews = list(
        db.scalars(
            select(ReviewDecision)
            .where(
                ReviewDecision.space_id == space_id,
                ReviewDecision.target_id.in_(
                    [
                        *[item.id for item in mentions],
                        *[item.id for item in assertions],
                        *[item.id for item in events],
                    ]
                ),
            )
            .order_by(ReviewDecision.reviewed_at.desc())
            .limit(100)
        ).all()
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
                Entity.entity_type.in_(CANONICAL_ENTITY_TYPES),
                Entity.canonical_name.notin_(GENERIC_GRAPH_ENTITY_LABELS),
                Entity.review_status == "pending",
                EntityMention.report_id == report.id,
            )
        )
        or 0
    )
    section_totals = {
        "chunks": int(
            db.scalar(select(func.count(ReportChunk.id)).where(*chunk_filters))
            or 0
        ),
        "mentions": int(
            db.scalar(select(func.count(EntityMention.id)).where(*mention_filters))
            or 0
        ),
        "assertions": int(
            db.scalar(select(func.count(Assertion.id)).where(*assertion_filters))
            or 0
        ),
        "events": int(
            db.scalar(
                select(func.count(func.distinct(ReportEvent.id)))
                .select_from(ReportEvent)
                .join(Assertion, Assertion.event_id == ReportEvent.id)
                .where(
                    Assertion.report_version_id == report.current_version_id,
                    Assertion.graph_id == report.graph_id,
                    Assertion.deleted_at.is_(None),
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
            select(func.count(func.distinct(ReportEvent.id)))
            .select_from(ReportEvent)
            .join(Assertion, Assertion.event_id == ReportEvent.id)
            .where(
                Assertion.report_version_id == report.current_version_id,
                Assertion.graph_id == report.graph_id,
                Assertion.deleted_at.is_(None),
                ReportEvent.deleted_at.is_(None),
                ReportEvent.review_status == "pending",
            )
        )
        or 0
    )
    section_totals["review_items"] = int(
        pending_entity_count
        + pending_assertion_count
        + pending_event_count
    )
    return {
        "id": report.id,
        "graph_id": report.graph_id,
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
            pending_entity_count
            + pending_assertion_count
            + pending_event_count
        ),
        "issued_at": _dt(report.issued_at),
        "received_at": _dt(report.received_at),
        "created_at": _dt(report.created_at),
        "version": (
            {
                "id": version.id,
                "version_number": version.version_number,
                "parser_version": version.parser_version,
                "pipeline_version": version.pipeline_version,
                "model_version": version.model_version,
                "prompt_version": version.prompt_version,
                "lexicon_version": version.lexicon_version,
                "ontology_version": version.ontology_version,
                "parse_metadata": version.parse_metadata or {},
                "parse_warnings": version.parse_warnings or [],
                "created_at": _dt(version.created_at),
            }
            if version
            else None
        ),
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
        "mentions": [_serialize_mention(db, item) for item in mentions],
        "assertions": [_serialize_assertion(db, item) for item in assertions],
        "events": [_serialize_event(db, item) for item in events],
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
    filters = [
        ReportChunk.report_id == report.id,
        ReportChunk.report_version_id == report.current_version_id,
    ]
    total = db.scalar(select(func.count(ReportChunk.id)).where(*filters)) or 0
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
        for item in db.scalars(
            select(ReportChunk)
            .where(*filters)
            .order_by(ReportChunk.chunk_index.asc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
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
    run = db.scalar(
        select(ExtractionRun)
        .where(
            ExtractionRun.report_version_id == report.current_version_id,
        )
        .order_by(ExtractionRun.created_at.desc())
        .limit(1)
    )
    filters = [
        EntityMention.report_id == report.id,
        EntityMention.report_version_id == report.current_version_id,
    ]
    if run is not None:
        filters.append(EntityMention.extraction_run_id == run.id)
    total = db.scalar(select(func.count(EntityMention.id)).where(*filters)) or 0
    entries = [
        _serialize_mention(db, item)
        for item in db.scalars(
            select(EntityMention)
            .where(*filters)
            .order_by(EntityMention.created_at.asc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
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
    entries = [
        _serialize_assertion(db, item)
        for item in db.scalars(
            select(Assertion)
            .where(*filters)
            .order_by(Assertion.occurred_at.desc(), Assertion.created_at.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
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
    statement = (
        select(ReportEvent)
        .join(Assertion, Assertion.event_id == ReportEvent.id)
        .where(
            Assertion.report_version_id == report.current_version_id,
            Assertion.graph_id == report.graph_id,
            Assertion.deleted_at.is_(None),
            ReportEvent.deleted_at.is_(None),
        )
        .distinct()
    )
    count_statement = (
        select(func.count(func.distinct(ReportEvent.id)))
        .select_from(ReportEvent)
        .join(Assertion, Assertion.event_id == ReportEvent.id)
        .where(
            Assertion.report_version_id == report.current_version_id,
            Assertion.graph_id == report.graph_id,
            Assertion.deleted_at.is_(None),
            ReportEvent.deleted_at.is_(None),
        )
    )
    total = db.scalar(count_statement) or 0
    entries = [
        _serialize_event(db, item)
        for item in db.scalars(
            statement.order_by(ReportEvent.time_start.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
    ]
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
        still_used = db.scalar(
            select(func.count(Assertion.id)).where(Assertion.event_id == event_id)
        )
        if not still_used:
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


def _serialize_mention(db: Session, mention: EntityMention) -> dict[str, Any]:
    entity = db.get(Entity, mention.entity_id) if mention.entity_id else None
    evidence = db.get(Evidence, mention.evidence_id)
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
        "quote": evidence.quote,
        "extraction_model": evidence.extraction_model,
        "extraction_version": evidence.extraction_version,
        "prompt_version": evidence.prompt_version,
        "lexicon_version": evidence.lexicon_version,
        "ontology_version": evidence.ontology_version,
    }


def _serialize_assertion(db: Session, assertion: Assertion) -> dict[str, Any]:
    subject = db.get(Entity, assertion.subject_entity_id)
    obj = (
        db.get(Entity, assertion.object_entity_id)
        if assertion.object_entity_id
        else None
    )
    predicate = db.get(Predicate, assertion.predicate_id)
    event = db.get(ReportEvent, assertion.event_id) if assertion.event_id else None
    evidence_ids = list(
        db.scalars(
            select(AssertionEvidence.evidence_id)
            .where(AssertionEvidence.assertion_id == assertion.id)
            .limit(20)
        ).all()
    )
    evidence = [
        _serialize_evidence(db.get(Evidence, evidence_id))
        for evidence_id in evidence_ids
    ]
    roles = [
        {
            "role_name": item.role_name,
            "entity_id": item.entity_id,
            "entity_name": (
                db.get(Entity, item.entity_id).canonical_name
                if item.entity_id and db.get(Entity, item.entity_id)
                else ""
            ),
            "value": item.value or {},
        }
        for item in db.scalars(
            select(AssertionRole).where(AssertionRole.assertion_id == assertion.id)
        ).all()
    ]
    return {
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
        "reported_source": assertion.reported_source,
        "certainty": assertion.certainty,
        "confidence": assertion.confidence,
        "credibility": assertion.credibility,
        "status": assertion.status,
        "evidence_count": assertion.evidence_count,
        "support_count": assertion.support_count,
        "contradict_count": assertion.contradict_count,
        "version": assertion.version,
        "graph_sync_status": assertion.graph_sync_status,
        "roles": roles,
        "evidence": evidence,
    }


def _serialize_event(db: Session, event: ReportEvent) -> dict[str, Any]:
    location = (
        db.get(Entity, event.location_entity_id) if event.location_entity_id else None
    )
    participants = [
        db.get(Entity, entity_id) for entity_id in event.participant_entity_ids or []
    ]
    return {
        "id": event.id,
        "graph_id": event.graph_id,
        "event_type": event.event_type,
        "title": event.title,
        "time_start": _dt(event.time_start),
        "time_end": _dt(event.time_end),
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
    }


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
        Entity.entity_type.in_(CANONICAL_ENTITY_TYPES),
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
        if status == "review":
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
            statement = statement.where(
                Entity.id.in_(
                    select(EntityMention.entity_id).where(
                        EntityMention.report_id.in_(visible)
                    )
                )
            )
    total = db.scalar(select(func.count()).select_from(statement.subquery())) or 0
    entities = list(
        db.scalars(
            statement.order_by(
                Entity.updated_at.desc(),
                Entity.canonical_name.asc(),
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
    )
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
        relation_count_filters = [
            Assertion.space_id == space_id,
            Assertion.graph_id == entity.graph_id,
            or_(
                Assertion.subject_entity_id == entity.id,
                Assertion.object_entity_id == entity.id,
            ),
        ]
        if visible is not None:
            mention_count_filters.append(EntityMention.report_id.in_(visible))
            relation_count_filters.append(
                Assertion.report_version_id.in_(
                    select(ReportVersion.id).where(ReportVersion.report_id.in_(visible))
                )
            )
        source_report_count = (
            db.scalar(
                select(func.count(func.distinct(EntityMention.report_id))).where(
                    *mention_count_filters
                )
            )
            or 0
        )
        relation_count = (
            db.scalar(select(func.count(Assertion.id)).where(*relation_count_filters))
            or 0
        )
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
    mentions = list(
        db.scalars(
            select(EntityMention)
            .where(*mention_filters)
            .order_by(EntityMention.created_at.desc())
            .limit(200)
        ).all()
    )
    if visible is not None and not mentions and entity.status != "merged":
        raise LookupError("实体不存在")
    provenance_filters = [
        EntityMention.space_id == space_id,
        EntityMention.entity_id == entity.id,
    ]
    if visible is not None:
        provenance_filters.append(EntityMention.report_id.in_(visible))
    provenance_mentions = list(
        db.scalars(
            select(EntityMention)
            .where(*provenance_filters)
            .order_by(EntityMention.created_at.desc())
            .limit(300)
        ).all()
    )
    attribute_evidence: dict[str, list[dict[str, Any]]] = {}
    stored_evidence = (entity.attributes_json or {}).get(
        "_attribute_evidence"
    )
    if isinstance(stored_evidence, dict):
        for attribute_name, entries in stored_evidence.items():
            if not isinstance(entries, list):
                continue
            values = attribute_evidence.setdefault(str(attribute_name), [])
            for entry in entries:
                evidence_id = (
                    entry.get("evidence_id")
                    if isinstance(entry, dict)
                    else ""
                )
                evidence = db.get(Evidence, evidence_id) if evidence_id else None
                serialized = _serialize_evidence(evidence)
                if (
                    serialized
                    and not any(
                        item.get("id") == serialized["id"] for item in values
                    )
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
        evidence = db.get(Evidence, mention.evidence_id)
        serialized = _serialize_evidence(evidence)
        if serialized is None:
            continue
        for attribute_name in (mention.attributes_json or {}):
            if attribute_name in reserved_attributes:
                continue
            values = attribute_evidence.setdefault(str(attribute_name), [])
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
    assertions = list(
        db.scalars(
            select(Assertion)
            .where(*assertion_filters)
            .order_by(Assertion.occurred_at.desc())
            .limit(200)
        ).all()
    )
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
    decisions = list(
        db.scalars(
            select(EntityResolutionDecision)
            .where(
                EntityResolutionDecision.source_entity_id == entity.id,
                EntityResolutionDecision.graph_id == entity.graph_id,
            )
            .order_by(EntityResolutionDecision.created_at.desc())
            .limit(1)
        ).all()
    )
    candidate_rows = list(
        db.scalars(
            select(EntityResolutionCandidate)
            .where(
                EntityResolutionCandidate.space_id == space_id,
                EntityResolutionCandidate.graph_id == entity.graph_id,
                EntityResolutionCandidate.source_entity_id == entity.id,
            )
            .order_by(
                EntityResolutionCandidate.created_at.desc(),
                EntityResolutionCandidate.rank.asc(),
                EntityResolutionCandidate.total_score.desc(),
            )
            .limit(200)
        ).all()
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
        if key != "_attribute_evidence"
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
        "mentions": [_serialize_mention(db, item) for item in mentions],
        "assertions": [_serialize_assertion(db, item) for item in assertions],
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
    predicate: str = "",
    subject_entity_id: str = "",
    object_entity_id: str = "",
    status: str = "",
    q: str = "",
    graph_id: str = "",
    start_at: datetime | None = None,
    end_at: datetime | None = None,
) -> dict[str, Any]:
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
    if status:
        statement = statement.where(Assertion.status == status)
    else:
        statement = statement.where(Assertion.status == "published")
    if start_at:
        statement = statement.where(
            or_(
                Assertion.occurred_at >= start_at,
                Assertion.valid_to >= start_at,
            )
        )
    if end_at:
        statement = statement.where(
            or_(
                Assertion.occurred_at <= end_at,
                Assertion.valid_from <= end_at,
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
    total = db.scalar(select(func.count()).select_from(statement.subquery())) or 0
    assertions = list(
        db.scalars(
            statement.order_by(
                Assertion.occurred_at.desc(),
                Assertion.created_at.desc(),
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
    )
    return _page_result(
        [_serialize_assertion(db, item) for item in assertions],
        page=page,
        page_size=page_size,
        total=int(total),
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
    q: str = "",
    status: str = "",
    graph_id: str = "",
    start_at: datetime | None = None,
    end_at: datetime | None = None,
) -> dict[str, Any]:
    statement = select(ReportEvent).where(
        ReportEvent.space_id == space_id,
        ReportEvent.deleted_at.is_(None),
    )
    if graph_id:
        statement = statement.where(ReportEvent.graph_id == graph_id)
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
            ReportEvent.id.in_(
                select(Assertion.event_id)
                .join(
                    ReportVersion,
                    ReportVersion.id == Assertion.report_version_id,
                )
                .where(
                    ReportVersion.report_id.in_(visible),
                    Assertion.event_id.is_not(None),
                )
            )
        )
    if q.strip():
        statement = statement.where(ReportEvent.title.ilike(f"%{q.strip()}%"))
    if status:
        statement = statement.where(ReportEvent.review_status == status)
    else:
        statement = statement.where(ReportEvent.review_status == "approved")
    if start_at:
        statement = statement.where(ReportEvent.time_end >= start_at)
    if end_at:
        statement = statement.where(ReportEvent.time_start <= end_at)
    total = db.scalar(select(func.count()).select_from(statement.subquery())) or 0
    events = list(
        db.scalars(
            statement.order_by(
                ReportEvent.time_start.desc(),
                ReportEvent.created_at.desc(),
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
    )
    return _page_result(
        [_serialize_event(db, item) for item in events],
        page=page,
        page_size=page_size,
        total=int(total),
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


def timeline(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    report_id: str = "",
    graph_id: str = "",
    start_at: datetime | None = None,
    end_at: datetime | None = None,
) -> dict[str, Any]:
    assertion_statement = select(Assertion).where(
        Assertion.space_id == space_id,
        Assertion.status == "published",
        Assertion.deleted_at.is_(None),
    )
    if graph_id:
        assertion_statement = assertion_statement.where(Assertion.graph_id == graph_id)
    if report_id:
        report = get_report(
            db,
            space_id=space_id,
            report_id=report_id,
            viewer=viewer,
        )
        assertion_statement = assertion_statement.where(
            Assertion.report_version_id.in_(
                select(ReportVersion.id).where(ReportVersion.report_id == report.id)
            )
        )
    else:
        visible = _report_ids_from_clause(db, space_id=space_id, viewer=viewer)
        if graph_id:
            visible = _graph_report_ids(
                db,
                space_id=space_id,
                viewer=viewer,
                graph_id=graph_id,
            )
        if visible is not None:
            assertion_statement = assertion_statement.where(
                Assertion.report_version_id.in_(
                    select(ReportVersion.id).where(ReportVersion.report_id.in_(visible))
                )
            )
    if start_at:
        assertion_statement = assertion_statement.where(Assertion.valid_to >= start_at)
    if end_at:
        assertion_statement = assertion_statement.where(Assertion.valid_from <= end_at)
    assertions = list(
        db.scalars(
            assertion_statement.order_by(Assertion.occurred_at.asc()).limit(1000)
        ).all()
    )
    items = []
    seen_events: set[str] = set()
    for assertion in assertions:
        assertion_start = assertion.occurred_at or assertion.valid_from
        assertion_end = assertion.valid_to or assertion.occurred_at
        if assertion.event_id and assertion.event_id not in seen_events:
            seen_events.add(assertion.event_id)
            event = db.get(ReportEvent, assertion.event_id)
            if event:
                event_start = event.time_start or assertion_start
                event_end = event.time_end or assertion_end
                if event_start is not None or event_end is not None:
                    items.append(
                        {
                            "kind": "event",
                            "id": event.id,
                            "title": event.title,
                            "start": _dt(event_start),
                            "end": _dt(event_end),
                            "granularity": (
                                event.time_granularity
                                if event.time_start is not None
                                else assertion.time_granularity
                            ),
                            "confidence": event.confidence,
                            "status": event.review_status,
                        }
                    )
        if assertion_start is not None or assertion_end is not None:
            items.append(
                {
                    "kind": "assertion",
                    "id": assertion.id,
                    "title": _assertion_title(db, assertion),
                    "start": _dt(assertion_start),
                    "end": _dt(assertion_end),
                    "occurred_at": _dt(assertion.occurred_at),
                    "observed_at": _dt(assertion.observed_at),
                    "reported_at": _dt(assertion.reported_at),
                    "processed_at": _dt(assertion.processed_at),
                    "lower_bound": _dt(assertion.lower_bound),
                    "upper_bound": _dt(assertion.upper_bound),
                    "granularity": assertion.time_granularity,
                    "time_raw_text": assertion.time_raw_text,
                    "modality": assertion.modality,
                    "source_stance": assertion.source_stance,
                    "confidence": assertion.confidence,
                    "status": assertion.status,
                }
            )
    items.sort(key=lambda item: item.get("start") or "")
    return {"entries": items, "total": len(items), "next_cursor": None}


def _assertion_title(db: Session, assertion: Assertion) -> str:
    subject = db.get(Entity, assertion.subject_entity_id)
    obj = (
        db.get(Entity, assertion.object_entity_id)
        if assertion.object_entity_id
        else None
    )
    predicate = db.get(Predicate, assertion.predicate_id)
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
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    graph_adapter: GraphProjectionAdapter | None = None,
) -> dict[str, Any]:
    entity = db.get(Entity, entity_id)
    if (
        entity is None
        or entity.space_id != space_id
        or entity.deleted_at is not None
        or (graph_id and entity.graph_id != graph_id)
        or entity.entity_type not in GRAPH_ENTITY_TYPES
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
        {"published", "review", "candidate"} if include_unreviewed else {"published"}
    )
    relation_type_set = set(relation_types)
    entity_by_id: dict[str, Entity] = {entity.id: entity}
    hop_by_id: dict[str, int] = {entity.id: 0}
    frontier = {entity.id}
    selected_assertions: dict[str, Assertion] = {}
    scan_limit = GRAPH_SUBGRAPH_SCAN_LIMIT
    scan_limit_hit = False
    for depth in range(1, max(1, min(3, hops)) + 1):
        if not frontier:
            break
        edge_filters = [
            Assertion.space_id == space_id,
            Assertion.graph_id == entity.graph_id,
            Assertion.status.in_(allowed_statuses),
            Assertion.deleted_at.is_(None),
            or_(
                Assertion.subject_entity_id.in_(frontier),
                Assertion.object_entity_id.in_(frontier),
            ),
        ]
        if mode != "evidence":
            edge_filters.append(Assertion.confidence >= 0.72)
        if relation_type_set:
            edge_filters.append(
                Assertion.predicate_id.in_(
                    select(Predicate.id).where(
                        Predicate.space_id == space_id,
                        Predicate.canonical_name.in_(relation_type_set),
                    )
                )
            )
        if start_at:
            edge_filters.append(Assertion.valid_to >= start_at)
        if end_at:
            edge_filters.append(Assertion.valid_from <= end_at)
        if visible is not None:
            edge_filters.append(
                Assertion.report_version_id.in_(
                    select(ReportVersion.id).where(ReportVersion.report_id.in_(visible))
                )
            )
        edges = list(
            db.scalars(
                select(Assertion)
                .where(*edge_filters)
                .order_by(Assertion.confidence.desc())
                .limit(scan_limit)
            ).all()
        )
        if len(edges) >= scan_limit:
            scan_limit_hit = True
        boundary_ids: set[str] = set()
        for edge in edges:
            selected_assertions[edge.id] = edge
            if edge.subject_entity_id:
                boundary_ids.add(edge.subject_entity_id)
            if edge.object_entity_id:
                boundary_ids.add(edge.object_entity_id)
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
    for assertion in selected_assertions.values():
        if not assertion.event_id or assertion.event_id in event_by_id:
            continue
        event = db.get(ReportEvent, assertion.event_id)
        if (
            event is not None
            and event.graph_id == entity.graph_id
            and _graph_event_is_visible(
                event,
                include_unreviewed=include_unreviewed,
            )
        ):
            event_by_id[event.id] = event
            hop_by_id[event.id] = min(
                hop_by_id.get(assertion.subject_entity_id, 1),
                hop_by_id.get(assertion.object_entity_id or "", 1),
            )
    context_only_event_ids: set[str] = set()
    for event in db.scalars(
        select(ReportEvent).where(
            ReportEvent.space_id == space_id,
            ReportEvent.graph_id == entity.graph_id,
            ReportEvent.deleted_at.is_(None),
        )
    ).all():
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

    node_data: dict[str, dict[str, Any]] = {}
    for item in entity_by_id.values():
        node_data[item.id] = {
            "id": item.id,
            "kind": "entity",
            "label": item.canonical_name,
            "entity_type": item.entity_type,
            "status": item.status,
            "confidence": item.confidence,
        }
    for item in event_by_id.values():
        node_data[item.id] = {
            "id": item.id,
            "kind": "event",
            "label": item.title,
            "entity_type": "Event",
            "status": item.review_status,
            "confidence": item.confidence,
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
        endpoints = {
            value
            for value in (
                assertion.subject_entity_id,
                assertion.object_entity_id,
                assertion.event_id,
            )
            if value
        }
        if endpoints.intersection(seed_ids):
            page_assertions.append(assertion)
            rendered_ids.update(endpoint for endpoint in endpoints if endpoint in node_data)

    graph_edges: list[dict[str, Any]] = []
    for assertion in page_assertions:
        predicate = db.get(Predicate, assertion.predicate_id)
        target = assertion.object_entity_id or assertion.event_id
        if assertion.subject_entity_id not in rendered_ids or (
            target and target not in rendered_ids
        ):
            continue
        graph_edges.append(
            {
                "id": assertion.id,
                "source": assertion.subject_entity_id,
                "target": target,
                "label": predicate.canonical_name if predicate else "",
                "predicate_id": assertion.predicate_id,
                "assertion_id": assertion.id,
                "event_id": assertion.event_id,
                "kind": (
                    "event"
                    if assertion.event_id and not assertion.object_entity_id
                    else "inferred"
                    if assertion.confidence < 0.85
                    else "direct"
                ),
                "occurred_at": _dt(assertion.occurred_at),
                "valid_from": _dt(assertion.valid_from),
                "valid_to": _dt(assertion.valid_to),
                "modality": assertion.modality,
                "confidence": assertion.confidence,
                "status": assertion.status,
            }
        )
        if (
            assertion.object_entity_id
            and assertion.event_id
            and assertion.event_id in rendered_ids
        ):
            graph_edges.append(
                {
                    "id": f"{assertion.id}:event-context:{assertion.event_id}",
                    "source": assertion.subject_entity_id,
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
                        "事件地点" if linked_id == event.location_entity_id else "参与事件"
                    ),
                    "predicate_id": "",
                    "assertion_id": "",
                    "event_id": event_id,
                    "kind": "event",
                    "occurred_at": _dt(event.time_start),
                    "valid_from": _dt(event.time_start),
                    "valid_to": _dt(event.time_end),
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
            node_data[assertion_node_id] = {
                "id": assertion_node_id,
                "kind": "assertion",
                "label": _assertion_title(db, assertion),
                "entity_type": "Assertion",
                "status": assertion.status,
                "confidence": assertion.confidence,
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
                            "OBJECT" if assertion.object_entity_id else "REFERS_TO_EVENT"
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
                for association in db.scalars(
                    select(AssertionEvidence).where(
                        AssertionEvidence.assertion_id == assertion.id
                    )
                ).all():
                    evidence_ids.add(association.evidence_id)
                    evidence_edges.append(
                        {
                            "id": f"{assertion.id}:evidence:{association.evidence_id}",
                            "source": assertion_node_id,
                            "target": association.evidence_id,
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
        for evidence_id in evidence_ids:
            evidence = db.get(Evidence, evidence_id)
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
        if node_id in rendered_ids and node_id in node_data
    ]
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
    context_node_ids = sorted(
        rendered_ids.difference(seed_ids),
        key=lambda node_id: (0 if node_id == entity.id else 1, node_id),
    )
    return {
        "root_entity_id": entity_id,
        "nodes": page_nodes,
        "edges": [
            edge
            for edge in graph_edges
            if edge.get("source") in rendered_ids
            and (
                not edge.get("target")
                or edge.get("target") in rendered_ids
            )
        ],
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
        "truncated": scan_limit_hit,
        "scan_limit_hit": scan_limit_hit,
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
    start_at: datetime | None = None,
    end_at: datetime | None = None,
) -> dict[str, Any]:
    resolved_page = max(1, page)
    resolved_page_size = max(1, min(500, page_size or max_nodes))
    report_ids = _graph_report_ids(
        db,
        space_id=space_id,
        viewer=viewer,
        graph_id=graph_id,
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
    if not report_ids:
        return {
            "root_entity_id": "",
            "nodes": [],
            "edges": [],
            "truncated": False,
            "page": resolved_page,
            "page_size": resolved_page_size,
            "total_nodes": 0,
            "total_pages": 0,
            "has_previous": False,
            "has_next": False,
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
        {"published", "review", "candidate"} if include_unreviewed else {"published"}
    )
    allowed_entity_statuses = (
        {"active", "candidate"} if include_unreviewed else {"active"}
    )
    entity_mentions = select(EntityMention.entity_id).where(
        EntityMention.report_id.in_(report_ids),
        EntityMention.entity_id.is_not(None),
    )
    entity_statement = (
        select(Entity)
        .where(
            Entity.space_id == space_id,
            Entity.graph_id == graph_id,
            Entity.deleted_at.is_(None),
            Entity.status.in_(allowed_entity_statuses),
            Entity.entity_type.in_(GRAPH_ENTITY_TYPES),
            Entity.canonical_name.notin_(GENERIC_GRAPH_ENTITY_LABELS),
            Entity.id.in_(entity_mentions),
        )
        .order_by(Entity.confidence.desc(), Entity.updated_at.desc())
    )
    if not include_unreviewed:
        entity_statement = entity_statement.where(
            Entity.review_status == "approved"
        )
    entities = list(db.scalars(entity_statement).all())

    assertion_filters = [
        Assertion.space_id == space_id,
        Assertion.graph_id == graph_id,
        Assertion.deleted_at.is_(None),
        Assertion.status.in_(allowed_statuses),
        Assertion.report_version_id.in_(
            select(ReportVersion.id).where(ReportVersion.report_id.in_(report_ids))
        ),
    ]
    if mode != "evidence":
        assertion_filters.append(Assertion.confidence >= 0.72)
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
    if start_at:
        assertion_filters.append(Assertion.valid_to >= start_at)
    if end_at:
        assertion_filters.append(Assertion.valid_from <= end_at)
    assertions = list(
        db.scalars(
            select(Assertion)
            .where(*assertion_filters)
            .order_by(Assertion.confidence.desc(), Assertion.created_at.desc())
        ).all()
    )
    endpoint_ids = {
        value
        for assertion in assertions
        for value in (
            assertion.subject_entity_id,
            assertion.object_entity_id,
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
        }
        for entity in entities
    }
    event_ids = {
        assertion.event_id
        for assertion in assertions
        if assertion.event_id and assertion.event_id not in nodes_by_id
    }
    for event_id in event_ids:
        event = db.get(ReportEvent, event_id)
        if event is None or event.deleted_at is not None:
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
        }
    context_only_event_ids: set[str] = set()
    for event in db.scalars(
        select(ReportEvent).where(
            ReportEvent.space_id == space_id,
            ReportEvent.graph_id == graph_id,
            ReportEvent.deleted_at.is_(None),
        )
    ).all():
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
        }
        context_only_event_ids.add(event.id)

    edges: list[dict[str, Any]] = []
    selected_assertions: list[Assertion] = []
    for assertion in assertions:
        target = assertion.object_entity_id or assertion.event_id
        if assertion.subject_entity_id not in nodes_by_id or (
            target and target not in nodes_by_id
        ):
            continue
        predicate = db.get(Predicate, assertion.predicate_id)
        selected_assertions.append(assertion)
        edges.append(
            {
                "id": assertion.id,
                "source": assertion.subject_entity_id,
                "target": target,
                "label": predicate.canonical_name if predicate else "",
                "predicate_id": assertion.predicate_id,
                "assertion_id": assertion.id,
                "event_id": assertion.event_id,
                "kind": (
                    "event"
                    if assertion.event_id and not assertion.object_entity_id
                    else "inferred"
                    if assertion.confidence < 0.85
                    else "direct"
                ),
                "occurred_at": _dt(assertion.occurred_at),
                "valid_from": _dt(assertion.valid_from),
                "valid_to": _dt(assertion.valid_to),
                "modality": assertion.modality,
                "confidence": assertion.confidence,
                "status": assertion.status,
            }
        )
        if assertion.object_entity_id and assertion.event_id:
            edges.append(
                {
                    "id": f"{assertion.id}:event-context:{assertion.event_id}",
                    "source": assertion.subject_entity_id,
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
    for event_id in context_only_event_ids:
        event = db.get(ReportEvent, event_id)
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
        for linked_id in dict.fromkeys(linked_ids):
            edges.append(
                {
                    "id": f"{linked_id}:event-context:{event_id}",
                    "source": linked_id,
                    "target": event_id,
                    "label": (
                        "事件地点" if linked_id == event.location_entity_id else "参与事件"
                    ),
                    "predicate_id": "",
                    "assertion_id": "",
                    "event_id": event_id,
                    "kind": "event",
                    "occurred_at": _dt(event.time_start),
                    "valid_from": _dt(event.time_start),
                    "valid_to": _dt(event.time_end),
                    "modality": "actual",
                    "confidence": event.confidence,
                    "status": event.review_status,
                    "support_count": 1,
                    "assertion_ids": [],
                }
            )

    if mode == "evidence" and evidence_depth != "summary":
        edges = []
        evidence_ids = (
            {
                association.evidence_id
                for assertion in selected_assertions
                for association in db.scalars(
                    select(AssertionEvidence).where(
                        AssertionEvidence.assertion_id == assertion.id
                    )
                ).all()
            }
            if evidence_depth == "evidence"
            else set()
        )
        report_cache: dict[str, Report] = {}
        for evidence_id in evidence_ids:
            evidence = db.get(Evidence, evidence_id)
            if evidence is None:
                continue
            chunk = db.get(ReportChunk, evidence.chunk_id)
            report = report_cache.get(evidence.report_id) or db.get(
                Report,
                evidence.report_id,
            )
            if report is not None:
                report_cache[report.id] = report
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
        for assertion in selected_assertions:
            nodes_by_id[assertion.id] = {
                "id": assertion.id,
                "kind": "assertion",
                "label": _assertion_title(db, assertion),
                "entity_type": "Assertion",
                "status": assertion.status,
                "confidence": assertion.confidence,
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
            if assertion.object_entity_id and assertion.event_id:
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
                for association in db.scalars(
                    select(AssertionEvidence).where(
                        AssertionEvidence.assertion_id == assertion.id
                    )
                ).all():
                    edges.append(
                        {
                            "id": f"{assertion.id}:evidence:{association.evidence_id}",
                            "source": assertion.id,
                            "target": association.evidence_id,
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
        node["id"]
        for node in ordered_nodes
        if node["kind"] in {"entity", "event"}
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
    nodes = [node for node in ordered_nodes if node["id"] in rendered_ids]
    allowed_ids = rendered_ids
    edges = [
        edge
        for edge in edges
        if edge["source"] in allowed_ids
        and (not edge["target"] or edge["target"] in allowed_ids)
    ]
    return {
        "root_entity_id": "",
        "nodes": nodes,
        "edges": edges,
        "truncated": False,
        "page": resolved_page,
        "page_size": resolved_page_size,
        "total_nodes": total_nodes,
        "total_pages": total_pages,
        "has_previous": resolved_page > 1,
        "has_next": resolved_page < total_pages,
        "seed_node_ids": sorted(seed_ids),
        "context_node_ids": sorted(rendered_ids.difference(seed_ids)),
        "seed_node_count": len(seed_ids),
        "rendered_node_count": len(nodes),
        "scan_limit_hit": False,
        "mode": mode,
        "evidence_depth": evidence_depth,
        "projection": {
            "lag_seconds": sync.lag_seconds,
            "failed": sync.failed + sync.dead_letter,
            "degraded": sync.failed + sync.dead_letter > 0,
        },
    }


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
    sources = list(
        db.scalars(
            select(Entity)
            .where(*filters)
            .order_by(Entity.created_at.desc(), Entity.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
    )
    entries: list[dict[str, Any]] = []
    for source in sources:
        candidates = list(
            db.scalars(
                select(EntityResolutionCandidate)
                .where(
                    EntityResolutionCandidate.space_id == space_id,
                    EntityResolutionCandidate.graph_id == graph_id,
                    EntityResolutionCandidate.source_entity_id == source.id,
                    EntityResolutionCandidate.candidate_entity_id != source.id,
                    EntityResolutionCandidate.total_score >= MEDIUM_THRESHOLD,
                )
                .order_by(
                    EntityResolutionCandidate.rank.asc(),
                    EntityResolutionCandidate.total_score.desc(),
                )
            ).all()
        )
        decision = db.scalar(
            select(EntityResolutionDecision)
            .where(
                EntityResolutionDecision.space_id == space_id,
                EntityResolutionDecision.graph_id == graph_id,
                EntityResolutionDecision.source_entity_id == source.id,
                or_(
                    EntityResolutionDecision.selected_entity_id.is_(None),
                    EntityResolutionDecision.selected_entity_id != source.id,
                ),
            )
            .order_by(EntityResolutionDecision.created_at.desc())
            .limit(1)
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
                    for item in candidates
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
) -> dict[str, Any]:
    source = db.scalar(
        select(Entity)
        .where(Entity.id == payload.source_entity_id)
        .with_for_update()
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
        decision = db.scalar(
            select(EntityResolutionDecision)
            .where(
                EntityResolutionDecision.source_entity_id == source.id,
                EntityResolutionDecision.selected_entity_id == candidate.id,
            )
            .order_by(EntityResolutionDecision.created_at.desc())
            .limit(1)
        )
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
        filters.append(
            EventAlignment.source_event_id.in_(
                select(Assertion.event_id)
                .join(
                    ReportVersion,
                    ReportVersion.id == Assertion.report_version_id,
                )
                .where(
                    Assertion.space_id == space_id,
                    ReportVersion.report_id.in_(visible),
                    Assertion.event_id.is_not(None),
                )
            )
        )
    total = db.scalar(select(func.count(EventAlignment.id)).where(*filters)) or 0
    rows = list(
        db.scalars(
            select(EventAlignment)
            .where(*filters)
            .order_by(EventAlignment.created_at.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
    )
    entries = []
    for item in rows:
        source = db.get(ReportEvent, item.source_event_id)
        target = db.get(ReportEvent, item.target_event_id)
        entries.append(
            {
                "id": item.id,
                "graph_id": item.graph_id,
                "source_event": _serialize_event(db, source) if source else None,
                "target_event": _serialize_event(db, target) if target else None,
                "same_event": item.same_event,
                "method": item.method,
                "score": item.score,
                "rationale": item.rationale,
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
    alignment = db.get(EventAlignment, payload.alignment_id)
    if (
        alignment is None
        or alignment.space_id != space_id
        or alignment.graph_id != graph_id
        or alignment.review_status != "pending"
    ):
        raise LookupError("待审核事件对齐不存在")
    source = db.get(ReportEvent, alignment.source_event_id)
    target = db.get(ReportEvent, alignment.target_event_id)
    if source is None or target is None:
        raise LookupError("事件对齐目标不存在")
    report = _find_report_for_target(
        db,
        target_type="event",
        target_id=source.id,
    )
    if not can_review_report(db, report, viewer):
        raise PermissionError("无权审核事件对齐")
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
        alignment.rationale = (
            f"{alignment.rationale}；人工确认：{payload.reason}"
        )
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
        alignment.rationale = (
            f"{alignment.rationale}；人工驳回：{payload.reason}"
        )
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
) -> Report:
    if target_type == "entity":
        mention = db.scalar(
            select(EntityMention)
            .where(EntityMention.entity_id == target_id)
            .order_by(EntityMention.created_at.desc())
            .limit(1)
        )
        report_id = mention.report_id if mention else ""
    elif target_type in {"assertion", "time"}:
        assertion = db.get(Assertion, target_id)
        version = (
            db.get(ReportVersion, assertion.report_version_id) if assertion else None
        )
        report_id = version.report_id if version else ""
    elif target_type == "event":
        assertion = db.scalar(
            select(Assertion).where(Assertion.event_id == target_id).limit(1)
        )
        version = (
            db.get(ReportVersion, assertion.report_version_id) if assertion else None
        )
        report_id = version.report_id if version else ""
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
    if payload.target_type == "entity":
        target = db.get(Entity, payload.target_id)
        if target is None:
            raise LookupError("实体不存在")
        previous_status = target.review_status
        _apply_entity_correction(db, target, payload)
        if payload.decision in {"approve", "publish"}:
            target.review_status = "approved"
            target.status = "active"
            new_status = "approved"
            target.version += 1
            _queue_entity(db, target, space_id=space_id)
        elif payload.decision in {"reject", "withdraw"}:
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
        elif payload.decision.startswith("correct"):
            target.review_status = "pending"
            target.status = "candidate"
            new_status = "candidate"
            target.version += 1
    elif payload.target_type in {"assertion", "time"}:
        target = db.get(Assertion, payload.target_id)
        if target is None:
            raise LookupError("关系事实不存在")
        previous_status = target.status
        _apply_assertion_correction(db, target, payload)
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
        target = db.get(ReportEvent, payload.target_id)
        if target is None:
            raise LookupError("事件不存在")
        previous_status = target.review_status
        _apply_event_correction(db, target, payload)
        if payload.decision in {"approve", "publish"}:
            target.review_status = "approved"
            target.status = "active"
            new_status = "approved"
            target.version += 1
            _queue_event(db, target, space_id=space_id)
        elif payload.decision in {"reject", "withdraw"}:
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
        elif payload.decision.startswith("correct"):
            target.review_status = "pending"
            target.status = "candidate"
            new_status = "candidate"
            target.version += 1
    elif payload.target_type == "publish":
        target = db.get(Assertion, payload.target_id)
        if target is None:
            raise LookupError("发布目标不存在")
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
    for field in ("modality", "source_stance", "time_granularity", "timezone"):
        value = correction.get(field)
        if isinstance(value, str) and value:
            setattr(assertion, field, value)
    credibility = correction.get("credibility")
    if isinstance(credibility, (int, float)):
        assertion.credibility = max(0.0, min(1.0, float(credibility)))


def _apply_entity_correction(
    db: Session,
    entity: Entity,
    payload: ReviewRequest,
) -> None:
    correction = payload.correction
    if not correction:
        return
    old_name = entity.canonical_name
    new_type = str(correction.get("entity_type") or entity.entity_type)
    new_name = str(correction.get("canonical_name") or entity.canonical_name)
    if new_type not in ENTITY_TYPES:
        raise ValueError(f"不支持的实体类型：{new_type}")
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
    for field in ("time_start", "time_end"):
        value = correction.get(field)
        if isinstance(value, str) and value:
            setattr(event, field, _parse_datetime(value))
    location_entity_id = correction.get("location_entity_id")
    if isinstance(location_entity_id, str):
        event.location_entity_id = location_entity_id or None
    title = correction.get("title")
    if isinstance(title, str) and title.strip():
        event.title = title.strip()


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
    latest = db.scalar(
        select(TermLexicon)
        .where(
            TermLexicon.space_id == space_id,
            TermLexicon.scope == "default",
        )
        .order_by(TermLexicon.version.desc())
    )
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
    before = {
        "source_name": source.canonical_name,
        "target_name": target.canonical_name,
        "mention_count": len(mentions),
        "relation_count": relation_count,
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
    terms = list(
        db.scalars(
            select(TermLexicon)
            .where(*filters)
            .order_by(
                TermLexicon.surface_form.asc(),
                TermLexicon.version.desc(),
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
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
            for item in db.scalars(
                select(GraphProjectionVersion)
                .where(
                    GraphProjectionVersion.space_id == space_id,
                    GraphProjectionVersion.graph_id == graph_id,
                )
                .order_by(GraphProjectionVersion.started_at.desc())
                .limit(20)
            ).all()
        ],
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
        for item in db.scalars(
            select(GraphDeadLetter)
            .where(*filters)
            .order_by(GraphDeadLetter.created_at.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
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
        for item in db.scalars(
            select(AuditLog)
            .where(*filters)
            .order_by(AuditLog.created_at.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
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
        for item in db.scalars(
            select(HardCase)
            .where(*filters)
            .order_by(HardCase.created_at.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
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
