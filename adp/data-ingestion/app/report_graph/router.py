from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
import hashlib
import json
import logging
import mimetypes
from pathlib import Path
import threading
import time
from typing import Annotated, Any, Literal
from urllib.parse import quote
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    File,
    Form,
    HTTPException,
    Query,
    Request,
    UploadFile,
    Response,
)
from sqlalchemy import func, select, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from ..config import MAX_UPLOAD_BYTES
from ..database import current_space_id, get_db, session_for_space
from ..file_inspector import inspect_file
from ..homogeneous_zip import expand_homogeneous_zip
from ..models import utc_now
from ..runtime_metrics import increment, observe_ms
from ..storage import storage
from .adapter_rules import (
    ADAPTER_RULE_FORMAT,
    compile_adapter_rule,
    compile_adapter_rule_metadata,
    compile_natural_language_adapter_draft,
    looks_like_adapter_rule,
)
from .agent_rules import (
    AGENT_RULE_FORMAT,
    AgentRuleError,
    compile_agent_rule,
    looks_like_agent_rule,
)
from .cache import (
    GRAPH_QUERY_CACHE,
    all_stats,
    graph_cache_generation,
    invalidate_graph_query_cache,
)
from .document import ParsedDocument, parse_report_file, segment_document
from .derivation import (
    DERIVATION_RULE_FORMAT,
    cleanup_derived_relations,
    compile_derivation_rule,
    list_derived_states,
    looks_like_derivation_rule,
    recompute_derived_states,
)
from .graph_projection import (
    activate_projection_version,
    active_projection_version,
    BKNRestGraphProjectionAdapter,
    current_projection_version,
    GraphProjectionAdapter,
    OutboxProcessResult,
    process_outbox,
    rebuild_projection,
    replay_dead_letter,
    stage_projection_delta,
)
from .lexicon import PREDICATE_ALIASES, predicate_surfaces
from .location_repair import repair_duplicate_locations
from .locks import graph_write_guard
from .mapping_drafts import build_spreadsheet_mapping_rule
from .model_adapter import (
    OpenAICompatibleEntityReranker,
    OpenAICompatibleStructuredRunner,
    PlatformModelUnavailable,
    resolve_platform_model,
)
from ..query_safety import ordered_models
from .models import (
    Assertion,
    Entity,
    ExtractionRuleProfile,
    ExtractionRun,
    GraphOutbox,
    GraphProjectionSyncHistory,
    GraphProjectionVersion,
    Predicate,
    Report,
    ReportChunk,
    ReportDerivedState,
    ReportEvent,
    ReportVersion,
)
from .repository import (
    create_term,
    compare_extraction_runs,
    create_manual_assertion,
    create_manual_entity,
    current_report_run,
    assertion_detail,
    create_hard_case,
    create_graph_collection,
    decide_review,
    decide_entity_alignment,
    decide_event_alignment,
    delete_graph_collection,
    delete_manual_assertion,
    delete_manual_assertions_batch,
    delete_manual_entity,
    delete_report,
    entity_detail,
    event_detail,
    evidence_detail,
    fact_revisions,
    get_report,
    graph_overview,
    list_assertions,
    list_audit_logs,
    list_dead_letters,
    list_entities,
    list_entity_alignments,
    list_event_alignments,
    list_events,
    list_graph_collections,
    list_graph_collection_versions,
    list_hard_cases,
    list_reports,
    list_terms,
    merge_entities,
    projection_history,
    reconcile_projection,
    report_acls,
    report_assertions_page,
    report_chunks_page,
    report_detail,
    report_events_page,
    report_mentions_page,
    replace_event_identity,
    resolve_hard_case,
    restore_graph_collection,
    set_report_acl,
    split_entity,
    soft_delete_graph_collection,
    subgraph,
    sync_overview,
    timeline,
    update_term,
    update_manual_assertion,
    update_manual_entity,
)
from .schemas import (
    CANONICAL_ENTITY_TYPES,
    ENTITY_TYPES,
    AdapterRuleDraftRequest,
    CancelRunRequest,
    EntityAlignmentDecisionRequest,
    EntityMergeRequest,
    EntitySplitRequest,
    EventReplacementRequest,
    EventAlignmentDecisionRequest,
    LexiconEntryInput,
    ManualAssertionBatchDeleteRequest,
    ManualAssertionCreateRequest,
    ManualAssertionUpdateRequest,
    ManualEntityCreateRequest,
    ManualEntityUpdateRequest,
    OutboxProcessRequest as OutboxRequest,
    RebuildRequest,
    ReportAclRequest,
    ReportGraphCollectionRequest,
    ReviewBatchRequest,
    ReviewRequest,
    HardCaseRequest,
    ReportIngestOptions,
    RuleCopyRequest,
    SpreadsheetMappingDraftRequest,
)
from .security import (
    audit,
    can_review_report,
    can_view_audit,
    can_export_report,
    require_internal_business_actor,
    viewer_from_request,
)
from .rules import (
    RULE_MODE_AGENT,
    RULE_MODE_NO_AGENT,
    VALID_TABLE_TYPES,
    RuleSelection,
    copy_rule_profile,
    create_rule_profile,
    delete_rule_profile,
    normalize_rule_mode,
    normalize_table_type,
    resolve_rule_profile,
    rule_catalog,
    rule_profile_payload,
    rule_selection_prompt_content,
    rule_template_package,
    validate_rule_selection_for_input,
)
from .structured_rules import (
    STRUCTURED_RULE_FORMAT,
    compile_structured_rule,
    parse_structured_rule_document,
    structured_rule_metadata,
)
from .unified_rules import (
    CATEGORY_ADAPTERS,
    CATEGORY_FILE_TYPES,
    compile_unified_rule,
    looks_like_unified_rule,
    normalize_target_category,
)
from .extractor import (
    ExtractionBundle,
    RuleBasedExtractor,
    apply_structured_rule_pack,
)
from .sync_coordinator import GRAPH_SYNC_COORDINATOR
from .service import (
    REPORT_PIPE_CODE,
    create_report_run,
    process_extraction_run,
    retry_extraction_run,
)
from .template import PIPELINE_VERSION, REPORT_GRAPH_PIPELINE_TEMPLATE
from ..task_executors import (
    QueueCapacityError,
    run_report_task,
    run_upload_parse,
    submit_report_extraction,
)
from ..upload_names import safe_upload_filename


router = APIRouter(prefix="/api/report-graph", tags=["report-graph"])
logger = logging.getLogger(__name__)
MAX_SOURCE_TEXT_CHARS = 500_000
MAX_SOURCE_TEXT_DEFAULT_CHARS = 200_000
MAX_SOURCE_TEXT_CHUNKS = 200


@contextmanager
def _report_extraction_guard(
    db: Session,
    *,
    space_id: str,
    run_id: str,
):
    run = db.get(ExtractionRun, run_id)
    report = db.get(Report, run.report_id) if run is not None else None
    if report is None:
        raise LookupError("报文不存在")
    with graph_write_guard(
        db,
        space_id=space_id,
        graph_id=report.graph_id,
        owner_key=f"compat:{run_id}:{threading.get_ident()}",
    ):
        yield


def _adapter(
    db: Session | None = None,
    space_id: str = "",
    graph_id: str = "default",
    access_token: str = "",
) -> GraphProjectionAdapter:
    active = (
        active_projection_version(db, space_id=space_id, graph_id=graph_id)
        if db is not None and space_id
        else None
    )
    if active is not None:
        return BKNRestGraphProjectionAdapter(
            space_id=space_id,
            graph_id=graph_id,
            projection_version=(
                active.storage_version
                or current_projection_version(
                    db,
                    space_id=space_id,
                    graph_id=graph_id,
                )
            ),
            resource_id=active.resource_id,
            access_token=access_token,
        )
    return BKNRestGraphProjectionAdapter(
        space_id=space_id,
        graph_id=graph_id,
        projection_version=current_projection_version(
            db,
            space_id=space_id,
            graph_id=graph_id,
        )
        if db is not None
        else "live",
        access_token=access_token,
    )


def _request_access_token(request: Request) -> str:
    caller = getattr(request.state, "caller", None)
    return str(getattr(caller, "access_token", "") or "")


@contextmanager
def _projection_sync_guard(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    owner_key: str = "",
):
    # Projection sync has its own advisory lock namespace. It serializes
    # concurrent sync workers for one graph without blocking extraction
    # persistence, which uses the graph write lock.
    with graph_write_guard(
        db,
        space_id=space_id,
        graph_id=f"__projection_sync__:{graph_id or 'default'}",
        owner_key=(
            owner_key
            or f"projection-sync:{graph_id}:{threading.get_ident()}:{time.time_ns()}"
        ),
    ):
        yield


def _process_outbox(
    db: Session,
    adapter: GraphProjectionAdapter,
    **kwargs: Any,
) -> OutboxProcessResult:
    graph_id = str(
        kwargs.pop("graph_id", "")
        or getattr(adapter, "graph_id", "")
        or "default"
    )
    space_id = str(kwargs.get("space_id") or "")

    def execute() -> OutboxProcessResult:
        try:
            return process_outbox(db, adapter, **kwargs)
        finally:
            close = getattr(adapter, "close", None)
            if callable(close):
                close()

    if space_id:
        with _projection_sync_guard(
            db,
            space_id=space_id,
            graph_id=graph_id,
            owner_key=f"outbox:{space_id}:{graph_id}:{time.time_ns()}",
        ):
            # Wait for the advisory lock before reading/claiming outbox rows so
            # MySQL REPEATABLE READ cannot reuse a stale snapshot.
            db.commit()
            return execute()
    return execute()


def current_graph_id(request: Request) -> str:
    value = str(getattr(request.state, "data_graph_id", "")).strip()
    if not value:
        value = request.headers.get("x-data-ingestion-graph", "").strip()
    return value or "default"


def _report_in_current_graph(
    request: Request,
    db: Session,
    report_id: str,
) -> Report:
    report = db.get(Report, report_id)
    if (
        report is None
        or report.space_id != current_space_id(request)
        or report.graph_id != current_graph_id(request)
        or report.deleted_at is not None
    ):
        raise HTTPException(status_code=404, detail="报文不存在")
    return report


async def _resolve_model_or_error(
    request: Request,
    *,
    model_id: str = "",
    model_name: str = "",
):
    try:
        return await resolve_platform_model(
            _request_access_token(request),
            model_id=model_id,
            model_name=model_name,
        )
    except PlatformModelUnavailable as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


def _parse_datetime(
    value: str,
    field: str,
    *,
    timezone: str = "Asia/Shanghai",
) -> datetime | None:
    if not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise HTTPException(
            status_code=400,
            detail=f"{field} 必须是 ISO 8601 时间",
        ) from error
    if parsed.tzinfo is None:
        try:
            parsed = parsed.replace(tzinfo=ZoneInfo(timezone))
        except ZoneInfoNotFoundError as error:
            raise HTTPException(
                status_code=400,
                detail=f"不支持的时区：{timezone}",
            ) from error
    return parsed.astimezone(UTC)


async def _read_upload(file: UploadFile) -> bytes:
    chunks: list[bytes] = []
    total = 0
    while chunk := await file.read(1024 * 1024):
        total += len(chunk)
        if total > MAX_UPLOAD_BYTES:
            raise HTTPException(status_code=413, detail="文件超过上传大小限制")
        chunks.append(chunk)
    return b"".join(chunks)


def _lookup_error(error: Exception) -> HTTPException:
    if isinstance(error, HTTPException):
        return error
    if isinstance(error, OperationalError):
        logger.warning("report graph database operation failed: %s", error)
        return HTTPException(
            status_code=503,
            detail="图谱数据库查询繁忙，请稍后重试",
        )
    if isinstance(error, FileNotFoundError):
        return HTTPException(status_code=404, detail="原始报文不存在")
    if isinstance(error, LookupError):
        return HTTPException(status_code=404, detail=str(error))
    if isinstance(error, PermissionError):
        return HTTPException(status_code=403, detail=str(error))
    if isinstance(error, ValueError):
        return HTTPException(status_code=400, detail=str(error))
    return HTTPException(
        status_code=500,
        detail=f"{type(error).__name__}: {error}",
    )


def _sync_projection_now_unlocked(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    access_token: str,
    limit: int = 1000,
    trigger: str = "auto",
    run_ids: tuple[str, ...] = (),
    batch_key: str = "",
    history_id: str = "",
    worker_id: str = "report-graph:auto-sync",
    max_attempts: int | None = None,
) -> OutboxProcessResult:
    projection_version = current_projection_version(
        db,
        space_id=space_id,
        graph_id=graph_id,
    )
    history = (
        db.get(GraphProjectionSyncHistory, history_id)
        if history_id
        else None
    )
    if history is None and batch_key:
        history = db.scalar(
            select(GraphProjectionSyncHistory)
            .where(
                GraphProjectionSyncHistory.space_id == space_id,
                GraphProjectionSyncHistory.graph_id == graph_id,
                GraphProjectionSyncHistory.batch_key == batch_key,
            )
            .order_by(GraphProjectionSyncHistory.created_at.desc())
            .limit(1)
        )
    if history is None:
        history = GraphProjectionSyncHistory(
            space_id=space_id,
            graph_id=graph_id,
            projection_version=projection_version,
            trigger=trigger,
            batch_key=batch_key,
            run_ids=list(run_ids),
            status="running",
            started_at=utc_now(),
        )
        db.add(history)
    else:
        history.projection_version = projection_version
        history.trigger = trigger or history.trigger
        history.run_ids = list(run_ids) or list(history.run_ids or [])
        history.status = "running"
        history.started_at = utc_now()
        history.finished_at = None
        history.error_message = ""
        history.reason = ""
    db.flush()

    def finish_history(result: OutboxProcessResult) -> OutboxProcessResult:
        history.processed = result.processed
        history.succeeded = result.succeeded
        history.skipped = result.skipped
        history.failed = result.failed
        history.dead_lettered = result.dead_lettered
        history.deferred = result.deferred
        history.reason = result.reason or ""
        history.status = (
            "failed"
            if result.failed or result.dead_lettered
            else "partial"
            if result.deferred
            else "completed"
        )
        history.finished_at = utc_now()
        db.commit()
        return result

    if not access_token.strip():
        has_deferred = db.scalar(
            select(GraphOutbox.id)
            .where(
                GraphOutbox.space_id == space_id,
                GraphOutbox.graph_id == graph_id,
                GraphOutbox.projection_version == projection_version,
                GraphOutbox.status.in_(("pending", "processing", "failed")),
            )
            .limit(1)
        )
        invalidate_graph_query_cache(space_id, graph_id or "default")
        return finish_history(
            OutboxProcessResult(
                processed=0,
                succeeded=0,
                skipped=0,
                failed=0,
                dead_lettered=0,
                deferred=1 if has_deferred else 0,
                reason="graph_projection_auth_required",
            )
        )
    process_kwargs: dict[str, Any] = {}
    if max_attempts is not None:
        process_kwargs["max_attempts"] = max_attempts
    history_id = history.id
    try:
        result = _process_outbox(
            db,
            _adapter(db, space_id, graph_id, access_token),
            space_id=space_id,
            projection_version=projection_version,
            limit=limit,
            worker_id=worker_id,
            graph_id=graph_id or "default",
            **process_kwargs,
        )
    except Exception as error:
        db.rollback()
        failed_history = db.get(GraphProjectionSyncHistory, history_id)
        if failed_history is not None:
            failed_history.status = "failed"
            failed_history.error_message = (
                f"{type(error).__name__}: {error}"
            )[:4000]
            failed_history.finished_at = utc_now()
            db.commit()
        raise
    invalidate_graph_query_cache(space_id, graph_id or "default")
    return finish_history(result)


def _sync_projection_now(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    access_token: str,
    limit: int = 1000,
    trigger: str = "auto",
    run_ids: tuple[str, ...] = (),
    batch_key: str = "",
    history_id: str = "",
    worker_id: str = "report-graph:auto-sync",
    max_attempts: int | None = None,
) -> OutboxProcessResult:
    with _projection_sync_guard(
        db,
        space_id=space_id,
        graph_id=graph_id or "default",
        owner_key=f"projection-sync:{space_id}:{graph_id}:{time.time_ns()}",
    ):
        # End any transaction opened before waiting for the distributed lock.
        db.commit()
        return _sync_projection_now_unlocked(
            db,
            space_id=space_id,
            graph_id=graph_id,
            access_token=access_token,
            limit=limit,
            trigger=trigger,
            run_ids=run_ids,
            batch_key=batch_key,
            history_id=history_id,
            worker_id=worker_id,
            max_attempts=max_attempts,
        )


def _graph_cache_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return tuple(_graph_cache_value(item) for item in value)
    if isinstance(value, dict):
        return tuple(
            sorted((str(key), _graph_cache_value(item)) for key, item in value.items())
        )
    return value


def _cached_graph_query(
    name: str,
    *,
    db: Session,
    request: Request,
    graph_id: str,
    params: dict[str, Any],
    factory,
) -> dict[str, Any]:
    space_id = current_space_id(request)
    viewer = viewer_from_request(request)
    key = (
        name,
        id(db.get_bind()),
        space_id,
        graph_id or "default",
        graph_cache_generation(space_id, graph_id),
        viewer.subject,
        viewer.is_admin,
        tuple(sorted(viewer.roles)),
        tuple(sorted(viewer.permissions)),
        _graph_cache_value(params),
    )
    started = time.perf_counter()
    try:
        result = GRAPH_QUERY_CACHE.get_or_create(key, factory)
    finally:
        duration_ms = (time.perf_counter() - started) * 1000
        increment("report_graph_query_requests")
        observe_ms(f"report_graph_query_{name}_ms", duration_ms)
        if duration_ms >= 1000:
            logger.warning(
                "slow report graph query name=%s space_id=%s graph_id=%s duration_ms=%.1f",
                name,
                space_id,
                graph_id or "default",
                duration_ms,
            )
    return result


def _graph_payload_with_derived(
    payload: dict[str, Any],
    *,
    db: Session,
    request: Request,
    graph_id: str,
) -> dict[str, Any]:
    enriched = dict(payload)
    space_id = current_space_id(request)
    viewer = viewer_from_request(request)
    cache_key = (
        "derived_states",
        id(db.get_bind()),
        space_id,
        graph_id,
        graph_cache_generation(space_id, graph_id),
        viewer.subject,
        viewer.is_admin,
    )
    enriched["derived_states"] = GRAPH_QUERY_CACHE.get_or_create(
        cache_key,
        lambda: [
            item
            for item in list_derived_states(
                db,
                space_id=space_id,
                graph_id=graph_id,
                limit=500,
            )
            if item.get("status") in {"inferred", "derived", "verified"}
            and item.get("review_status") != "rejected"
        ],
    )
    return enriched


def _run_coalesced_graph_sync(
    space_id: str,
    graph_id: str,
    access_token: str,
    run_ids: tuple[str, ...],
) -> None:
    db = session_for_space(space_id)
    try:
        batch_key = hashlib.sha256(
            json.dumps(
                sorted(run_ids),
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()
        sync_result = _sync_projection_now(
            db,
            space_id=space_id,
            graph_id=graph_id or "default",
            access_token=access_token,
            trigger="extract",
            run_ids=run_ids,
            batch_key=batch_key,
        )
        for run_id in run_ids:
            run = db.get(ExtractionRun, run_id)
            if run is None:
                continue
            stage_status = dict(run.stage_status or {})
            stage_status["graph_sync"] = {
                **sync_result.__dict__,
                "coalesced_run_count": len(run_ids),
            }
            run.stage_status = stage_status
        db.commit()
        invalidate_graph_query_cache(space_id, graph_id or "default")
    finally:
        db.close()


def _schedule_graph_sync(
    *,
    space_id: str,
    graph_id: str,
    access_token: str,
    run_id: str,
) -> None:
    GRAPH_SYNC_COORDINATOR.schedule(
        space_id=space_id,
        graph_id=graph_id or "default",
        access_token=access_token,
        run_id=run_id,
        callback=_run_coalesced_graph_sync,
    )


def _review_sync_payload(
    db: Session,
    *,
    request: Request,
) -> dict[str, Any]:
    try:
        space_id = current_space_id(request)
        graph_id = current_graph_id(request)
        with graph_write_guard(
            db,
            space_id=space_id,
            graph_id=graph_id,
            owner_key=f"review-derivation:{graph_id}:{time.time_ns()}",
        ):
            recompute_derived_states(
                db,
                space_id=space_id,
                graph_id=graph_id,
            )
            db.commit()
        result = _sync_projection_now(
            db,
            space_id=space_id,
            graph_id=graph_id,
            access_token=_request_access_token(request),
            trigger="review",
        )
        return dict(result.__dict__)
    except Exception as error:
        logger.exception("review saved but graph projection sync failed")
        return {
            "processed": 0,
            "succeeded": 0,
            "skipped": 0,
            "failed": 0,
            "dead_lettered": 0,
            "deferred": 0,
            "reason": "graph_projection_sync_error",
            "error": f"{type(error).__name__}: {error}",
        }


def _run_background(
    *,
    space_id: str,
    run_id: str,
    graph_id: str = "",
    model_runner=None,
    reranker=None,
    timezone: str,
    access_token: str,
) -> None:
    from ..task_executors import db_write_slot

    db = session_for_space(space_id)
    try:
        process_extraction_run(
            db,
            run_id=run_id,
            space_id=space_id,
            model_runner=model_runner,
            reranker=reranker,
            timezone=timezone,
        )
        run = db.get(ExtractionRun, run_id)
        report = db.get(Report, run.report_id) if run is not None else None
        resolved_graph_id = graph_id or (
            report.graph_id if report is not None else "default"
        )
        with graph_write_guard(
            db,
            space_id=space_id,
            graph_id=resolved_graph_id,
            owner_key=f"{run_id}:derivation",
        ), db_write_slot():
            derivation_result = recompute_derived_states(
                db,
                space_id=space_id,
                graph_id=resolved_graph_id,
            )
            if run is not None:
                stage_status = dict(run.stage_status or {})
                stage_status["derivation"] = derivation_result
                run.stage_status = stage_status
            db.commit()
            invalidate_graph_query_cache(space_id, resolved_graph_id)
        _schedule_graph_sync(
            space_id=space_id,
            graph_id=resolved_graph_id,
            access_token=access_token,
            run_id=run_id,
        )
    finally:
        try:
            status_run = db.get(ExtractionRun, run_id)
            if status_run is not None:
                from ..bulk_batch_service import sync_extraction_run_bulk_item

                synced = sync_extraction_run_bulk_item(db, status_run)
                if synced is not None:
                    db.commit()
        except Exception:
            db.rollback()
        db.close()


@router.get("/status")
def status(
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    graph_id = current_graph_id(request)
    return {
        "pipeline_code": REPORT_PIPE_CODE,
        "pipeline_version": PIPELINE_VERSION,
        "entity_types": ENTITY_TYPES,
        "predicates": sorted(PREDICATE_ALIASES),
        "cache": all_stats(),
        "report_count": db.query(Report)
        .filter(Report.space_id == space_id, Report.graph_id == graph_id)
        .count(),
        "entity_count": db.query(Entity)
        .filter(Entity.space_id == space_id, Entity.graph_id == graph_id)
        .count(),
        "assertion_count": db.query(Assertion)
        .filter(Assertion.space_id == space_id, Assertion.graph_id == graph_id)
        .count(),
        "event_count": db.query(ReportEvent)
        .filter(ReportEvent.space_id == space_id, ReportEvent.graph_id == graph_id)
        .count(),
        "time": utc_now().isoformat(),
    }


@router.get("/graph-status")
def graph_status(
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    graph_id = current_graph_id(request)
    active_runs = int(
        db.scalar(
            select(func.count(ExtractionRun.id))
            .join(Report, Report.id == ExtractionRun.report_id)
            .where(
                ExtractionRun.space_id == space_id,
                Report.graph_id == graph_id,
                ExtractionRun.status.in_(("running", "cancelling")),
            )
        )
        or 0
    )
    queued_runs = int(
        db.scalar(
            select(func.count(ExtractionRun.id))
            .join(Report, Report.id == ExtractionRun.report_id)
            .where(
                ExtractionRun.space_id == space_id,
                Report.graph_id == graph_id,
                ExtractionRun.status == "queued",
            )
        )
        or 0
    )
    pending_outbox = int(
        db.scalar(
            select(func.count(GraphOutbox.id)).where(
                GraphOutbox.space_id == space_id,
                GraphOutbox.graph_id == graph_id,
                GraphOutbox.status.in_(("pending", "processing", "failed")),
            )
        )
        or 0
    )
    graph_version = db.scalar(
        select(func.max(GraphOutbox.created_at)).where(
            GraphOutbox.space_id == space_id,
            GraphOutbox.graph_id == graph_id,
        )
    )
    derived_version = db.scalar(
        select(func.max(ReportDerivedState.calculated_at)).where(
            ReportDerivedState.space_id == space_id,
            ReportDerivedState.graph_id == graph_id,
            ReportDerivedState.deleted_at.is_(None),
        )
    )
    if derived_version is not None and (
        graph_version is None or derived_version > graph_version
    ):
        graph_version = derived_version
    latest_completed_at = db.scalar(
        select(func.max(ExtractionRun.finished_at))
        .join(Report, Report.id == ExtractionRun.report_id)
        .where(
            ExtractionRun.space_id == space_id,
            Report.graph_id == graph_id,
            ExtractionRun.status.in_(("success", "success_with_warnings")),
        )
    )
    latest_failed_at = db.scalar(
        select(func.max(ExtractionRun.finished_at))
        .join(Report, Report.id == ExtractionRun.report_id)
        .where(
            ExtractionRun.space_id == space_id,
            Report.graph_id == graph_id,
            ExtractionRun.status == "failed",
        )
    )
    return {
        "space_id": space_id,
        "graph_id": graph_id,
        "active_runs": active_runs,
        "queued_runs": queued_runs,
        "pending_outbox": pending_outbox,
        "syncing": pending_outbox > 0,
        "graph_version": graph_version.isoformat() if graph_version else "",
        "latest_completed_at": latest_completed_at.isoformat()
        if latest_completed_at
        else "",
        "latest_failed_at": latest_failed_at.isoformat() if latest_failed_at else "",
        "updated_at": utc_now().isoformat(),
    }


@router.get("/derived-states")
def derived_states(
    request: Request,
    status_filter: Annotated[str, Query(alias="status")] = "",
    subject_entity_id: str = "",
    limit: int = 200,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    items = list_derived_states(
        db,
        space_id=current_space_id(request),
        graph_id=current_graph_id(request),
        status=status_filter,
        subject_entity_id=subject_entity_id,
        limit=limit,
    )
    return {"items": items, "total": len(items)}


@router.post("/derived-states/recompute")
def recompute_graph_derived_states(
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    graph_id = current_graph_id(request)
    with graph_write_guard(
        db,
        space_id=space_id,
        graph_id=graph_id,
        owner_key=f"recompute:{graph_id}:{time.time_ns()}",
    ):
        result = recompute_derived_states(
            db,
            space_id=space_id,
            graph_id=graph_id,
        )
        db.commit()
        invalidate_graph_query_cache(space_id, graph_id)
    return {
        **result,
        "items": list_derived_states(
            db,
            space_id=space_id,
            graph_id=graph_id,
        ),
    }


@router.post("/locations/repair")
def repair_locations(
    request: Request,
    apply: bool = False,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    require_internal_business_actor(request)
    space_id = current_space_id(request)
    graph_id = current_graph_id(request)
    with graph_write_guard(
        db,
        space_id=space_id,
        graph_id=graph_id,
        owner_key=f"location-repair:{graph_id}:{time.time_ns()}",
    ):
        result = repair_duplicate_locations(
            db,
            space_id=space_id,
            graph_id=graph_id,
            apply=apply,
        )
    if apply:
        invalidate_graph_query_cache(space_id, graph_id)
        _schedule_graph_sync(
            space_id=space_id,
            graph_id=graph_id,
            access_token=_request_access_token(request),
            run_id="",
        )
    return result


@router.post("/relations/derived-cleanup")
def cleanup_derived_relation_route(
    request: Request,
    apply: bool = False,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    require_internal_business_actor(request)
    space_id = current_space_id(request)
    graph_id = current_graph_id(request)
    with graph_write_guard(
        db,
        space_id=space_id,
        graph_id=graph_id,
        owner_key=f"derived-cleanup:{graph_id}:{time.time_ns()}",
    ):
        result = cleanup_derived_relations(
            db,
            space_id=space_id,
            graph_id=graph_id,
            apply=apply,
        )
        if apply:
            audit(
                db,
                space_id=space_id,
                viewer=viewer_from_request(request),
                action="report.relations.derived_cleanup",
                target_type="graph",
                target_id=graph_id,
                detail={
                    "candidate_count": result.get("candidate_count", 0),
                    "assertion_count": result.get("assertion_count", 0),
                },
            )
            db.commit()
    if apply:
        invalidate_graph_query_cache(space_id, graph_id)
        _schedule_graph_sync(
            space_id=space_id,
            graph_id=graph_id,
            access_token=_request_access_token(request),
            run_id="",
        )
    return result


@router.get("/capabilities")
def capabilities(
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    graph_id = current_graph_id(request)
    stored_entity_types = [
        item
        for item in db.scalars(
            select(Entity.entity_type)
            .where(
                Entity.space_id == space_id,
                Entity.graph_id == graph_id,
                Entity.deleted_at.is_(None),
            )
            .distinct()
            .order_by(Entity.entity_type.asc())
        ).all()
        if item
    ]
    predicates = list(
        db.scalars(
            select(Predicate)
            .where(Predicate.space_id == space_id)
            .order_by(Predicate.canonical_name.asc())
        ).all()
    )
    return {
        "pipeline": REPORT_GRAPH_PIPELINE_TEMPLATE,
        "entity_types": list(dict.fromkeys([*ENTITY_TYPES, *stored_entity_types])),
        "graph_entity_types": list(
            dict.fromkeys(
                [
                    *CANONICAL_ENTITY_TYPES,
                    *(
                        item
                        for item in stored_entity_types
                        if item not in ENTITY_TYPES
                    ),
                ]
            )
        ),
        "predicates": [
            {
                "id": item.id,
                "name": item.canonical_name,
                "inverse_predicate_id": item.inverse_predicate_id,
                "source_types": item.source_type_constraint or [],
                "target_types": item.target_type_constraint or [],
                "review_status": item.review_status,
            }
            for item in predicates
        ],
        "predicate_surfaces": predicate_surfaces(),
        "rule_priority": ["explicit_user", "default", "builtin_fallback"],
        "rule_modes": [RULE_MODE_AGENT, RULE_MODE_NO_AGENT],
        "table_types": list(VALID_TABLE_TYPES),
        "rule_adapters": [
            "document_text",
            "shooting_bulletin",
            "annotated_image",
            "spreadsheet_table",
            "derivation",
        ],
    }


@router.get("/rules")
def rules(
    request: Request,
    mode: Annotated[str, Query(pattern="^(agent|no_agent)?$")] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return rule_catalog(
            db,
            space_id=current_space_id(request),
            mode=normalize_rule_mode(mode) if mode else "",
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


@router.post("/rules", status_code=201)
async def upload_rule(
    request: Request,
    file: Annotated[UploadFile, File()],
    name: Annotated[str, Form()] = "",
    confirmed_adapter_draft: Annotated[bool, Form()] = False,
    source_rule_profile_id: Annotated[str, Form()] = "",
    rule_mode: Annotated[str, Form()] = "",
    table_type: Annotated[str, Form()] = "",
    target_category: Annotated[str, Form()] = "",
    header_fingerprint: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    filename = safe_upload_filename(file.filename or "", "rules.md")
    suffix = Path(filename).suffix.lower()
    structured_upload = suffix in {".json", ".yaml", ".yml"}
    if suffix not in {".txt", ".md", ".docx", ".pdf", ".json", ".yaml", ".yml"}:
        raise HTTPException(
            status_code=400,
            detail="抽取规则只接受 TXT、MD、DOCX、PDF、JSON、YAML 或 YML",
        )
    content = await _read_upload(file)
    try:
        requested_mode = (
            normalize_rule_mode(rule_mode) if rule_mode.strip() else ""
        )
        resolved_table_type = normalize_table_type(table_type)
        normalized_target_category = normalize_target_category(
            target_category,
            allow_empty=True,
        )
        normalized_fingerprint = header_fingerprint.strip()[:128]
        is_unified = structured_upload and looks_like_unified_rule(content)
        is_adapter = structured_upload and looks_like_adapter_rule(content)
        is_derivation = structured_upload and looks_like_derivation_rule(content)
        is_agent_rule = structured_upload and looks_like_agent_rule(content)
        if is_unified:
            if confirmed_adapter_draft:
                raise ValueError("统一 v2 模板不能标记为旧版自然语言适配器草稿")
            compiled_unified = compile_unified_rule(content, file_name=filename)
            resolved_mode = compiled_unified.document.rule_mode
            if requested_mode and requested_mode != resolved_mode:
                raise ValueError(
                    f"规则文件声明的模式为 {resolved_mode}，"
                    f"与当前上传模式 {requested_mode} 不一致"
                )
            if normalized_target_category and (
                normalized_target_category != compiled_unified.document.target_category
            ):
                raise ValueError(
                    f"规则文件目标类型为 {compiled_unified.document.target_category}，"
                    f"与当前上传类型 {normalized_target_category} 不一致"
                )
            declared_table_type = compiled_unified.document.table_type or ""
            if resolved_table_type and resolved_table_type != declared_table_type:
                raise ValueError(
                    f"规则文件的表格类型为 {declared_table_type or '空'}，"
                    f"与当前选择 {resolved_table_type} 不一致"
                )
            resolved_table_type = declared_table_type
            stored_content = compiled_unified.internal_content
            stored_name = compiled_unified.document.name
            media_type = "application/json"
            metadata = {
                **compiled_unified.metadata,
                "header_fingerprint": normalized_fingerprint,
                "target_category": compiled_unified.document.target_category,
            }
        elif is_adapter:
            compiled_adapter = compile_adapter_rule(content, file_name=filename)
            content_mode = compiled_adapter.document.rule_mode or ""
            inferred_mode = content_mode or (
                RULE_MODE_AGENT
                if confirmed_adapter_draft
                else RULE_MODE_NO_AGENT
            )
            resolved_mode = requested_mode or inferred_mode
            if content_mode and content_mode != resolved_mode:
                raise ValueError(
                    f"规则文件声明的模式为 {content_mode}，"
                    f"与当前上传模式 {resolved_mode} 不一致"
                )
            if confirmed_adapter_draft and resolved_mode != RULE_MODE_AGENT:
                raise ValueError("已确认的自然语言适配器草稿只能保存为 Agent 规则")
            if resolved_table_type and compiled_adapter.adapter != resolved_table_type:
                raise ValueError(
                    f"规则适配器为 {compiled_adapter.adapter}，"
                    f"与表格类型 {resolved_table_type} 不一致"
                )
            if compiled_adapter.adapter in {"shooting_bulletin", "spreadsheet_table"}:
                resolved_table_type = (
                    resolved_table_type or compiled_adapter.adapter
                )
            stored_content = compiled_adapter.normalized_content
            stored_name = name.strip() or compiled_adapter.document.name
            media_type = "application/json"
            metadata = {
                **compiled_adapter.metadata,
                "rule_mode": resolved_mode,
                "rule_modes": [resolved_mode],
                "agent_compatible": resolved_mode == RULE_MODE_AGENT,
                "no_agent_compatible": resolved_mode == RULE_MODE_NO_AGENT,
                "table_type": resolved_table_type,
                "header_fingerprint": normalized_fingerprint,
                "confirmed_adapter_draft": bool(confirmed_adapter_draft),
                "confirmed_from_profile_id": source_rule_profile_id.strip(),
            }
            source_profile = None
            if source_rule_profile_id.strip():
                source_profile = db.get(
                    ExtractionRuleProfile,
                    source_rule_profile_id.strip(),
                )
                if source_profile is not None and source_profile.space_id == current_space_id(request):
                    metadata["source_rule_version"] = (
                        f"user-rule-{source_profile.id}-v{source_profile.version}"
                    )
                    metadata["source_rule_checksum"] = source_profile.checksum
            if confirmed_adapter_draft and (
                source_profile is None
                or source_profile.space_id != current_space_id(request)
                or str((source_profile.metadata_json or {}).get("rule_format") or "")
                != "natural_language"
            ):
                raise ValueError(
                    "确认适配器草稿时必须关联同一空间内原自然语言规则"
                )
        elif is_agent_rule:
            if requested_mode and requested_mode != RULE_MODE_AGENT:
                raise ValueError("Agent 规则只能保存在 Agent 规则库")
            compiled_agent = compile_agent_rule(content, file_name=filename)
            stored_content = compiled_agent.normalized_content
            stored_name = name.strip() or compiled_agent.document.name
            media_type = "application/json"
            metadata = {
                **compiled_agent.metadata,
                "rule_mode": RULE_MODE_AGENT,
                "rule_modes": [RULE_MODE_AGENT],
                "agent_compatible": True,
                "no_agent_compatible": False,
                "table_type": resolved_table_type
                or str(compiled_agent.document.table_type or ""),
                "header_fingerprint": normalized_fingerprint,
            }
            resolved_mode = RULE_MODE_AGENT
        elif is_derivation:
            resolved_mode = requested_mode or RULE_MODE_NO_AGENT
            compiled_derivation = compile_derivation_rule(content, file_name=filename)
            stored_content = compiled_derivation.normalized_content
            stored_name = name.strip() or compiled_derivation.document.name
            media_type = "application/json"
            metadata = {
                **compiled_derivation.metadata,
                "rule_mode": resolved_mode,
                "rule_modes": [resolved_mode],
                "agent_compatible": resolved_mode == RULE_MODE_AGENT,
                "no_agent_compatible": False,
                "table_type": "",
                "header_fingerprint": normalized_fingerprint,
            }
        elif structured_upload:
            if requested_mode and requested_mode != RULE_MODE_NO_AGENT:
                raise ValueError("structured-v1 普通文档规则只能保存在无 Agent 规则库")
            resolved_mode = RULE_MODE_NO_AGENT
            if resolved_table_type:
                raise ValueError("普通文档结构化规则不能声明表格类型")
            document, normalized_content = parse_structured_rule_document(
                content,
                file_name=filename,
            )
            pack = compile_structured_rule(normalized_content, file_name=filename)
            stored_content = normalized_content
            stored_name = name.strip() or document.name
            media_type = "application/json"
            metadata = {
                **structured_rule_metadata(pack),
                "rule_mode": RULE_MODE_NO_AGENT,
                "rule_modes": [RULE_MODE_NO_AGENT],
                "agent_compatible": False,
                "no_agent_compatible": True,
                "table_type": "",
                "header_fingerprint": normalized_fingerprint,
            }
        else:
            if requested_mode and requested_mode != RULE_MODE_AGENT:
                raise ValueError("自然语言规则只能保存在 Agent 规则库")
            resolved_mode = RULE_MODE_AGENT
            resolved_category = normalized_target_category or resolved_table_type or "document"
            if resolved_category not in CATEGORY_FILE_TYPES:
                raise ValueError("Agent 自然语言规则的目标文件类型无效")
            if resolved_category in {"shooting_bulletin", "spreadsheet_table"}:
                if resolved_table_type and resolved_table_type != resolved_category:
                    raise ValueError(
                        f"自然语言规则目标类型为 {resolved_category}，"
                        f"与当前表格类型 {resolved_table_type} 不一致"
                    )
                resolved_table_type = resolved_category
            elif resolved_table_type:
                raise ValueError("普通文档或图片自然语言规则不能声明表格类型")
            parsed = await run_upload_parse(parse_report_file, filename, content)
            stored_content = parsed.text
            stored_name = name.strip() or Path(filename).stem
            media_type = (
                parsed.media_type
                or mimetypes.guess_type(filename)[0]
                or "application/octet-stream"
            )
            metadata = {
                "rule_format": "natural_language",
                "no_agent_compatible": False,
                "agent_compatible": True,
                "rule_mode": RULE_MODE_AGENT,
                "rule_modes": [RULE_MODE_AGENT],
                "application_mode": "model_prompt",
                "target_category": resolved_category,
                "adapter": CATEGORY_ADAPTERS[resolved_category],
                "table_type": resolved_table_type,
                "applicable_file_types": list(CATEGORY_FILE_TYPES[resolved_category]),
            }
        profile = create_rule_profile(
            db,
            space_id=current_space_id(request),
            name=stored_name,
            file_name=filename,
            media_type=media_type,
            content=stored_content,
            created_by=viewer_from_request(request).subject,
            metadata_json=metadata,
            active=is_derivation or is_adapter or (
                is_unified and metadata.get("rule_format") == "adapter-v1"
            ),
        )
        audit(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            action="report.rules.upload",
            target_type="rule_profile",
            target_id=profile.id,
            detail={
                "name": profile.name,
                "checksum": profile.checksum,
                "rule_mode": resolved_mode,
                "table_type": resolved_table_type,
            },
        )
        db.commit()
        db.refresh(profile)
        return rule_profile_payload(profile)
    except Exception as error:
        db.rollback()
        raise _lookup_error(error) from error


@router.get("/rules/template")
def structured_rule_template(
    rule_format: Annotated[str, Query(pattern="^(yaml|json|md)$")] = "yaml",
    mode: Annotated[str, Query(pattern="^(agent|no_agent)?$")] = "",
) -> dict[str, Any]:
    try:
        return rule_template_package(
            "document",
            mode=normalize_rule_mode(mode, default=RULE_MODE_NO_AGENT),
            rule_format=rule_format,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


@router.get("/derivation-rules/template")
def derivation_rules_template(
    rule_format: Annotated[str, Query(pattern="^(yaml|json)$")] = "yaml",
    mode: Annotated[str, Query(pattern="^(agent|no_agent)?$")] = "",
) -> dict[str, Any]:
    return rule_template_package(
        "derivation",
        mode=normalize_rule_mode(mode, default=RULE_MODE_NO_AGENT),
        rule_format=rule_format,
    )


@router.get("/adapter-rules/template")
def adapter_rules_template(
    adapter: Annotated[
        str,
        Query(pattern="^(shooting_bulletin|annotated_image|spreadsheet_table)$"),
    ] = "shooting_bulletin",
    rule_format: Annotated[str, Query(pattern="^(yaml|json|md)$")] = "yaml",
    mode: Annotated[str, Query(pattern="^(agent|no_agent)?$")] = "",
) -> dict[str, Any]:
    try:
        return rule_template_package(
            adapter,
            mode=normalize_rule_mode(mode, default=RULE_MODE_NO_AGENT),
            rule_format=rule_format,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


@router.get("/rule-packages/{category}")
def rule_package_route(
    category: str,
    mode: Annotated[str, Query(pattern="^(agent|no_agent)$")] = RULE_MODE_NO_AGENT,
    rule_format: Annotated[str, Query(pattern="^(yaml|json|md)$")] = "yaml",
) -> dict[str, Any]:
    try:
        return rule_template_package(
            category,
            mode=normalize_rule_mode(mode),
            rule_format=rule_format,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


@router.post("/rules/spreadsheet-mapping-draft")
def spreadsheet_mapping_draft(
    payload: SpreadsheetMappingDraftRequest,
    request: Request,
) -> dict[str, Any]:
    require_internal_business_actor(request)
    try:
        return build_spreadsheet_mapping_rule(
            name=payload.name,
            pattern=payload.pattern,
            file_types=payload.file_types,
            sheets=payload.sheets,
            header_row=payload.header_row,
            headers=payload.headers,
            mapping=payload.mapping,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


@router.post("/rules/compile-adapter-draft")
def compile_adapter_draft_route(
    payload: AdapterRuleDraftRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    require_internal_business_actor(request)
    try:
        selection = resolve_rule_profile(
            db,
            space_id=current_space_id(request),
            profile_id=payload.rule_profile_id,
        )
        if selection.source != "user" or selection.rule_format != "natural_language":
            raise ValueError("只有用户上传的自然语言规则可以编译为适配器草稿")
        if selection.rule_mode != RULE_MODE_AGENT:
            raise ValueError("只有 Agent 模式的自然语言规则可以编译为适配器草稿")
        result = compile_natural_language_adapter_draft(
            selection.content,
            adapter=payload.adapter,
            name=payload.name or selection.name,
        )
    except Exception as error:
        raise _lookup_error(error) from error
    return {
        **result,
        "source_rule": {
            "profile_id": selection.rule_profile_id,
            "version": selection.version,
            "checksum": selection.checksum,
            "name": selection.name,
            "rule_mode": selection.rule_mode,
        },
    }


@router.post("/rules/{profile_id}/copy")
def copy_rule(
    profile_id: str,
    payload: RuleCopyRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    require_internal_business_actor(request)
    try:
        copied = copy_rule_profile(
            db,
            space_id=current_space_id(request),
            profile_id=profile_id,
            target_mode=payload.target_mode,
            created_by=viewer_from_request(request).subject,
        )
        audit(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            action="report.rules.copy",
            target_type="rule_profile",
            target_id=copied.id,
            detail={
                "source_profile_id": profile_id,
                "target_mode": payload.target_mode,
                "checksum": copied.checksum,
            },
        )
        db.commit()
        db.refresh(copied)
        return rule_profile_payload(copied)
    except Exception as error:
        db.rollback()
        raise _lookup_error(error) from error


def _adapter_preview_payload(
    *,
    filename: str,
    parsed: ParsedDocument,
    selection,
    compiled,
) -> dict[str, Any]:
    records = parsed.deterministic_records
    unique_entities = {
        (mention.entity_type, mention.surface)
        for item in records
        for mention in item.mentions
    }
    return {
        "filename": filename,
        "rule": {
            "profile_id": selection.rule_profile_id,
            "version": selection.version,
            "checksum": selection.checksum,
            "adapter": compiled.adapter,
            "application_mode": compiled.application_mode,
            "applicable_file_types": compiled.applicable_file_types,
            "rule_mode": getattr(selection, "rule_mode", RULE_MODE_NO_AGENT),
        },
        "metadata": parsed.metadata,
        "warnings": parsed.warnings,
        "counts": {
            "records": len(records),
            "mentions": sum(len(item.mentions) for item in records),
            "entities": len(unique_entities),
            "relations": sum(len(item.relations) for item in records),
            "events": sum(
                1 for item in records if getattr(item, "create_event", True)
            ),
            "dedup": int(parsed.metadata.get("dedup_count") or 0),
            "skipped_rows": int(parsed.metadata.get("skipped_row_count") or 0),
        },
        "samples": [
            {
                "record_id": item.record_id,
                "title": item.title,
                "location_key": item.location_key,
                "mentions": [
                    {
                        "surface": mention.surface,
                        "entity_type": mention.entity_type,
                        "attributes": mention.attributes,
                    }
                    for mention in item.mentions
                ],
                "relations": [
                    {
                        "predicate": relation.predicate_raw,
                        "subject_key": relation.subject_key,
                        "object_key": relation.object_key,
                    }
                    for relation in item.relations
                ],
            }
            for item in records[:20]
        ],
    }


def _structured_preview_payload(
    *,
    filename: str,
    parsed: ParsedDocument,
    selection,
    pack,
) -> dict[str, Any]:
    chunks = segment_document(parsed)
    extractor = RuleBasedExtractor([])
    mentions = []
    relations = []
    events = []
    sample_rows: list[dict[str, Any]] = []
    for chunk in chunks:
        base = (
            ExtractionBundle()
            if pack.application_mode == "replace"
            else extractor.extract(chunk)
        )
        bundle = apply_structured_rule_pack(base, chunk, pack)
        mentions.extend(bundle.mentions)
        relations.extend(bundle.relations)
        events.extend(bundle.events)
        if len(sample_rows) < 20:
            sample_rows.append(
                {
                    "record_id": f"chunk-{chunk.chunk_index + 1}",
                    "title": chunk.metadata.get("title_candidate") or filename,
                    "location_key": None,
                    "mentions": [
                        {
                            "surface": item.surface,
                            "entity_type": item.candidate_type,
                            "attributes": item.attributes,
                        }
                        for item in bundle.mentions[:30]
                    ],
                    "relations": [
                        {
                            "predicate": item.predicate_raw,
                            "subject_key": item.subject_mention_id,
                            "object_key": item.object_mention_id,
                        }
                        for item in bundle.relations[:30]
                    ],
                }
            )
    unique_entities = {
        (item.candidate_type, item.surface)
        for item in mentions
    }
    return {
        "filename": filename,
        "rule": {
            "profile_id": selection.rule_profile_id,
            "version": selection.version,
            "checksum": selection.checksum,
            "adapter": "document_text",
            "application_mode": pack.application_mode,
            "rule_mode": getattr(selection, "rule_mode", RULE_MODE_NO_AGENT),
            "applicable_file_types": [
                "txt",
                "md",
                "docx",
                "pdf",
                "zip",
            ],
        },
        "metadata": {
            **parsed.metadata,
            "parser": "structured-preview-v1",
            "chunk_count": len(chunks),
        },
        "warnings": parsed.warnings,
        "counts": {
            "records": len(chunks),
            "mentions": len(mentions),
            "entities": len(unique_entities),
            "relations": len(relations),
            "events": len(events),
            "dedup": 0,
            "skipped_rows": 0,
        },
        "samples": sample_rows,
    }


async def _run_rule_preview(
    db: Session,
    *,
    space_id: str,
    selection,
    filename: str,
    content: bytes,
) -> dict[str, Any]:
    if selection.rule_format == ADAPTER_RULE_FORMAT:
        compiled = compile_adapter_rule_metadata(
            db,
            space_id=space_id,
            rule_metadata={
                "source": "user",
                "profile_id": selection.rule_profile_id,
                "checksum": selection.checksum,
                "rule_format": ADAPTER_RULE_FORMAT,
                "content": selection.content,
                "file_name": str(selection.metadata.get("file_name") or ""),
            },
        )
        if compiled is None:
            compiled = compile_adapter_rule(selection.content)
        parsed = await run_upload_parse(
            parse_report_file,
            filename,
            content,
            adapter_rule=compiled,
        )
        return _adapter_preview_payload(
            filename=filename,
            parsed=parsed,
            selection=selection,
            compiled=compiled,
        )
    if selection.rule_format == STRUCTURED_RULE_FORMAT:
        pack = compile_structured_rule(selection.content)
        if pack.checksum != selection.checksum:
            raise ValueError("结构化规则校验值不一致，拒绝预览")
        parsed = await run_upload_parse(parse_report_file, filename, content)
        return _structured_preview_payload(
            filename=filename,
            parsed=parsed,
            selection=selection,
            pack=pack,
        )
    if selection.rule_format in {AGENT_RULE_FORMAT, "natural_language"}:
        target_category = str(selection.metadata.get("target_category") or "")
        if selection.rule_format == AGENT_RULE_FORMAT:
            target_category = compile_agent_rule(selection.content).document.target_category
        if target_category == "spreadsheet_table":
            inspection = await run_upload_parse(inspect_file, filename, content)
            rows = inspection.get("rows") if isinstance(inspection.get("rows"), list) else []
            columns = (
                inspection.get("columns")
                if isinstance(inspection.get("columns"), list)
                else []
            )
            return {
                "filename": filename,
                "rule": {
                    "profile_id": selection.rule_profile_id,
                    "version": selection.version,
                    "checksum": selection.checksum,
                    "adapter": "spreadsheet_table",
                    "application_mode": "model_prompt",
                    "rule_mode": selection.rule_mode,
                    "applicable_file_types": ["csv", "xlsx", "xlsm", "zip"],
                },
                "metadata": {
                    **dict(inspection.get("metadata") or {}),
                    "preview_mode": "agent_rule_parse_only",
                    "columns": columns,
                },
                "warnings": [
                    *(
                        [
                            {
                                "code": "inspection_warning",
                                "message": item,
                            }
                            if isinstance(item, str)
                            else item
                            for item in (
                                inspection.get("warnings")
                                if isinstance(inspection.get("warnings"), list)
                                else []
                            )
                        ]
                    ),
                    {
                        "code": "agent_rule_preview_parse_only",
                        "message": (
                            "Agent 规则由模型执行；样例预览已完成文件解析，"
                            "实际实体和关系抽取结果以 Agent 运行为准。"
                        ),
                    },
                ],
                "counts": {
                    "records": len(rows),
                    "mentions": 0,
                    "entities": 0,
                    "relations": 0,
                    "events": 0,
                    "dedup": 0,
                    "skipped_rows": 0,
                },
                "samples": [],
            }
        parsed = await run_upload_parse(parse_report_file, filename, content)
        records = parsed.deterministic_records
        return {
            "filename": filename,
            "rule": {
                "profile_id": selection.rule_profile_id,
                "version": selection.version,
                "checksum": selection.checksum,
                "adapter": str(
                    selection.metadata.get("adapter") or "document_text"
                ),
                "application_mode": "model_prompt",
                "rule_mode": selection.rule_mode,
                "applicable_file_types": list(
                    selection.metadata.get("applicable_file_types") or []
                ),
            },
            "metadata": {
                **parsed.metadata,
                "preview_mode": "agent_rule_parse_only",
                "character_count": len(parsed.text),
                "chunk_count": len(segment_document(parsed)),
            },
            "warnings": [
                *parsed.warnings,
                {
                    "code": "agent_rule_preview_parse_only",
                    "message": (
                        "Agent 规则由模型执行；样例预览已完成文件解析，"
                        "实际实体和关系抽取结果以 Agent 运行为准。"
                    ),
                },
            ],
            "counts": {
                "records": len(records) or len(segment_document(parsed)),
                "mentions": sum(len(item.mentions) for item in records),
                "entities": len(
                    {
                        (mention.entity_type, mention.surface)
                        for item in records
                        for mention in item.mentions
                    }
                ),
                "relations": sum(len(item.relations) for item in records),
                "events": sum(
                    1 for item in records if getattr(item, "create_event", True)
                ),
                "dedup": int(parsed.metadata.get("dedup_count") or 0),
                "skipped_rows": int(parsed.metadata.get("skipped_row_count") or 0),
            },
            "samples": [],
        }
    if selection.rule_format == DERIVATION_RULE_FORMAT:
        raise ValueError("动态推导规则不用于普通报文样例预览")
    raise ValueError("该规则格式不支持样例预览")


@router.post("/rules/preview")
async def preview_rule(
    request: Request,
    file: Annotated[UploadFile, File()],
    rule_profile_id: Annotated[str, Form()] = "",
    rule_mode: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    require_internal_business_actor(request)
    if not rule_profile_id.strip():
        raise HTTPException(status_code=400, detail="请选择要预览的规则")
    filename = safe_upload_filename(file.filename or "", "preview")
    try:
        selection = resolve_rule_profile(
            db,
            space_id=current_space_id(request),
            profile_id=rule_profile_id,
            mode=normalize_rule_mode(rule_mode) if rule_mode.strip() else "",
        )
        content = await _read_upload(file)
        return await _run_rule_preview(
            db,
            space_id=current_space_id(request),
            selection=selection,
            filename=filename,
            content=content,
        )
    except HTTPException:
        raise
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/rules/preview-draft")
async def preview_rule_draft(
    request: Request,
    file: Annotated[UploadFile, File()],
    rule_content: Annotated[str, Form()],
    rule_mode: Annotated[str, Form()] = RULE_MODE_NO_AGENT,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    require_internal_business_actor(request)
    filename = safe_upload_filename(file.filename or "", "preview")
    try:
        resolved_mode = normalize_rule_mode(rule_mode)
        content = await _read_upload(file)
        normalized_rule = rule_content.replace("\x00", "").strip()
        if not normalized_rule:
            raise ValueError("规则草稿内容为空")
        if looks_like_adapter_rule(normalized_rule):
            compiled = compile_adapter_rule(normalized_rule)
            selection = RuleSelection(
                source="user",
                rule_profile_id="",
                version="draft",
                checksum=compiled.checksum,
                name=compiled.document.name,
                content=compiled.normalized_content,
                priority=0,
                rule_format=ADAPTER_RULE_FORMAT,
                metadata={
                    **compiled.metadata,
                    "rule_mode": resolved_mode,
                    "file_name": filename,
                },
                rule_mode=resolved_mode,
            )
            if compiled.document.rule_mode and compiled.document.rule_mode != resolved_mode:
                raise ValueError("规则草稿声明的模式与当前预览模式不一致")
        elif looks_like_agent_rule(normalized_rule):
            compile_agent_rule(normalized_rule)
            raise ValueError("Agent 指令规则必须由 Agent/模型执行，不能做确定性样例预览")
        else:
            _document, canonical = parse_structured_rule_document(
                normalized_rule,
                file_name="draft.yaml",
            )
            if resolved_mode != RULE_MODE_NO_AGENT:
                raise ValueError("结构化规则草稿只能用于无 Agent 模式")
            pack = compile_structured_rule(canonical)
            selection = RuleSelection(
                source="user",
                rule_profile_id="",
                version="draft",
                checksum=pack.checksum,
                name=pack.name,
                content=canonical,
                priority=0,
                rule_format=STRUCTURED_RULE_FORMAT,
                metadata={
                    "rule_mode": RULE_MODE_NO_AGENT,
                    "file_name": "draft.yaml",
                },
                rule_mode=RULE_MODE_NO_AGENT,
            )
        return await _run_rule_preview(
            db,
            space_id=current_space_id(request),
            selection=selection,
            filename=filename,
            content=content,
        )
    except HTTPException:
        raise
    except Exception as error:
        raise _lookup_error(error) from error


@router.delete("/rules/{profile_id}", status_code=204)
def remove_rule(
    profile_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> Response:
    try:
        delete_rule_profile(
            db,
            space_id=current_space_id(request),
            profile_id=profile_id,
        )
        audit(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            action="report.rules.delete",
            target_type="rule_profile",
            target_id=profile_id,
            detail={},
        )
        db.commit()
        return Response(status_code=204)
    except Exception as error:
        db.rollback()
        raise _lookup_error(error) from error


@router.post("/reports", status_code=202)
async def ingest_report(
    request: Request,
    background_tasks: BackgroundTasks,
    file: Annotated[UploadFile, File()],
    title: Annotated[str, Form()] = "",
    graph_id: Annotated[str, Form()] = "",
    document_key: Annotated[str, Form()] = "",
    target_report_id: Annotated[str, Form()] = "",
    report_type: Annotated[str, Form()] = "report",
    issuer: Annotated[str, Form()] = "",
    receiver: Annotated[str, Form()] = "",
    issued_at: Annotated[str, Form()] = "",
    received_at: Annotated[str, Form()] = "",
    classification: Annotated[str, Form()] = "internal",
    security_scope: Annotated[str, Form()] = "default",
    timezone: Annotated[str, Form()] = "Asia/Shanghai",
    extraction_mode: Annotated[str, Form()] = "auto",
    model_id: Annotated[str, Form()] = "",
    model_name: Annotated[str, Form()] = "",
    rule_profile_id: Annotated[str, Form()] = "",
    table_type: Annotated[str, Form()] = "",
    model_version: Annotated[str, Form()] = "rules-report-extractor-v7",
    prompt_version: Annotated[str, Form()] = "report-graph-prompt-v5",
    lexicon_version: Annotated[str, Form()] = "report-graph-lexicon-v1",
    ontology_version: Annotated[str, Form()] = "report-graph-ontology-v1",
    wait: Annotated[bool, Form()] = False,
    bulk_batch_id: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    require_internal_business_actor(request)
    filename = safe_upload_filename(file.filename or "", "unnamed")
    content = await _read_upload(file)
    viewer = viewer_from_request(request)
    extraction_mode = extraction_mode.strip().lower()
    if extraction_mode not in {"auto", "rules"}:
        raise HTTPException(
            status_code=400,
            detail="不支持的抽取模式；仅支持 Agent 自动模式和规则模式",
        )
    target_graph_id = graph_id.strip() or current_graph_id(request)
    available_graphs = list_graph_collections(
        db,
        space_id=current_space_id(request),
    )
    if not any(
        item["id"] == target_graph_id and item["status"] == "active"
        for item in available_graphs
    ):
        raise HTTPException(status_code=404, detail="目标图谱库不存在")
    suffix = Path(filename).suffix.lower()
    try:
        resolved_table_type = normalize_table_type(table_type)
        rule_selection = resolve_rule_profile(
            db,
            space_id=current_space_id(request),
            profile_id=rule_profile_id,
            mode=RULE_MODE_AGENT,
        )
    except Exception as error:
        raise _lookup_error(error) from error
    managed_by_bulk = bool(bulk_batch_id.strip())
    archive_group = ""
    member_suffixes: list[str] = []
    if suffix == ".zip":
        try:
            archive = expand_homogeneous_zip(
                filename,
                content,
                allowed_groups={
                    "tabular_group",
                    "media_group",
                    "document_group",
                },
            )
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        archive_group = archive.data_type_group
        member_suffixes = [
            Path(member.path).suffix.lower()
            for member in archive.members
        ]
    is_tabular = suffix in {".csv", ".xlsx", ".xlsm"} or (
        suffix == ".zip" and archive_group == "tabular_group"
    )
    if is_tabular and not resolved_table_type:
        raise HTTPException(
            status_code=400,
            detail="表格文件必须由用户明确选择表格类型：射击公告或通用军事表格",
        )
    if not is_tabular and resolved_table_type:
        raise HTTPException(
            status_code=400,
            detail="表格类型只适用于 CSV、XLSX、XLSM 或同类型表格 ZIP",
        )
    explicit_user_rule = rule_selection.source == "user"
    adapter_rule_selected = (
        explicit_user_rule and rule_selection.rule_format == ADAPTER_RULE_FORMAT
    )
    if not explicit_user_rule and resolved_table_type == "spreadsheet_table":
        raise HTTPException(
            status_code=400,
            detail=(
                "通用军事表格没有内置列映射；请先选择通用军事表格映射规则，"
                "或生成并确认映射草稿"
            ),
        )
    if (
        extraction_mode == "rules"
        and explicit_user_rule
        and rule_selection.rule_format != ADAPTER_RULE_FORMAT
    ):
        raise HTTPException(
            status_code=400,
            detail=(
                "“仅内置规则”模式不能执行自然语言 Markdown 或动态推导规则；"
                "请改用 Agent 抽取或适配器规则。"
            ),
        )
    if (
        extraction_mode == "auto"
        and explicit_user_rule
        and not adapter_rule_selected
        and rule_selection.rule_format
        not in {"natural_language", AGENT_RULE_FORMAT}
    ):
        raise HTTPException(
            status_code=400,
            detail=(
                "Agent 模式不能执行无 Agent 结构化规则或动态推导规则；"
                "请选择 Agent 规则、Agent 适配器规则，或先复制发布到另一模式。"
            ),
        )
    if extraction_mode == "auto" and adapter_rule_selected:
        extraction_mode = "rules"
        rule_fallback_reason = (
            "本次明确选择的 Agent 适配器规则使用确定性适配器路径执行，未调用模型抽取。"
        )
    else:
        rule_fallback_reason = ""
    if explicit_user_rule:
        try:
            validate_rule_selection_for_input(
                rule_selection,
                filename=filename,
                archive_group=archive_group,
                member_suffixes=member_suffixes,
                table_type=resolved_table_type,
            )
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
    try:
        prompt_rules = rule_selection_prompt_content(rule_selection)
    except (AgentRuleError, ValueError) as error:
        raise HTTPException(
            status_code=400,
            detail=f"Agent 规则不可执行：{error}",
        ) from error
    options = ReportIngestOptions(
        title=title,
        graph_id=target_graph_id,
        document_key=document_key,
        target_report_id=target_report_id,
        report_type=report_type,
        issuer=issuer,
        receiver=receiver,
        issued_at=_parse_datetime(
            issued_at,
            "issued_at",
            timezone=timezone,
        ),
        received_at=_parse_datetime(
            received_at,
            "received_at",
            timezone=timezone,
        ),
        classification=classification,
        security_scope=security_scope,
        timezone=timezone,
        extraction_mode=extraction_mode,
        model_id=model_id,
        model_name=model_name,
        rule_profile_id=rule_selection.rule_profile_id,
        rule_source=rule_selection.source,
        rule_mode=rule_selection.rule_mode,
        table_type=resolved_table_type,
        rule_version=rule_selection.version,
        rule_checksum=rule_selection.checksum,
        rule_format=rule_selection.rule_format,
        rule_adapter=(
            resolved_table_type
            if not explicit_user_rule
            else str(rule_selection.metadata.get("adapter") or "")
        ),
        rule_application_mode=str(
            rule_selection.metadata.get("application_mode") or ""
        ),
        rule_fallback_reason=rule_fallback_reason,
        model_version=model_version,
        prompt_version=prompt_version,
        lexicon_version=lexicon_version,
        ontology_version=ontology_version,
    )
    runner = None
    reranker = None
    resolved_model = None
    if options.extraction_mode == "auto":
        try:
            resolved_model = await _resolve_model_or_error(
                request,
                model_id=options.model_id,
                model_name=options.model_name,
            )
        except HTTPException:
            if explicit_user_rule:
                raise
            options.extraction_mode = "rules"
            options.model_resolution = "rules"
            options.rule_fallback_reason = (
                "平台默认模型不可用，本次已回退到内置规则抽取；"
                "本次未指定用户规则，执行的是平台默认方案的回退路径。"
            )
    if resolved_model is not None:
        options.model_id = resolved_model.model_id
        options.model_name = resolved_model.model_name
        options.model_resolution = resolved_model.resolution
        runner = OpenAICompatibleStructuredRunner(
            access_token=_request_access_token(request),
            model_id=resolved_model.model_id,
            model_name=resolved_model.model_name,
            rules=prompt_rules,
        )
        reranker = OpenAICompatibleEntityReranker(
            access_token=_request_access_token(request),
            model_id=resolved_model.model_id,
            model_name=resolved_model.model_name,
            rules=prompt_rules,
        )
    access_token = _request_access_token(request)
    try:
        created = await run_upload_parse(
            create_report_run,
            db,
            space_id=current_space_id(request),
            filename=filename,
            content=content,
            options=options,
            viewer=viewer,
            model_runner=runner,
        )
    except Exception as error:
        raise _lookup_error(error) from error
    model_info = (
        {
            "model_id": resolved_model.model_id,
            "model_name": resolved_model.model_name,
            "resolution": resolved_model.resolution,
        }
        if resolved_model is not None
        else None
    )
    if managed_by_bulk:
        from ..bulk_batch_service import enqueue_existing_extraction_run
        from ..models import BulkBatch, BulkBatchItem

        batch = db.get(BulkBatch, bulk_batch_id.strip())
        if (
            batch is None
            or batch.space_id != current_space_id(request)
            or batch.batch_type != "report_extraction"
        ):
            raise HTTPException(status_code=404, detail="报文抽取批次不存在")
        if batch.status in {"completed", "completed_with_errors", "cancelled"}:
            raise HTTPException(status_code=409, detail="已经结束的批次不能继续追加")
        viewer_metadata = {
            "subject": viewer.subject,
            "is_admin": viewer.is_admin,
            "trace_id": viewer.trace_id,
            "roles": sorted(viewer.roles),
            "permissions": sorted(viewer.permissions),
        }
        enqueue_existing_extraction_run(
            db,
            batch=batch,
            run=created.run,
            filename=filename,
            viewer_metadata=viewer_metadata,
            rule_snapshot={
                "source": rule_selection.source,
                "profile_id": rule_selection.rule_profile_id,
                "version": rule_selection.version,
                "checksum": rule_selection.checksum,
                "name": rule_selection.name,
                "content": rule_selection.content,
                "priority": rule_selection.priority,
                "rule_format": rule_selection.rule_format,
                "metadata": dict(rule_selection.metadata or {}),
                "rule_mode": rule_selection.rule_mode,
            },
            target_graph_id=target_graph_id,
            table_type=resolved_table_type,
            item_kind="report_agent_extraction",
            item_metadata={
                "extraction_mode": options.extraction_mode,
                "model_id": options.model_id,
                "model_name": options.model_name,
            },
        )
        encoded_sha256 = hashlib.sha256(content).hexdigest()
        attached_item = db.scalar(
            select(BulkBatchItem)
            .where(
                BulkBatchItem.batch_id == batch.id,
                BulkBatchItem.extraction_run_id == created.run.id,
            )
            .order_by(BulkBatchItem.created_at.desc())
            .limit(1)
        )
        if attached_item is not None:
            attached_item.file_size = len(content)
            attached_item.file_sha256 = encoded_sha256
        db.commit()
    if created.reused:
        sync_result = _sync_projection_now(
            db,
            space_id=current_space_id(request),
            graph_id=created.report.graph_id,
            access_token=access_token,
            trigger="ingest",
        )
        return {
            "report_id": created.report.id,
            "run_id": created.run.id,
            "status": created.run.status,
            "reused": True,
            "counts": created.run.counts or {},
            "model": model_info,
            "sync": sync_result.__dict__,
            "rules": {
                "source": rule_selection.source,
                "profile_id": rule_selection.rule_profile_id,
                "rule_mode": rule_selection.rule_mode,
                "table_type": resolved_table_type,
                "version": rule_selection.version,
            },
        }
    if wait and not managed_by_bulk:

        def execute_wait():
            wait_result = process_extraction_run(
                db,
                run_id=created.run.id,
                space_id=current_space_id(request),
                model_runner=runner,
                reranker=reranker,
                timezone=options.timezone,
            )
            wait_sync = _sync_projection_now(
                db,
                space_id=current_space_id(request),
                graph_id=wait_result.report.graph_id,
                access_token=access_token,
                trigger="extract",
            )
            return wait_result, wait_sync

        try:
            result, sync_result = await run_report_task(
                execute_wait,
                task_key=f"graph:{current_space_id(request)}:{target_graph_id}",
                priority=0,
            )
        except QueueCapacityError as error:
            created.run.status = "failed"
            created.run.error_message = str(error)
            created.report.parse_status = "failed"
            created.report.parse_error = str(error)
            db.commit()
            from ..bulk_batch_service import sync_extraction_run_bulk_item

            if sync_extraction_run_bulk_item(db, created.run) is not None:
                db.commit()
            raise HTTPException(status_code=429, detail=str(error)) from error
        return {
            "report_id": result.report.id,
            "run_id": result.run.id,
            "status": result.run.status,
            "reused": False,
            "counts": result.counts,
            "error": result.run.error_message,
            "model": model_info,
            "sync": sync_result.__dict__,
            "rules": {
                "source": rule_selection.source,
                "profile_id": rule_selection.rule_profile_id,
                "rule_mode": rule_selection.rule_mode,
                "table_type": resolved_table_type,
                "version": rule_selection.version,
            },
        }
    if managed_by_bulk:
        return {
            "report_id": created.report.id,
            "run_id": created.run.id,
            "status": "queued",
            "reused": False,
            "counts": {},
            "model": model_info,
            "rules": {
                "source": rule_selection.source,
                "profile_id": rule_selection.rule_profile_id,
                "rule_mode": rule_selection.rule_mode,
                "table_type": resolved_table_type,
                "version": rule_selection.version,
            },
        }
    try:
        submit_report_extraction(
            _run_background,
            task_key=f"graph:{current_space_id(request)}:{target_graph_id}",
            priority=0,
            space_id=current_space_id(request),
            run_id=created.run.id,
            graph_id=target_graph_id,
            model_runner=runner,
            reranker=reranker,
            timezone=options.timezone,
            access_token=access_token,
        )
    except QueueCapacityError as error:
        created.run.status = "failed"
        created.run.current_stage = "queued"
        created.run.error_message = str(error)
        created.report.parse_status = "failed"
        created.report.parse_error = str(error)
        db.commit()
        from ..bulk_batch_service import sync_extraction_run_bulk_item

        if sync_extraction_run_bulk_item(db, created.run) is not None:
            db.commit()
        raise HTTPException(status_code=429, detail=str(error)) from error
    return {
        "report_id": created.report.id,
        "run_id": created.run.id,
        "status": created.run.status,
        "reused": False,
        "counts": {},
        "model": model_info,
        "rules": {
            "source": rule_selection.source,
            "profile_id": rule_selection.rule_profile_id,
            "rule_mode": rule_selection.rule_mode,
            "table_type": resolved_table_type,
            "version": rule_selection.version,
        },
    }


@router.get("/graph-collections")
def graph_collections(
    request: Request,
    include_deleted: Annotated[bool, Query()] = False,
    db: Session = Depends(get_db),
) -> list[dict[str, Any]]:
    return list_graph_collections(
        db,
        space_id=current_space_id(request),
        viewer=viewer_from_request(request),
        include_deleted=include_deleted,
    )


@router.post("/graph-collections", status_code=201)
def create_graph_collection_route(
    payload: ReportGraphCollectionRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return create_graph_collection(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            name=payload.name,
            description=payload.description,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/graph-collections/{graph_id}/versions")
def graph_collection_versions(
    graph_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> list[dict[str, Any]]:
    try:
        return list_graph_collection_versions(
            db,
            space_id=current_space_id(request),
            graph_id=graph_id.strip(),
            viewer=viewer_from_request(request),
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/graph-collections/{graph_id}/restore")
def restore_graph_collection_route(
    graph_id: str,
    request: Request,
    confirm: Annotated[bool, Query()] = False,
    reason: Annotated[str, Query(max_length=1000)] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    if not confirm:
        raise HTTPException(status_code=400, detail="恢复图谱库需要明确确认")
    space_id = current_space_id(request)
    normalized_graph_id = graph_id.strip()
    if not normalized_graph_id:
        raise HTTPException(status_code=400, detail="图谱库 ID 不能为空")
    with graph_write_guard(
        db,
        space_id=space_id,
        graph_id=normalized_graph_id,
        owner_key=f"graph-restore:{space_id}:{normalized_graph_id}:{time.time_ns()}",
    ):
        try:
            return restore_graph_collection(
                db,
                space_id=space_id,
                graph_id=normalized_graph_id,
                viewer=viewer_from_request(request),
                reason=reason,
            )
        except (LookupError, PermissionError) as error:
            raise _lookup_error(error) from error
        except ValueError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except Exception as error:
            raise _lookup_error(error) from error


@router.delete("/graph-collections/{graph_id}")
def delete_graph_collection_route(
    graph_id: str,
    request: Request,
    confirm: Annotated[bool, Query()] = False,
    permanent: Annotated[bool, Query()] = False,
    reason: Annotated[str, Query(max_length=1000)] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    if not confirm:
        raise HTTPException(status_code=400, detail="删除图谱库需要明确确认")
    space_id = current_space_id(request)
    normalized_graph_id = graph_id.strip()
    if not normalized_graph_id:
        raise HTTPException(status_code=400, detail="图谱库 ID 不能为空")

    result: dict[str, Any]
    with graph_write_guard(
        db,
        space_id=space_id,
        graph_id=normalized_graph_id,
        owner_key=f"graph-delete:{space_id}:{normalized_graph_id}:{time.time_ns()}",
    ):
        try:
            if permanent:
                result = delete_graph_collection(
                    db,
                    space_id=space_id,
                    graph_id=normalized_graph_id,
                    viewer=viewer_from_request(request),
                    reason=reason,
                )
            else:
                result = soft_delete_graph_collection(
                    db,
                    space_id=space_id,
                    graph_id=normalized_graph_id,
                    viewer=viewer_from_request(request),
                    reason=reason,
                )
        except LookupError as error:
            raise _lookup_error(error) from error
        except PermissionError as error:
            raise _lookup_error(error) from error
        except ValueError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except Exception as error:
            raise _lookup_error(error) from error

        if permanent:
            try:
                sync_result = _sync_projection_now(
                    db,
                    space_id=space_id,
                    graph_id=normalized_graph_id,
                    access_token=_request_access_token(request),
                    trigger="graph_delete",
                )
                result["sync"] = sync_result.__dict__
            except Exception as error:
                logger.exception(
                    "Failed to process graph deletion projection: %s",
                    normalized_graph_id,
                )
                result["sync"] = {
                    "processed": 0,
                    "succeeded": 0,
                    "skipped": 0,
                    "failed": 1,
                    "dead_lettered": 0,
                    "error": f"{type(error).__name__}: {error}",
                }

    storage_errors: list[str] = []
    if permanent:
        for uri in result.pop("source_uris", []):
            try:
                storage.delete(uri)
            except Exception as error:
                storage_errors.append(f"{uri}: {type(error).__name__}: {error}")
        if storage_errors:
            logger.warning(
                "Failed to delete graph source objects for %s: %s",
                normalized_graph_id,
                storage_errors,
            )
    result["storage_errors"] = storage_errors
    return result


@router.get("/reports")
def reports(
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    q: str = "",
    status: str = "",
    report_type: str = "",
    graph_id: str = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return list_reports(
        db,
        space_id=current_space_id(request),
        viewer=viewer_from_request(request),
        page=page,
        page_size=page_size,
        q=q,
        status=status,
        report_type=report_type,
        graph_id=graph_id or current_graph_id(request),
    )


@router.post("/runs/{run_id}/retry")
async def retry_run(
    run_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    run = db.get(ExtractionRun, run_id)
    if run is None or run.space_id != current_space_id(request):
        raise HTTPException(status_code=404, detail="抽取运行不存在")
    runner = None
    reranker = None
    selection = None
    rule_metadata = (run.stage_status or {}).get("rule_profile") or {}
    try:
        rule_selection = resolve_rule_profile(
            db,
            space_id=current_space_id(request),
            profile_id=str(rule_metadata.get("profile_id") or ""),
            mode=str(rule_metadata.get("rule_mode") or ""),
        )
    except (LookupError, ValueError) as error:
        raise HTTPException(
            status_code=409,
            detail=(
                "原运行指定的用户规则已被删除或模式不兼容，"
                "无法安全沿用原规则重试；请重新选择或上传规则后发起新的抽取。"
            ),
        ) from error
    try:
        prompt_rules = rule_selection_prompt_content(rule_selection)
    except (AgentRuleError, ValueError) as error:
        raise HTTPException(
            status_code=409,
            detail=f"原运行指定的 Agent 规则不可执行：{error}",
        ) from error
    model_resolution = (run.stage_status or {}).get("model_resolution")
    fallback_reason = str(rule_metadata.get("fallback_reason") or "")
    retry_with_default_model = bool(fallback_reason) and "模型" in fallback_reason
    if isinstance(model_resolution, dict) or retry_with_default_model:
        is_override = (
            isinstance(model_resolution, dict)
            and model_resolution.get("resolution") == "caller_override"
        )
        selection = await _resolve_model_or_error(
            request,
            model_id=(
                str(model_resolution.get("model_id") or "") if is_override else ""
            ),
            model_name=(
                str(model_resolution.get("model_name") or "") if is_override else ""
            ),
        )
        runner = OpenAICompatibleStructuredRunner(
            access_token=_request_access_token(request),
            model_id=selection.model_id,
            model_name=selection.model_name,
            rules=prompt_rules,
        )
        reranker = OpenAICompatibleEntityReranker(
            access_token=_request_access_token(request),
            model_id=selection.model_id,
            model_name=selection.model_name,
            rules=prompt_rules,
        )
    elif run.model_version and not run.model_version.startswith("rules-"):
        selection = await _resolve_model_or_error(
            request,
            model_id=run.model_version,
        )
        runner = OpenAICompatibleStructuredRunner(
            access_token=_request_access_token(request),
            model_id=selection.model_id,
            model_name=selection.model_name,
            rules=prompt_rules,
        )
        reranker = OpenAICompatibleEntityReranker(
            access_token=_request_access_token(request),
            model_id=selection.model_id,
            model_name=selection.model_name,
            rules=prompt_rules,
        )
    try:

        def execute_retry():
            retry_result = retry_extraction_run(
                db,
                run_id=run_id,
                space_id=current_space_id(request),
                model_runner=runner,
                reranker=reranker,
                viewer=viewer_from_request(request),
            )
            retry_sync = _sync_projection_now(
                db,
                space_id=current_space_id(request),
                graph_id=retry_result.report.graph_id,
                access_token=_request_access_token(request),
                trigger="retry",
            )
            return retry_result, retry_sync

        try:
            result, sync_result = await run_report_task(
                execute_retry,
                task_key=f"graph:{current_space_id(request)}:{current_graph_id(request)}",
                priority=20,
            )
        except QueueCapacityError as error:
            raise HTTPException(status_code=429, detail=str(error)) from error
        return {
            "report_id": result.report.id,
            "run_id": result.run.id,
            "status": result.run.status,
            "counts": result.counts,
            "error": result.run.error_message,
            "execution_mode": "full_restart",
            "checkpoint_resume": False,
            "message": (
                "重试会从接收报文开始重新执行完整抽取流程，不支持从中断分块断点续跑。"
            ),
            "model": (
                {
                    "model_id": selection.model_id,
                    "model_name": selection.model_name,
                    "resolution": selection.resolution,
                }
                if selection is not None
                else None
            ),
            "sync": sync_result.__dict__,
        }
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/runs/{run_id}/cancel")
def cancel_run(
    run_id: str,
    request: Request,
    payload: CancelRunRequest | None = None,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    run = db.get(ExtractionRun, run_id)
    if run is None or run.space_id != current_space_id(request):
        raise HTTPException(status_code=404, detail="抽取运行不存在")
    report = db.get(Report, run.report_id)
    viewer = viewer_from_request(request)
    if report is None:
        raise HTTPException(status_code=404, detail="报文不存在")
    if not can_review_report(db, report, viewer):
        raise HTTPException(status_code=403, detail="无权取消该抽取")
    if run.status in {
        "success",
        "success_with_warnings",
        "failed",
        "cancelled",
        "ocr_required",
    }:
        raise HTTPException(status_code=409, detail="抽取运行已经结束")
    now = utc_now()
    reason = (payload.reason if payload is not None else "").strip()
    stage_status = dict(run.stage_status or {})
    stage_status["cancellation"] = {
        "requested": True,
        "requested_at": now.isoformat(),
        "requested_by": viewer.subject,
        "reason": reason,
        "cooperative": True,
        "checkpoint_resume": False,
    }
    run.stage_status = stage_status
    if run.status == "queued":
        run.status = "cancelled"
        run.finished_at = now
        report.parse_status = "cancelled"
        report.parse_error = "抽取已按请求取消，可重新排队完整执行"
    else:
        run.status = "cancelling"
    audit(
        db,
        space_id=current_space_id(request),
        viewer=viewer,
        action="report.extraction.cancel",
        target_type="extraction_run",
        target_id=run.id,
        detail={
            "reason": reason,
            "cooperative": True,
            "checkpoint_resume": False,
        },
    )
    db.commit()
    return {
        "run_id": run.id,
        "status": run.status,
        "cancellation": stage_status["cancellation"],
        "execution_mode": "cooperative_cancel",
        "checkpoint_resume": False,
        "requeue_semantics": "full_restart",
    }


@router.get("/reports/{report_id}")
def report(
    report_id: str,
    request: Request,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _report_in_current_graph(request, db, report_id)
    try:
        return report_detail(
            db,
            space_id=current_space_id(request),
            report_id=report_id,
            viewer=viewer_from_request(request),
            page_size=page_size,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/reports/{report_id}/chunks")
def report_chunks(
    report_id: str,
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _report_in_current_graph(request, db, report_id)
    try:
        return report_chunks_page(
            db,
            space_id=current_space_id(request),
            report_id=report_id,
            viewer=viewer_from_request(request),
            page=page,
            page_size=page_size,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/reports/{report_id}/mentions")
def report_mentions(
    report_id: str,
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _report_in_current_graph(request, db, report_id)
    try:
        return report_mentions_page(
            db,
            space_id=current_space_id(request),
            report_id=report_id,
            viewer=viewer_from_request(request),
            page=page,
            page_size=page_size,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/reports/{report_id}/assertions")
def report_assertions(
    report_id: str,
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    status: str = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _report_in_current_graph(request, db, report_id)
    try:
        return report_assertions_page(
            db,
            space_id=current_space_id(request),
            report_id=report_id,
            viewer=viewer_from_request(request),
            page=page,
            page_size=page_size,
            status=status,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/reports/{report_id}/source-statements")
def report_source_statements(
    report_id: str,
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    status: str = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _report_in_current_graph(request, db, report_id)
    try:
        return report_assertions_page(
            db,
            space_id=current_space_id(request),
            report_id=report_id,
            viewer=viewer_from_request(request),
            page=page,
            page_size=page_size,
            status=status,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/reports/{report_id}/events")
def report_events(
    report_id: str,
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _report_in_current_graph(request, db, report_id)
    try:
        return report_events_page(
            db,
            space_id=current_space_id(request),
            report_id=report_id,
            viewer=viewer_from_request(request),
            page=page,
            page_size=page_size,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.delete("/reports/{report_id}")
def remove_report(
    report_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    target_report = db.get(Report, report_id)
    if (
        target_report is None
        or target_report.space_id != space_id
        or target_report.graph_id != current_graph_id(request)
        or target_report.deleted_at is not None
    ):
        raise HTTPException(status_code=404, detail="报文不存在")
    graph_id = target_report.graph_id
    with graph_write_guard(
        db,
        space_id=space_id,
        graph_id=graph_id,
        owner_key=f"report-delete:{graph_id}:{report_id}:{time.time_ns()}",
    ):
        try:
            result = delete_report(
                db,
                space_id=space_id,
                report_id=report_id,
                viewer=viewer_from_request(request),
            )
        except ValueError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except Exception as error:
            raise _lookup_error(error) from error

        try:
            sync_result = _sync_projection_now(
                db,
                space_id=space_id,
                graph_id=graph_id,
                access_token=_request_access_token(request),
                trigger="delete",
            )
            result["sync"] = sync_result.__dict__
        except Exception as error:
            logger.exception("Failed to process report deletion projection: %s", report_id)
            result["sync"] = {
                "processed": 0,
                "succeeded": 0,
                "skipped": 0,
                "failed": 1,
                "dead_lettered": 0,
                "error": f"{type(error).__name__}: {error}",
            }

    storage_errors: list[str] = []
    for uri in result.pop("source_uris", []):
        try:
            storage.delete(uri)
        except Exception as error:
            storage_errors.append(f"{uri}: {type(error).__name__}: {error}")
    if storage_errors:
        logger.warning(
            "Failed to delete report source objects for %s: %s",
            report_id,
            storage_errors,
        )
    result["storage_errors"] = storage_errors
    return result


@router.get("/reports/{report_id}/timeline")
def report_timeline(
    report_id: str,
    request: Request,
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    as_of_system_time: datetime | None = None,
    include_history: bool = False,
    include_superseded: bool = False,
    mode: Literal["snapshot", "interval", "evolution"] = "interval",
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=1000)] = 200,
    limit: Annotated[int | None, Query(ge=1, le=1000)] = None,
    cursor: str = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _report_in_current_graph(request, db, report_id)
    try:
        return timeline(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            report_id=report_id,
            at=at,
            start_at=start_at,
            end_at=end_at,
            as_of_system_time=as_of_system_time,
            include_history=include_history,
            include_superseded=include_superseded,
            mode=mode,
            page=page,
            page_size=page_size,
            limit=limit,
            cursor=cursor,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/reports/{report_id}/source")
def report_source(
    report_id: str,
    request: Request,
    version_id: Annotated[str | None, Query()] = None,
    db: Session = Depends(get_db),
) -> Response:
    _report_in_current_graph(request, db, report_id)
    try:
        viewer = viewer_from_request(request)
        report = get_report(
            db,
            space_id=current_space_id(request),
            report_id=report_id,
            viewer=viewer,
        )
        if not can_export_report(
            db,
            report,
            viewer,
        ):
            raise HTTPException(status_code=403, detail="无权导出该报文")
        version = db.get(
            ReportVersion,
            version_id or report.current_version_id,
        )
        if version is not None and version.report_id != report.id:
            raise LookupError("报文版本不存在")
        if version is None or not version.source_uri:
            raise LookupError("原始报文不存在")
        content = storage.read_bytes(version.source_uri)
        filename = version.original_name or "report"
        return Response(
            content=content,
            media_type=report.media_type or "application/octet-stream",
            headers={
                "Content-Disposition": ("inline; filename*=UTF-8''" + quote(filename))
            },
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/reports/{report_id}/text")
def report_source_text(
    report_id: str,
    request: Request,
    version_id: Annotated[str | None, Query()] = None,
    chunk_start: Annotated[int | None, Query(ge=0)] = None,
    chunk_limit: Annotated[int | None, Query(ge=1, le=200)] = None,
    char_offset: Annotated[int, Query(ge=0)] = 0,
    max_chars: Annotated[
        int,
        Query(ge=1, le=MAX_SOURCE_TEXT_CHARS),
    ] = MAX_SOURCE_TEXT_DEFAULT_CHARS,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _report_in_current_graph(request, db, report_id)
    try:
        report = get_report(
            db,
            space_id=current_space_id(request),
            report_id=report_id,
            viewer=viewer_from_request(request),
        )
        version = db.get(
            ReportVersion,
            version_id or report.current_version_id,
        )
        if version is None or version.report_id != report.id:
            raise LookupError("报文版本不存在")
        resolved_version_id = version.id
        run = current_report_run(
            db,
            space_id=current_space_id(request),
            report_id=report.id,
            report_version_id=resolved_version_id,
        )
        chunk_filters = [
            ReportChunk.report_id == report.id,
            ReportChunk.report_version_id == resolved_version_id,
        ]
        if run is not None:
            chunk_filters.append(ReportChunk.extraction_run_id == run.id)
        total_chunks = int(
            db.scalar(
                select(func.count(ReportChunk.id)).where(*chunk_filters)
            )
            or 0
        )
        resolved_start = max(0, chunk_start or 0)
        if chunk_start is None and chunk_limit is None:
            resolved_limit = min(MAX_SOURCE_TEXT_CHUNKS, total_chunks)
        else:
            resolved_limit = max(1, chunk_limit or 50)
        chunks = ordered_models(
            db,
            select(ReportChunk).where(*chunk_filters),
            model=ReportChunk,
            order_by=(ReportChunk.chunk_index.asc(),),
            offset=resolved_start,
            limit=resolved_limit,
        )
        if chunks and char_offset > len(chunks[0].text):
            raise ValueError("char_offset 超出起始分块长度")
        text_parts: list[str] = []
        emitted_chars = int(chunks[0].char_start) if chunks else 0
        text_length = 0
        char_limit_hit = False
        next_chunk_start = resolved_start
        next_char_offset = 0
        for ordinal, chunk in enumerate(chunks):
            skip = (
                char_offset
                if ordinal == 0
                else max(0, emitted_chars - int(chunk.char_start))
            )
            content = chunk.text[skip:]
            if not content:
                emitted_chars = max(emitted_chars, int(chunk.char_end))
                next_chunk_start = resolved_start + ordinal + 1
                next_char_offset = 0
                continue
            separator_length = 2 if text_parts else 0
            remaining = max_chars - text_length - separator_length
            if remaining <= 0:
                char_limit_hit = True
                next_chunk_start = resolved_start + ordinal
                next_char_offset = skip
                break
            take = min(len(content), remaining)
            if take < len(content):
                char_limit_hit = True
            if text_parts:
                text_parts.append("\n\n")
            text_parts.append(content[:take])
            text_length += separator_length + take
            emitted_chars = int(chunk.char_start) + skip + take
            next_chunk_start = resolved_start + ordinal + 1
            next_char_offset = 0
            if take < len(content):
                next_chunk_start = resolved_start + ordinal
                next_char_offset = skip + take
                break
        has_more = next_chunk_start < total_chunks or char_limit_hit
        parse_metadata = version.parse_metadata if version else {}
        ocr = parse_metadata.get("ocr") if isinstance(parse_metadata, dict) else {}
        return {
            "report_id": report.id,
            "title": report.title,
            "source_uri": version.source_uri if version else "",
            "media_type": report.media_type,
            "original_name": version.original_name if version else "",
            "text": "".join(text_parts),
            "consumed_chars": len("".join(text_parts)),
            "total_chunks": total_chunks,
            "chunk_start": resolved_start,
            "chunk_limit": resolved_limit,
            "returned_chunks": len(chunks),
            "char_offset": char_offset,
            "next_chunk_start": (next_chunk_start if has_more else None),
            "next_char_offset": (next_char_offset if has_more else None),
            "max_chars": max_chars,
            "truncated": has_more,
            "char_truncated": char_limit_hit,
            "page_count": report.page_count,
            "ocr_used": bool(
                isinstance(parse_metadata, dict) and parse_metadata.get("ocr_used")
            ),
            "ocr": ocr if isinstance(ocr, dict) else {},
        }
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/reports/{report_id}/runs/compare")
def compare_runs(
    report_id: str,
    left_run_id: str,
    right_run_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _report_in_current_graph(request, db, report_id)
    try:
        return compare_extraction_runs(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            report_id=report_id,
            left_run_id=left_run_id,
            right_run_id=right_run_id,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/reports/{report_id}/acl")
def get_report_acl(
    report_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _report_in_current_graph(request, db, report_id)
    try:
        entries = report_acls(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            report_id=report_id,
        )
        return {"entries": entries, "total": len(entries), "next_cursor": None}
    except Exception as error:
        raise _lookup_error(error) from error


@router.put("/reports/{report_id}/acl")
def put_report_acl(
    report_id: str,
    payload: ReportAclRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _report_in_current_graph(request, db, report_id)
    try:
        return set_report_acl(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            report_id=report_id,
            payload=payload,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/timeline")
def global_timeline(
    request: Request,
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    as_of_system_time: datetime | None = None,
    include_history: bool = False,
    include_superseded: bool = False,
    mode: Literal["snapshot", "interval", "evolution"] = "interval",
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=1000)] = 200,
    limit: Annotated[int | None, Query(ge=1, le=1000)] = None,
    cursor: str = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        graph_id = current_graph_id(request)
        return _cached_graph_query(
            "timeline",
            db=db,
            request=request,
            graph_id=graph_id,
            params={
                "at": at,
                "start_at": start_at,
                "end_at": end_at,
                "as_of_system_time": as_of_system_time,
                "include_history": include_history,
                "include_superseded": include_superseded,
                "mode": mode,
                "page": page,
                "page_size": page_size,
                "limit": limit,
                "cursor": cursor,
            },
            factory=lambda: timeline(
                db,
                space_id=current_space_id(request),
                viewer=viewer_from_request(request),
                graph_id=graph_id,
                at=at,
                start_at=start_at,
                end_at=end_at,
                as_of_system_time=as_of_system_time,
                include_history=include_history,
                include_superseded=include_superseded,
                mode=mode,
                page=page,
                page_size=page_size,
                limit=limit,
                cursor=cursor,
            ),
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/entities")
def entities(
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    q: str = "",
    entity_type: str = "",
    status: str = "",
    report_id: str = "",
    graph_id: str = "",
    include_attributes: bool = False,
    exclude_aligned: bool = False,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return list_entities(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            page=page,
            page_size=page_size,
            q=q,
            entity_type=entity_type,
            status=status,
            report_id=report_id,
            graph_id=graph_id or current_graph_id(request),
            include_attributes=include_attributes,
            exclude_aligned=exclude_aligned,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/entities/{entity_id}")
def entity(
    entity_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return entity_detail(
            db,
            space_id=current_space_id(request),
            entity_id=entity_id,
            viewer=viewer_from_request(request),
            graph_id=current_graph_id(request),
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/entity-alignments")
def entity_alignments(
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return list_entity_alignments(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            graph_id=current_graph_id(request),
            page=page,
            page_size=page_size,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/entity-alignments/review")
def review_entity_alignment(
    payload: EntityAlignmentDecisionRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        space_id = current_space_id(request)
        graph_id = current_graph_id(request)
        with graph_write_guard(
            db,
            space_id=space_id,
            graph_id=graph_id,
            owner_key=f"entity-review:{graph_id}:{time.time_ns()}",
        ):
            result = decide_entity_alignment(
                db,
                space_id=space_id,
                graph_id=graph_id,
                viewer=viewer_from_request(request),
                payload=payload,
            )
            sync_result = _sync_projection_now(
                db,
                space_id=space_id,
                graph_id=graph_id,
                access_token=_request_access_token(request),
                trigger="entity_review",
            )
        return {**result, "sync": sync_result.__dict__}
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/entities/{entity_id}/subgraph")
def entity_subgraph(
    entity_id: str,
    request: Request,
    hops: Annotated[int, Query(ge=1, le=3)] = 1,
    max_nodes: Annotated[int, Query(ge=1, le=250)] = 100,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 100,
    include_unreviewed: bool = False,
    mode: Annotated[str, Query(pattern=r"^(canonical|evidence)$")] = "canonical",
    evidence_depth: Annotated[
        str,
        Query(pattern=r"^(summary|assertion|evidence)$"),
    ] = "summary",
    relation_types: Annotated[str, Query()] = "",
    graph_id: str = "",
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    as_of_system_time: datetime | None = None,
    include_history: bool = False,
    include_superseded: bool = False,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        resolved_graph_id = graph_id or current_graph_id(request)
        relation_type_list = [
            item.strip() for item in relation_types.split(",") if item.strip()
        ]
        payload = _cached_graph_query(
            "subgraph",
            db=db,
            request=request,
            graph_id=resolved_graph_id,
            params={
                "entity_id": entity_id,
                "hops": hops,
                "max_nodes": max_nodes,
                "page": page,
                "page_size": page_size,
                "include_unreviewed": include_unreviewed,
                "mode": mode,
                "evidence_depth": evidence_depth,
                "relation_types": relation_type_list,
                "at": at,
                "start_at": start_at,
                "end_at": end_at,
                "as_of_system_time": as_of_system_time,
                "include_history": include_history,
                "include_superseded": include_superseded,
            },
            factory=lambda: subgraph(
                db,
                space_id=current_space_id(request),
                viewer=viewer_from_request(request),
                entity_id=entity_id,
                hops=hops,
                max_nodes=max_nodes,
                page=page,
                page_size=page_size,
                include_unreviewed=include_unreviewed,
                mode=mode,
                evidence_depth=evidence_depth,
                relation_types=relation_type_list,
                graph_id=resolved_graph_id,
                at=at,
                start_at=start_at,
                end_at=end_at,
                as_of_system_time=as_of_system_time,
                include_history=include_history,
                include_superseded=include_superseded,
                graph_adapter=_adapter(
                    db,
                    current_space_id(request),
                    resolved_graph_id,
                    _request_access_token(request),
                ),
            ),
        )
        return _graph_payload_with_derived(
            payload,
            db=db,
            request=request,
            graph_id=resolved_graph_id,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/graph-overview")
def graph_overview_route(
    request: Request,
    max_nodes: Annotated[int, Query(ge=1, le=500)] = 200,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=500)] | None = None,
    include_unreviewed: bool = False,
    mode: Annotated[str, Query(pattern=r"^(canonical|evidence)$")] = "canonical",
    evidence_depth: Annotated[
        str,
        Query(pattern=r"^(summary|assertion|evidence)$"),
    ] = "summary",
    relation_types: Annotated[str, Query()] = "",
    graph_id: str = "",
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    as_of_system_time: datetime | None = None,
    include_history: bool = False,
    include_superseded: bool = False,
    include_events: bool = True,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        resolved_graph_id = graph_id or current_graph_id(request)
        relation_type_list = [
            item.strip() for item in relation_types.split(",") if item.strip()
        ]
        payload = _cached_graph_query(
            "overview",
            db=db,
            request=request,
            graph_id=resolved_graph_id,
            params={
                "max_nodes": max_nodes,
                "page": page,
                "page_size": page_size,
                "include_unreviewed": include_unreviewed,
                "mode": mode,
                "evidence_depth": evidence_depth,
                "relation_types": relation_type_list,
                "at": at,
                "start_at": start_at,
                "end_at": end_at,
                "as_of_system_time": as_of_system_time,
                "include_history": include_history,
                "include_superseded": include_superseded,
                "include_events": include_events,
            },
            factory=lambda: graph_overview(
                db,
                space_id=current_space_id(request),
                viewer=viewer_from_request(request),
                graph_id=resolved_graph_id,
                max_nodes=max_nodes,
                page=page,
                page_size=page_size,
                include_unreviewed=include_unreviewed,
                mode=mode,
                evidence_depth=evidence_depth,
                relation_types=relation_type_list,
                at=at,
                start_at=start_at,
                end_at=end_at,
                as_of_system_time=as_of_system_time,
                include_history=include_history,
                include_superseded=include_superseded,
                include_events=include_events,
            ),
        )
        return _graph_payload_with_derived(
            payload,
            db=db,
            request=request,
            graph_id=resolved_graph_id,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/entities", status_code=201)
def create_entity_route(
    payload: ManualEntityCreateRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return create_manual_entity(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            viewer=viewer_from_request(request),
            payload=payload,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.put("/entities/{entity_id}")
def update_entity_route(
    entity_id: str,
    payload: ManualEntityUpdateRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return update_manual_entity(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            entity_id=entity_id,
            viewer=viewer_from_request(request),
            payload=payload,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.delete("/entities/{entity_id}")
def delete_entity_route(
    entity_id: str,
    request: Request,
    reason: Annotated[str, Query(max_length=1000)] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return delete_manual_entity(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            entity_id=entity_id,
            viewer=viewer_from_request(request),
            reason=reason,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/entities/merge")
def merge(
    payload: EntityMergeRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return merge_entities(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            viewer=viewer_from_request(request),
            payload=payload,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/entities/split")
def split(
    payload: EntitySplitRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return split_entity(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            viewer=viewer_from_request(request),
            payload=payload,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/assertions", status_code=201)
def create_assertion_route(
    payload: ManualAssertionCreateRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return create_manual_assertion(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            viewer=viewer_from_request(request),
            payload=payload,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.put("/assertions/{assertion_id}")
def update_assertion_route(
    assertion_id: str,
    payload: ManualAssertionUpdateRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return update_manual_assertion(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            assertion_id=assertion_id,
            viewer=viewer_from_request(request),
            payload=payload,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.delete("/assertions/{assertion_id}")
def delete_assertion_route(
    assertion_id: str,
    request: Request,
    reason: Annotated[str, Query(max_length=1000)] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return delete_manual_assertion(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            assertion_id=assertion_id,
            viewer=viewer_from_request(request),
            reason=reason,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/assertions/batch-delete")
def delete_assertions_batch_route(
    payload: ManualAssertionBatchDeleteRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return delete_manual_assertions_batch(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            assertion_ids=payload.assertion_ids,
            viewer=viewer_from_request(request),
            reason=payload.reason,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/assertions")
def assertions(
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    predicate: str = "",
    subject_entity_id: str = "",
    object_entity_id: str = "",
    status: str = "",
    q: str = "",
    graph_id: str = "",
    cursor: str = "",
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    as_of_system_time: datetime | None = None,
    include_history: bool = False,
    include_superseded: bool = False,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return list_assertions(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            page=page,
            page_size=page_size,
            predicate=predicate,
            subject_entity_id=subject_entity_id,
            object_entity_id=object_entity_id,
            status=status,
            q=q,
            graph_id=graph_id or current_graph_id(request),
            cursor=cursor,
            at=at,
            start_at=start_at,
            end_at=end_at,
            as_of_system_time=as_of_system_time,
            include_history=include_history,
            include_superseded=include_superseded,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/assertions/{assertion_id}")
def assertion(
    assertion_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return assertion_detail(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            assertion_id=assertion_id,
            graph_id=current_graph_id(request),
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/assertions/{assertion_id}/revisions")
def assertion_revisions(
    assertion_id: str,
    request: Request,
    include_snapshots: bool = True,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: str = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return fact_revisions(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            target_type="assertion",
            target_id=assertion_id,
            graph_id=current_graph_id(request),
            include_snapshots=include_snapshots,
            page=page,
            page_size=page_size,
            cursor=cursor,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/events")
def events(
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    q: str = "",
    status: str = "",
    event_type: str = "",
    graph_id: str = "",
    cursor: str = "",
    at: datetime | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    as_of_system_time: datetime | None = None,
    include_history: bool = False,
    include_superseded: bool = False,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return list_events(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            page=page,
            page_size=page_size,
            q=q,
            status=status,
            event_type=event_type,
            graph_id=graph_id or current_graph_id(request),
            cursor=cursor,
            at=at,
            start_at=start_at,
            end_at=end_at,
            as_of_system_time=as_of_system_time,
            include_history=include_history,
            include_superseded=include_superseded,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/events/{event_id}")
def event(
    event_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return event_detail(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            event_id=event_id,
            graph_id=current_graph_id(request),
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/events/{event_id}/revisions")
def event_revisions(
    event_id: str,
    request: Request,
    include_snapshots: bool = True,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: str = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return fact_revisions(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            target_type="event",
            target_id=event_id,
            graph_id=current_graph_id(request),
            include_snapshots=include_snapshots,
            page=page,
            page_size=page_size,
            cursor=cursor,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/events/{event_id}/replace")
def replace_event(
    event_id: str,
    payload: EventReplacementRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        space_id = current_space_id(request)
        graph_id = current_graph_id(request)
        with graph_write_guard(
            db,
            space_id=space_id,
            graph_id=graph_id,
            owner_key=f"event-replace:{graph_id}:{time.time_ns()}",
        ):
            result = replace_event_identity(
                db,
                space_id=space_id,
                graph_id=graph_id,
                viewer=viewer_from_request(request),
                event_id=event_id,
                payload=payload,
            )
            sync_result = _sync_projection_now(
                db,
                space_id=space_id,
                graph_id=graph_id,
                access_token=_request_access_token(request),
                trigger="event_replace",
            )
        return {**result, "sync": sync_result.__dict__}
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/event-alignments")
def event_alignments(
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return list_event_alignments(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            graph_id=current_graph_id(request),
            page=page,
            page_size=page_size,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/event-alignments/review")
def review_event_alignment(
    payload: EventAlignmentDecisionRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        space_id = current_space_id(request)
        graph_id = current_graph_id(request)
        with graph_write_guard(
            db,
            space_id=space_id,
            graph_id=graph_id,
            owner_key=f"event-review:{graph_id}:{time.time_ns()}",
        ):
            result = decide_event_alignment(
                db,
                space_id=space_id,
                graph_id=graph_id,
                viewer=viewer_from_request(request),
                payload=payload,
            )
            sync_result = _sync_projection_now(
                db,
                space_id=space_id,
                graph_id=graph_id,
                access_token=_request_access_token(request),
                trigger="event_review",
            )
        return {**result, "sync": sync_result.__dict__}
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/evidence/{evidence_id}")
def evidence(
    evidence_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return evidence_detail(
            db,
            space_id=current_space_id(request),
            evidence_id=evidence_id,
            viewer=viewer_from_request(request),
            graph_id=current_graph_id(request),
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/reviews")
def review(
    payload: ReviewRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        space_id = current_space_id(request)
        graph_id = current_graph_id(request)
        with graph_write_guard(
            db,
            space_id=space_id,
            graph_id=graph_id,
            owner_key=f"review:{graph_id}:{time.time_ns()}",
        ):
            result = decide_review(
                db,
                space_id=space_id,
                graph_id=graph_id,
                viewer=viewer_from_request(request),
                payload=payload,
            )
            sync_payload = _review_sync_payload(db, request=request)
        return {
            **result,
            "saved": True,
            "sync": sync_payload,
        }
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/reviews/batch")
def batch_review(
    payload: ReviewBatchRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    graph_id = current_graph_id(request)
    with graph_write_guard(
        db,
        space_id=space_id,
        graph_id=graph_id,
        owner_key=f"batch-review:{graph_id}:{time.time_ns()}",
    ):
        db.commit()
        return _batch_review_locked(
            payload,
            request=request,
            db=db,
        )


def _batch_review_locked(
    payload: ReviewBatchRequest,
    *,
    request: Request,
    db: Session,
) -> dict[str, Any]:
    try:
        results: list[dict[str, Any]] = []
        errors: list[dict[str, str]] = []
        seen: set[tuple[str, str]] = set()
        for item in payload.items:
            key = (item.target_type, item.target_id)
            if key in seen:
                continue
            seen.add(key)
            try:
                if item.target_type == "entity_alignment":
                    if not item.candidate_id:
                        raise ValueError("实体对齐批量审核缺少候选实体")
                    result = decide_entity_alignment(
                        db,
                        space_id=current_space_id(request),
                        graph_id=current_graph_id(request),
                        viewer=viewer_from_request(request),
                        payload=EntityAlignmentDecisionRequest(
                            source_entity_id=item.target_id,
                            candidate_entity_id=item.candidate_id,
                            decision=(
                                "reject" if payload.decision == "reject" else "approve"
                            ),
                            reason=payload.reason,
                        ),
                        reject_hard_conflict=payload.decision != "reject",
                    )
                elif item.target_type == "event_alignment":
                    result = decide_event_alignment(
                        db,
                        space_id=current_space_id(request),
                        graph_id=current_graph_id(request),
                        viewer=viewer_from_request(request),
                        payload=EventAlignmentDecisionRequest(
                            alignment_id=item.target_id,
                            decision=(
                                "reject" if payload.decision == "reject" else "approve"
                            ),
                            reason=payload.reason,
                        ),
                    )
                else:
                    result = decide_review(
                        db,
                        space_id=current_space_id(request),
                        graph_id=current_graph_id(request),
                        viewer=viewer_from_request(request),
                        payload=ReviewRequest(
                            target_type=item.target_type,
                            target_id=item.target_id,
                            decision=payload.decision,
                            reason=payload.reason,
                        ),
                    )
                results.append(result)
            except Exception as error:
                db.rollback()
                errors.append(
                    {
                        "target_type": item.target_type,
                        "target_id": item.target_id,
                        "candidate_id": item.candidate_id,
                        "error": str(error),
                    }
                )
        return {
            "processed": len(results),
            "failed": len(errors),
            "errors": errors,
            "results": results,
            "saved": True,
            "sync": _review_sync_payload(db, request=request),
        }
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/hard-cases")
def hard_cases(
    request: Request,
    status: str = "",
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return list_hard_cases(
        db,
        space_id=current_space_id(request),
        viewer=viewer_from_request(request),
        status=status,
        page=page,
        page_size=page_size,
    )


@router.post("/hard-cases", status_code=201)
def add_hard_case(
    payload: HardCaseRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return create_hard_case(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            payload=payload,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/hard-cases/{hard_case_id}/resolve")
def close_hard_case(
    hard_case_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return resolve_hard_case(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            hard_case_id=hard_case_id,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/terms")
def terms(
    request: Request,
    q: str = "",
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 50,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return list_terms(
        db,
        space_id=current_space_id(request),
        q=q,
        page=page,
        page_size=page_size,
    )


@router.post("/terms", status_code=201)
def create_term_entry(
    payload: LexiconEntryInput,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return create_term(
        db,
        space_id=current_space_id(request),
        viewer=viewer_from_request(request),
        payload=payload,
    )


@router.put("/terms/{term_id}")
def update_term_entry(
    term_id: str,
    payload: LexiconEntryInput,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return update_term(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            term_id=term_id,
            payload=payload,
        )
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/sync")
def sync(
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return sync_overview(
        db,
        space_id=current_space_id(request),
        graph_id=current_graph_id(request),
    )


@router.get("/sync/history")
def sync_history(
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    kind: str = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    graph_id = current_graph_id(request)
    cutoff = utc_now() - timedelta(days=90)
    with _projection_sync_guard(
        db,
        space_id=space_id,
        graph_id=graph_id,
        owner_key=f"sync-history-cleanup:{space_id}:{graph_id}:{time.time_ns()}",
    ):
        db.commit()
        db.query(GraphProjectionSyncHistory).filter(
            GraphProjectionSyncHistory.space_id == space_id,
            GraphProjectionSyncHistory.graph_id == graph_id,
            GraphProjectionSyncHistory.created_at < cutoff,
        ).delete(synchronize_session=False)
        db.commit()
    return projection_history(
        db,
        space_id=space_id,
        graph_id=graph_id,
        page=page,
        page_size=page_size,
        kind=kind,
    )


@router.get("/sync/dead-letters")
def dead_letters(
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return list_dead_letters(
        db,
        space_id=current_space_id(request),
        graph_id=current_graph_id(request),
        page=page,
        page_size=page_size,
    )


@router.post("/sync/process")
def process_sync(
    payload: OutboxRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    viewer = viewer_from_request(request)
    space_id = current_space_id(request)
    graph_id = current_graph_id(request)
    with _projection_sync_guard(
        db,
        space_id=space_id,
        graph_id=graph_id,
        owner_key=f"manual-sync-reset:{space_id}:{graph_id}:{time.time_ns()}",
    ):
        db.commit()
        projection_version = current_projection_version(
            db,
            space_id=space_id,
            graph_id=graph_id,
        )
        db.execute(
            update(GraphOutbox)
            .where(
                GraphOutbox.space_id == space_id,
                GraphOutbox.graph_id == graph_id,
                GraphOutbox.projection_version == projection_version,
                GraphOutbox.status == "failed",
            )
            .values(next_retry_at=utc_now())
            .execution_options(synchronize_session=False)
        )
        db.commit()
        retry_history = db.scalar(
            select(GraphProjectionSyncHistory)
            .where(
                GraphProjectionSyncHistory.space_id == space_id,
                GraphProjectionSyncHistory.graph_id == graph_id,
                GraphProjectionSyncHistory.trigger == "manual",
                GraphProjectionSyncHistory.status.in_(("failed", "partial")),
            )
            .order_by(GraphProjectionSyncHistory.created_at.desc())
            .limit(1)
        )
    result = _sync_projection_now(
        db,
        space_id=space_id,
        graph_id=graph_id,
        access_token=_request_access_token(request),
        limit=payload.limit,
        trigger="manual",
        history_id=retry_history.id if retry_history is not None else "",
        worker_id=payload.worker_id,
        max_attempts=payload.max_attempts,
    )
    audit(
        db,
        space_id=current_space_id(request),
        viewer=viewer,
        action="report.sync.process",
        target_type="outbox",
        target_id="batch",
        detail=result.__dict__,
    )
    db.commit()
    return result.__dict__


@router.post("/sync/dead-letters/{dead_letter_id}/replay")
def replay(
    dead_letter_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        space_id = current_space_id(request)
        graph_id = current_graph_id(request)
        with _projection_sync_guard(
            db,
            space_id=space_id,
            graph_id=graph_id,
            owner_key=f"replay:{space_id}:{graph_id}:{time.time_ns()}",
        ):
            db.commit()
            event = replay_dead_letter(
                db,
                space_id=space_id,
                graph_id=graph_id,
                dead_letter_id=dead_letter_id,
            )
            audit(
                db,
                space_id=space_id,
                viewer=viewer_from_request(request),
                action="report.sync.replay_dead_letter",
                target_type="outbox",
                target_id=event.id,
                detail={"dead_letter_id": dead_letter_id},
            )
            db.commit()
        return {
            "outbox_id": event.id,
            "status": event.status,
            "retry_count": event.retry_count,
        }
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/sync/reconcile")
def reconcile(
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    graph_id = current_graph_id(request)
    with graph_write_guard(
        db,
        space_id=space_id,
        graph_id=graph_id,
        owner_key=f"reconcile-graph:{space_id}:{graph_id}:{time.time_ns()}",
    ):
        with _projection_sync_guard(
            db,
            space_id=space_id,
            graph_id=graph_id,
            owner_key=f"reconcile:{space_id}:{graph_id}:{time.time_ns()}",
        ):
            db.commit()
            result = reconcile_projection(
                db,
                space_id=space_id,
                graph_id=graph_id,
            )
            audit(
                db,
                space_id=space_id,
                viewer=viewer_from_request(request),
                action="report.sync.reconcile",
                target_type="projection",
                target_id="reconcile",
                detail=result,
            )
            db.commit()
    return result


@router.post("/sync/rebuild")
def rebuild(
    payload: RebuildRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    graph_id = current_graph_id(request)
    with graph_write_guard(
        db,
        space_id=space_id,
        graph_id=graph_id,
        owner_key=f"rebuild-graph:{space_id}:{graph_id}:{time.time_ns()}",
    ):
        with _projection_sync_guard(
            db,
            space_id=space_id,
            graph_id=graph_id,
            owner_key=f"rebuild:{space_id}:{graph_id}:{time.time_ns()}",
        ):
            db.commit()
            return _rebuild_projection_locked(
                payload,
                request=request,
                db=db,
                space_id=space_id,
                graph_id=graph_id,
            )


def _rebuild_projection_locked(
    payload: RebuildRequest,
    *,
    request: Request,
    db: Session,
    space_id: str,
    graph_id: str,
) -> dict[str, Any]:
    try:
        projection = rebuild_projection(
            db,
            space_id=space_id,
            graph_id=graph_id,
            projection_version=payload.projection_version,
        )
    except Exception as error:
        raise _lookup_error(error) from error
    access_token = _request_access_token(request)
    if access_token.strip():
        process_result = _process_outbox(
            db,
            BKNRestGraphProjectionAdapter(
                space_id=space_id,
                graph_id=graph_id,
                projection_version=projection.storage_version,
                resource_id=projection.resource_id,
                access_token=access_token,
            ),
            space_id=space_id,
            projection_version=projection.storage_version,
            limit=100000,
            worker_id=f"rebuild:{projection.id}",
            graph_id=graph_id,
        )
    else:
        process_result = OutboxProcessResult(
            processed=0,
            succeeded=0,
            skipped=0,
            failed=0,
            dead_lettered=0,
            deferred=1,
            reason="graph_projection_auth_required",
        )
    processed = process_result.processed
    succeeded = process_result.succeeded
    skipped = process_result.skipped
    failed = process_result.failed
    dead_lettered = process_result.dead_lettered
    deferred = process_result.deferred
    deferred_reason = process_result.reason
    for _ in range(3):
        staged = stage_projection_delta(
            db,
            space_id=space_id,
            graph_id=graph_id,
            projection_version=projection.storage_version,
            since=projection.started_at,
        )
        if staged == 0 or not access_token.strip():
            break
        delta_result = _process_outbox(
            db,
            BKNRestGraphProjectionAdapter(
                space_id=space_id,
                graph_id=graph_id,
                projection_version=projection.storage_version,
                resource_id=projection.resource_id,
                access_token=_request_access_token(request),
            ),
            space_id=space_id,
            projection_version=projection.storage_version,
            limit=100000,
            worker_id=f"rebuild:{projection.id}:catch-up",
            graph_id=graph_id,
        )
        processed += delta_result.processed
        succeeded += delta_result.succeeded
        skipped += delta_result.skipped
        failed += delta_result.failed
        dead_lettered += delta_result.dead_lettered
        deferred += delta_result.deferred
        deferred_reason = deferred_reason or delta_result.reason
    process_result = OutboxProcessResult(
        processed=processed,
        succeeded=succeeded,
        skipped=skipped,
        failed=failed,
        dead_lettered=dead_lettered,
        deferred=deferred,
        reason=deferred_reason,
    )
    projection.status = (
        "partial"
        if process_result.failed or process_result.deferred
        else "ready"
    )
    db.commit()
    db.refresh(projection)
    if (
        payload.activate
        and process_result.failed == 0
        and process_result.deferred == 0
    ):
        projection = activate_projection_version(
            db,
            space_id=space_id,
            graph_id=graph_id,
            projection_id=projection.id,
        )
    audit(
        db,
        space_id=space_id,
        viewer=viewer_from_request(request),
        action="report.sync.rebuild",
        target_type="projection",
        target_id=projection.id,
        detail={
            "version": projection.version,
            "graph_id": projection.graph_id,
            "storage_version": projection.storage_version,
            "sync": process_result.__dict__,
        },
    )
    db.commit()
    return {
        "projection_version": {
            "id": projection.id,
            "version": projection.version,
            "resource_id": projection.resource_id,
            "status": projection.status,
            "summary": projection.summary or {},
        },
        "sync": process_result.__dict__,
    }


@router.post("/sync/projection-versions/{projection_id}/activate")
def activate_projection(
    projection_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    graph_id = current_graph_id(request)
    with graph_write_guard(
        db,
        space_id=space_id,
        graph_id=graph_id,
        owner_key=f"activate-graph:{space_id}:{graph_id}:{time.time_ns()}",
    ):
        with _projection_sync_guard(
            db,
            space_id=space_id,
            graph_id=graph_id,
            owner_key=f"activate:{space_id}:{graph_id}:{time.time_ns()}",
        ):
            db.commit()
            return _activate_projection_locked(
                projection_id,
                request=request,
                db=db,
                space_id=space_id,
                graph_id=graph_id,
            )


def _activate_projection_locked(
    projection_id: str,
    *,
    request: Request,
    db: Session,
    space_id: str,
    graph_id: str,
) -> dict[str, Any]:
    try:
        projection = db.get(GraphProjectionVersion, projection_id)
        if (
            projection is None
            or projection.space_id != space_id
            or projection.graph_id != graph_id
        ):
            raise LookupError("投影版本不存在")
        if projection.status == "active":
            return {
                "id": projection.id,
                "version": projection.version,
                "graph_id": projection.graph_id,
                "storage_version": projection.storage_version,
                "resource_id": projection.resource_id,
                "status": projection.status,
                "activated_at": (
                    projection.activated_at.isoformat()
                    if projection.activated_at
                    else None
                ),
            }
        if projection.status not in {
            "ready",
            "inactive",
            "rolled_back",
        }:
            raise ValueError("投影版本尚未完成或当前不可切换")
        target_adapter = BKNRestGraphProjectionAdapter(
            space_id=space_id,
            graph_id=graph_id,
            projection_version=projection.storage_version,
            resource_id=projection.resource_id,
            access_token=_request_access_token(request),
        )
        initial_drain = _process_outbox(
            db,
            target_adapter,
            space_id=space_id,
            projection_version=projection.storage_version,
            limit=100000,
            worker_id=f"activate:{projection.id}",
            graph_id=graph_id,
        )
        if initial_drain.failed or initial_drain.deferred:
            raise HTTPException(
                status_code=409,
                detail=(
                    "投影仍有未同步事件或缺少用户 OAuth 令牌，暂不能激活"
                ),
            )
        for _ in range(3):
            staged = stage_projection_delta(
                db,
                space_id=space_id,
                graph_id=graph_id,
                projection_version=projection.storage_version,
                since=projection.started_at,
            )
            if staged == 0:
                break
            catch_up = _process_outbox(
                db,
                target_adapter,
                space_id=space_id,
                projection_version=projection.storage_version,
                limit=100000,
                worker_id=f"activate:{projection.id}:catch-up",
                graph_id=graph_id,
            )
            if catch_up.failed or catch_up.deferred:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "投影增量追平失败或缺少用户 OAuth 令牌，暂不能激活"
                    ),
                )
        version = activate_projection_version(
            db,
            space_id=space_id,
            projection_id=projection_id,
            rollback=False,
        )
        audit(
            db,
            space_id=space_id,
            viewer=viewer_from_request(request),
            action="report.sync.activate_projection",
            target_type="projection",
            target_id=version.id,
            detail={"version": version.version},
        )
        db.commit()
        return {
            "id": version.id,
            "version": version.version,
            "graph_id": version.graph_id,
            "storage_version": version.storage_version,
            "resource_id": version.resource_id,
            "status": version.status,
            "activated_at": version.activated_at.isoformat()
            if version.activated_at
            else None,
        }
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/sync/projection-versions/{projection_id}/rollback")
def rollback_projection(
    projection_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        space_id = current_space_id(request)
        graph_id = current_graph_id(request)
        projection = db.get(GraphProjectionVersion, projection_id)
        if (
            projection is None
            or projection.space_id != space_id
            or projection.graph_id != graph_id
        ):
            raise LookupError("投影版本不存在")
        if projection.status not in {"ready", "inactive", "rolled_back"}:
            raise ValueError("投影版本尚未完成或当前不可回滚")
        version = activate_projection_version(
            db,
            space_id=space_id,
            projection_id=projection.id,
            rollback=True,
        )
        audit(
            db,
            space_id=space_id,
            viewer=viewer_from_request(request),
            action="report.sync.rollback_projection",
            target_type="projection",
            target_id=version.id,
            detail={
                "graph_id": graph_id,
                "version": version.version,
                "storage_version": version.storage_version,
            },
        )
        db.commit()
        return {
            "id": version.id,
            "graph_id": version.graph_id,
            "version": version.version,
            "storage_version": version.storage_version,
            "resource_id": version.resource_id,
            "status": version.status,
            "activated_at": (
                version.activated_at.isoformat() if version.activated_at else None
            ),
        }
    except Exception as error:
        raise _lookup_error(error) from error


@router.get("/audit")
def audit_logs(
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    action: str = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    viewer = viewer_from_request(request)
    if not can_view_audit(viewer):
        raise HTTPException(status_code=403, detail="无权读取审计日志")
    return list_audit_logs(
        db,
        space_id=current_space_id(request),
        page=page,
        page_size=page_size,
        action=action,
    )
