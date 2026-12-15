from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, datetime
import hashlib
import logging
import mimetypes
from pathlib import Path
import threading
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
from sqlalchemy import func, select, text, update
from sqlalchemy.orm import Session

from ..config import MAX_UPLOAD_BYTES
from ..database import current_space_id, get_db, session_for_space
from ..models import utc_now
from ..storage import storage
from .cache import all_stats
from .document import parse_report_file
from .evaluation import (
    DEFAULT_DATASET_VERSION,
    run_evaluation,
    seed_evaluation_samples,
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
from .model_adapter import (
    OpenAICompatibleEntityReranker,
    OpenAICompatibleStructuredRunner,
    PlatformModelUnavailable,
    resolve_platform_model,
)
from .models import (
    Assertion,
    Entity,
    EvaluationRun,
    ExtractionRun,
    GraphOutbox,
    GraphProjectionVersion,
    Predicate,
    Report,
    ReportChunk,
    ReportEvent,
    ReportVersion,
)
from .repository import (
    create_term,
    compare_extraction_runs,
    assertion_detail,
    create_hard_case,
    create_graph_collection,
    decide_review,
    decide_entity_alignment,
    decide_event_alignment,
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
    list_hard_cases,
    list_reports,
    list_terms,
    merge_entities,
    reconcile_projection,
    report_acls,
    report_assertions_page,
    report_chunks_page,
    report_detail,
    report_events_page,
    report_mentions_page,
    replace_event_identity,
    resolve_hard_case,
    set_report_acl,
    split_entity,
    subgraph,
    sync_overview,
    timeline,
    update_term,
)
from .schemas import (
    ENTITY_TYPES,
    CancelRunRequest,
    EntityAlignmentDecisionRequest,
    EntityMergeRequest,
    EntitySplitRequest,
    EventReplacementRequest,
    EventAlignmentDecisionRequest,
    EvaluationRunRequest,
    LexiconEntryInput,
    OutboxProcessRequest as OutboxRequest,
    RebuildRequest,
    ReportAclRequest,
    ReportGraphCollectionRequest,
    ReviewBatchRequest,
    ReviewRequest,
    HardCaseRequest,
    ReportIngestOptions,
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
    create_rule_profile,
    delete_rule_profile,
    resolve_rule_profile,
    rule_catalog,
    rule_profile_payload,
)
from .structured_rules import (
    STRUCTURED_RULE_FORMAT,
    compile_structured_rule,
    parse_structured_rule_document,
    structured_rule_example,
    structured_rule_metadata,
)
from .service import (
    REPORT_PIPE_CODE,
    create_report_run,
    process_extraction_run,
    retry_extraction_run,
)
from .template import PIPELINE_VERSION, REPORT_GRAPH_PIPELINE_TEMPLATE
from ..task_executors import run_report_task, run_upload_parse, submit_report_extraction
from ..upload_names import safe_upload_filename


router = APIRouter(prefix="/api/report-graph", tags=["report-graph"])
logger = logging.getLogger(__name__)
_EXTRACTION_LOCKS: dict[str, threading.Lock] = {}
_EXTRACTION_LOCKS_GUARD = threading.Lock()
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
    lock_key = f"{space_id}:{report.graph_id}"
    engine = db.get_bind()
    if engine.dialect.name in {"mysql", "mariadb"}:
        lock_name = (
            "report-graph-extract:"
            + hashlib.sha256(lock_key.encode("utf-8")).hexdigest()[:40]
        )
        with engine.connect() as lock_connection:
            acquired = lock_connection.execute(
                text("SELECT GET_LOCK(:name, 600)"),
                {"name": lock_name},
            ).scalar_one()
            if acquired != 1:
                raise RuntimeError("等待同图谱抽取任务锁超时")
            try:
                yield
            finally:
                lock_connection.execute(
                    text("SELECT RELEASE_LOCK(:name)"),
                    {"name": lock_name},
                )
        return
    with _EXTRACTION_LOCKS_GUARD:
        lock = _EXTRACTION_LOCKS.setdefault(lock_key, threading.Lock())
    with lock:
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


def _process_outbox(
    db: Session,
    adapter: GraphProjectionAdapter,
    **kwargs: Any,
) -> OutboxProcessResult:
    try:
        return process_outbox(db, adapter, **kwargs)
    finally:
        close = getattr(adapter, "close", None)
        if callable(close):
            close()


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


def _sync_projection_now(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    access_token: str,
    limit: int = 1000,
) -> OutboxProcessResult:
    projection_version = current_projection_version(
        db,
        space_id=space_id,
        graph_id=graph_id,
    )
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
        return OutboxProcessResult(
            processed=0,
            succeeded=0,
            skipped=0,
            failed=0,
            dead_lettered=0,
            deferred=1 if has_deferred else 0,
            reason="graph_projection_auth_required",
        )
    return _process_outbox(
        db,
        _adapter(db, space_id, graph_id, access_token),
        space_id=space_id,
        projection_version=projection_version,
        limit=limit,
        worker_id="report-graph:auto-sync",
    )


def _review_sync_payload(
    db: Session,
    *,
    request: Request,
) -> dict[str, Any]:
    try:
        result = _sync_projection_now(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            access_token=_request_access_token(request),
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
    model_runner=None,
    reranker=None,
    timezone: str,
    access_token: str,
) -> None:
    from ..task_executors import db_work_slot

    with db_work_slot():
        db = session_for_space(space_id)
        try:
            with _report_extraction_guard(
                db,
                space_id=space_id,
                run_id=run_id,
            ):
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
            sync_result = _sync_projection_now(
                db,
                space_id=space_id,
                graph_id=report.graph_id if report is not None else "default",
                access_token=access_token,
            )
            if run is not None:
                stage_status = dict(run.stage_status or {})
                stage_status["graph_sync"] = sync_result.__dict__
                run.stage_status = stage_status
                db.commit()
        finally:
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


@router.get("/capabilities")
def capabilities(
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    predicates = list(
        db.scalars(
            select(Predicate)
            .where(Predicate.space_id == space_id)
            .order_by(Predicate.canonical_name.asc())
        ).all()
    )
    return {
        "pipeline": REPORT_GRAPH_PIPELINE_TEMPLATE,
        "entity_types": ENTITY_TYPES,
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
    }


@router.get("/rules")
def rules(
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return rule_catalog(db, space_id=current_space_id(request))


@router.post("/rules", status_code=201)
async def upload_rule(
    request: Request,
    file: Annotated[UploadFile, File()],
    name: Annotated[str, Form()] = "",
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
        if structured_upload:
            document, normalized_content = parse_structured_rule_document(
                content,
                file_name=filename,
            )
            pack = compile_structured_rule(normalized_content, file_name=filename)
            stored_content = normalized_content
            stored_name = name.strip() or document.name
            media_type = "application/json"
            metadata = structured_rule_metadata(pack)
        else:
            parsed = await run_upload_parse(parse_report_file, filename, content)
            stored_content = parsed.text
            stored_name = name
            media_type = (
                parsed.media_type
                or mimetypes.guess_type(filename)[0]
                or "application/octet-stream"
            )
            metadata = {
                "rule_format": "natural_language",
                "no_agent_compatible": False,
                "application_mode": "model_prompt",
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
    rule_format: Annotated[str, Query(pattern="^(yaml|json)$")] = "yaml",
) -> dict[str, str]:
    return structured_rule_example(rule_format)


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
    model_version: Annotated[str, Form()] = "rules-report-extractor-v7",
    prompt_version: Annotated[str, Form()] = "report-graph-prompt-v5",
    lexicon_version: Annotated[str, Form()] = "report-graph-lexicon-v1",
    ontology_version: Annotated[str, Form()] = "report-graph-ontology-v1",
    wait: Annotated[bool, Form()] = False,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    require_internal_business_actor(request)
    filename = safe_upload_filename(file.filename or "", "unnamed")
    content = await _read_upload(file)
    viewer = viewer_from_request(request)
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
    try:
        rule_selection = resolve_rule_profile(
            db,
            space_id=current_space_id(request),
            profile_id=rule_profile_id,
        )
    except Exception as error:
        raise _lookup_error(error) from error
    explicit_user_rule = rule_selection.source == "user"
    if (
        extraction_mode == "rules"
        and explicit_user_rule
        and rule_selection.rule_format != STRUCTURED_RULE_FORMAT
    ):
        raise HTTPException(
            status_code=400,
            detail=(
                "“仅内置规则”模式不能执行自然语言 Markdown 用户规则；"
                "请改用 Agent 抽取或结构化 JSON/YAML 规则。"
            ),
        )
    if (
        extraction_mode in {"auto", "model"}
        and explicit_user_rule
        and rule_selection.rule_format == STRUCTURED_RULE_FORMAT
    ):
        raise HTTPException(
            status_code=400,
            detail=(
                "结构化用户规则只用于确定性 rules 抽取；"
                "Agent 模型抽取请选择自然语言 Markdown 规则。"
            ),
        )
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
        rule_version=rule_selection.version,
        rule_checksum=rule_selection.checksum,
        model_version=model_version,
        prompt_version=prompt_version,
        lexicon_version=lexicon_version,
        ontology_version=ontology_version,
    )
    runner = None
    reranker = None
    resolved_model = None
    if options.extraction_mode in {"auto", "model"}:
        try:
            resolved_model = await _resolve_model_or_error(
                request,
                model_id=options.model_id,
                model_name=options.model_name,
            )
        except HTTPException:
            if options.extraction_mode == "model" or explicit_user_rule:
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
            rules=rule_selection.content,
        )
        reranker = OpenAICompatibleEntityReranker(
            access_token=_request_access_token(request),
            model_id=resolved_model.model_id,
            model_name=resolved_model.model_name,
            rules=rule_selection.content,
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
    if created.reused:
        sync_result = _sync_projection_now(
            db,
            space_id=current_space_id(request),
            graph_id=created.report.graph_id,
            access_token=access_token,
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
                "version": rule_selection.version,
            },
        }
    if wait:

        def execute_wait():
            with _report_extraction_guard(
                db,
                space_id=current_space_id(request),
                run_id=created.run.id,
            ):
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
            )
            return wait_result, wait_sync

        result, sync_result = await run_report_task(execute_wait)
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
                "version": rule_selection.version,
            },
        }
    background_tasks.add_task(
        submit_report_extraction,
        _run_background,
        space_id=current_space_id(request),
        run_id=created.run.id,
        model_runner=runner,
        reranker=reranker,
        timezone=options.timezone,
        access_token=access_token,
    )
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
            "version": rule_selection.version,
        },
    }


@router.get("/graph-collections")
def graph_collections(
    request: Request,
    db: Session = Depends(get_db),
) -> list[dict[str, Any]]:
    return list_graph_collections(
        db,
        space_id=current_space_id(request),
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
        )
    except LookupError:
        raise HTTPException(
            status_code=409,
            detail=(
                "原运行指定的用户规则已被删除，无法安全沿用原规则重试；"
                "请重新选择或上传规则后发起新的抽取。"
            ),
        )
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
            rules=rule_selection.content,
        )
        reranker = OpenAICompatibleEntityReranker(
            access_token=_request_access_token(request),
            model_id=selection.model_id,
            model_name=selection.model_name,
            rules=rule_selection.content,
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
            rules=rule_selection.content,
        )
        reranker = OpenAICompatibleEntityReranker(
            access_token=_request_access_token(request),
            model_id=selection.model_id,
            model_name=selection.model_name,
            rules=rule_selection.content,
        )
    try:

        def execute_retry():
            with _report_extraction_guard(
                db,
                space_id=current_space_id(request),
                run_id=run_id,
            ):
                retry_result = retry_extraction_run(
                    db,
                    run_id=run_id,
                    space_id=current_space_id(request),
                    model_runner=runner,
                    reranker=reranker,
                )
            retry_sync = _sync_projection_now(
                db,
                space_id=current_space_id(request),
                graph_id=retry_result.report.graph_id,
                access_token=_request_access_token(request),
            )
            return retry_result, retry_sync

        result, sync_result = await run_report_task(execute_retry)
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
            graph_id=target_report.graph_id,
            access_token=_request_access_token(request),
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
        version = db.get(ReportVersion, report.current_version_id)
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
        version = db.get(ReportVersion, report.current_version_id)
        total_chunks = int(
            db.scalar(
                select(func.count(ReportChunk.id)).where(
                    ReportChunk.report_id == report.id,
                    ReportChunk.report_version_id == report.current_version_id,
                )
            )
            or 0
        )
        resolved_start = max(0, chunk_start or 0)
        if chunk_start is None and chunk_limit is None:
            resolved_limit = min(MAX_SOURCE_TEXT_CHUNKS, total_chunks)
        else:
            resolved_limit = max(1, chunk_limit or 50)
        chunks = list(
            db.scalars(
                select(ReportChunk)
                .where(
                    ReportChunk.report_id == report.id,
                    ReportChunk.report_version_id == report.current_version_id,
                )
                .order_by(ReportChunk.chunk_index.asc())
                .offset(resolved_start)
                .limit(resolved_limit)
            ).all()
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
        return timeline(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            graph_id=current_graph_id(request),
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
        result = decide_entity_alignment(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            viewer=viewer_from_request(request),
            payload=payload,
        )
        sync_result = _sync_projection_now(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            access_token=_request_access_token(request),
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
        return subgraph(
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
            relation_types=[
                item.strip() for item in relation_types.split(",") if item.strip()
            ],
            graph_id=graph_id or current_graph_id(request),
            at=at,
            start_at=start_at,
            end_at=end_at,
            as_of_system_time=as_of_system_time,
            include_history=include_history,
            include_superseded=include_superseded,
            graph_adapter=_adapter(
                db,
                current_space_id(request),
                graph_id or current_graph_id(request),
                _request_access_token(request),
            ),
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
        return graph_overview(
            db,
            space_id=current_space_id(request),
            viewer=viewer_from_request(request),
            graph_id=graph_id or current_graph_id(request),
            max_nodes=max_nodes,
            page=page,
            page_size=page_size,
            include_unreviewed=include_unreviewed,
            mode=mode,
            evidence_depth=evidence_depth,
            relation_types=[
                item.strip() for item in relation_types.split(",") if item.strip()
            ],
            at=at,
            start_at=start_at,
            end_at=end_at,
            as_of_system_time=as_of_system_time,
            include_history=include_history,
            include_superseded=include_superseded,
            include_events=include_events,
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
        result = replace_event_identity(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            viewer=viewer_from_request(request),
            event_id=event_id,
            payload=payload,
        )
        sync_result = _sync_projection_now(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            access_token=_request_access_token(request),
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
        result = decide_event_alignment(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            viewer=viewer_from_request(request),
            payload=payload,
        )
        sync_result = _sync_projection_now(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            access_token=_request_access_token(request),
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
        result = decide_review(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            viewer=viewer_from_request(request),
            payload=payload,
        )
        return {
            **result,
            "saved": True,
            "sync": _review_sync_payload(db, request=request),
        }
    except Exception as error:
        raise _lookup_error(error) from error


@router.post("/reviews/batch")
def batch_review(
    payload: ReviewBatchRequest,
    request: Request,
    db: Session = Depends(get_db),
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
    result = _process_outbox(
        db,
        _adapter(
            db,
            space_id,
            graph_id,
            _request_access_token(request),
        ),
        space_id=space_id,
        projection_version=projection_version,
        limit=payload.limit,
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
        event = replay_dead_letter(
            db,
            space_id=current_space_id(request),
            graph_id=current_graph_id(request),
            dead_letter_id=dead_letter_id,
        )
        audit(
            db,
            space_id=current_space_id(request),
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
    result = reconcile_projection(
        db,
        space_id=current_space_id(request),
        graph_id=current_graph_id(request),
    )
    audit(
        db,
        space_id=current_space_id(request),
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


@router.get("/evaluation")
def evaluation_status(
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    seed_evaluation_samples(db, space_id=space_id)
    runs = list(
        db.scalars(
            select(EvaluationRun)
            .where(EvaluationRun.space_id == space_id)
            .order_by(EvaluationRun.created_at.desc())
            .limit(20)
        ).all()
    )
    if not runs:
        try:
            runs = [run_evaluation(db, space_id=space_id)]
        except Exception:
            db.rollback()
    return {
        "dataset_version": DEFAULT_DATASET_VERSION,
        "runs": [
            {
                "id": item.id,
                "status": item.status,
                "metrics": item.metrics or {},
                "gate_passed": item.gate_passed,
                "model_version": item.model_version,
                "prompt_version": item.prompt_version,
                "lexicon_version": item.lexicon_version,
                "ontology_version": item.ontology_version,
                "created_at": item.created_at.isoformat(),
            }
            for item in runs
        ],
    }


@router.post("/evaluation/run")
async def run_quality_evaluation(
    payload: EvaluationRunRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    runner = None
    evaluation_model_version = payload.model_version
    if payload.extraction_mode == "model":
        selection = await _resolve_model_or_error(
            request,
            model_id=payload.model_id,
            model_name=payload.model_name,
        )
        runner = OpenAICompatibleStructuredRunner(
            access_token=_request_access_token(request),
            model_id=selection.model_id,
            model_name=selection.model_name,
        )
        evaluation_model_version = selection.model_id

    def evaluate():
        return run_evaluation(
            db,
            space_id=current_space_id(request),
            dataset_version=payload.dataset_version,
            thresholds=payload.thresholds,
            model_runner=runner,
            model_version=evaluation_model_version,
            prompt_version=payload.prompt_version,
            lexicon_version=payload.lexicon_version,
            ontology_version=payload.ontology_version,
        )

    try:
        run = await run_report_task(evaluate)
    except RuntimeError as error:
        raise HTTPException(
            status_code=400,
            detail=f"质量评测执行失败：{error}",
        ) from error
    return {
        "id": run.id,
        "status": run.status,
        "gate_passed": run.gate_passed,
        "metrics": run.metrics or {},
    }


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
