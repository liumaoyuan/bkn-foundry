from __future__ import annotations

import asyncio
import json
import logging
import threading
import weakref
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Annotated, Any
from urllib.parse import quote

from fastapi import (
    BackgroundTasks,
    Depends,
    FastAPI,
    File,
    Form,
    HTTPException,
    Query,
    Request,
    UploadFile,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from sqlalchemy import and_, func, or_, select, text
from sqlalchemy.exc import (
    DisconnectionError,
    InterfaceError,
    OperationalError,
    PendingRollbackError,
    TimeoutError as SQLAlchemyTimeoutError,
)
from sqlalchemy.orm import Session, selectinload

from .config import (
    APP_NAME,
    DB_PRESSURE_MONITOR_SECONDS,
    MAX_UPLOAD_BYTES,
)
from .database_pressure import sample_database_pressure
from .database import (
    ControlDatabaseNotInitialized,
    SessionLocal,
    control_database_status,
    current_space_id,
    get_control_db,
    get_db,
    init_database,
    load_pipeline_template,
    resolve_data_space,
    session_for_space,
)
from .downstream_contract import (
    build_quality_report,
    decode_record_cursor,
    encode_record_cursor,
    infer_dataset_schema,
    stable_record_id,
)
from .file_inspector import inspect_file
from .tabular_plan import SheetParsePlan
from .upload_names import safe_upload_filename
from .dataset_service import (
    create_dataset_record,
    dataset_name_conflict,
    dataset_is_targetable,
    prepare_excel_sheet_runs,
    resolve_dataset_reference,
    targetable_dataset_ids,
)
from .dataset_naming import dataset_slug, normalize_dataset_name
from .models import (
    AgentBatchItem,
    AgentBatchPlan,
    AgentBatchRun,
    AutoScanEvent,
    AutoScanJob,
    AutoScanRun,
    DataAsset,
    DataQualityCheck,
    DataSource,
    Dataset,
    DatasetPublication,
    DatasetRecord,
    IngestionRun,
    PipelineTemplate,
    SPACE_TABLE_NAMES,
    DataSourceRoute,
    StageRun,
    utc_now,
)
from .pipeline import run_pipeline
from .instance_mount_service import (
    mark_dataset_mounts_stale,
    mark_run_mounts_stale,
)
from .record_storage import (
    backfill_dedicated_record_keys,
    backfill_dedicated_provenance,
    business_record_key,
    count_dedicated_records,
    delete_dedicated_run,
    drop_dedicated_table,
    iter_dedicated_payloads,
    lock_dataset_for_write,
    page_dedicated_records,
    sample_dedicated_records,
    scope_record_key,
)
from .schemas import (
    DatabaseCatalogRequest,
    DataSourceCreate,
    DataSourceUpdate,
    DatasetOut,
    DatasetPageOut,
    DatasetNameValidationOut,
    DatasetResolveOut,
    DatasetUpdate,
    DatasetRecordOut,
    DatasetRecordChangesOut,
    DatasetSchemaOut,
    InspectionOut,
    RunListItem,
    RunOut,
    TemplateOut,
)
from .seed import TEMPLATES, seed_database
from .storage import storage
from .runtime_metrics import metrics_snapshot
from .task_executors import (
    QueueCapacityError,
    run_upload_parse,
    submit_pipeline_task,
    task_runtime_snapshot,
)
from .agent_catalog import AGENT_PROFILES, get_agent_manifest, get_skill_content
from .agent_api import router as agent_router
from .agent_batch_api import router as agent_batch_router
from .auto_scan import auto_scan_scheduler
from .auto_scan_api import router as auto_scan_router
from .bootstrap_api import router as bootstrap_router
from .capability_api import router as capability_router
from .data_asset_api import router as data_asset_router
from .instance_mount_api import router as instance_mount_router
from .report_graph.router import router as report_graph_router
from .report_graph.security import viewer_from_request
from .space_api import router as space_router
from .source_route_api import router as source_route_router
from .auth import PlatformAuthMiddleware
from .config import CORS_ALLOW_ORIGINS
from .ingestion_service import (
    IngestionValidationError,
    content_fingerprint,
    create_ingestion_run,
    find_duplicate_ingestion_run,
    ingestion_dedupe_fingerprint,
    validate_dataset_file_type,
)
from .data_source_service import (
    prepare_source_config,
    prepare_source_config_update,
    public_source_config,
    resolved_source_config,
    validate_source_config,
)
from .source_connectors import inspect_database_catalog, test_source_connection
from .catalog_sync import (
    CatalogSyncError,
    find_catalog_resource_id,
    sync_space_catalog,
)

logger = logging.getLogger(__name__)
_publication_locks_guard = threading.Lock()
_publication_locks: weakref.WeakKeyDictionary[
    Any,
    dict[str, asyncio.Lock],
] = weakref.WeakKeyDictionary()


def _publication_lock(space_id: str) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    with _publication_locks_guard:
        space_locks = _publication_locks.setdefault(loop, {})
        return space_locks.setdefault(space_id, asyncio.Lock())


def _catalog_conflict(error: Exception) -> bool:
    message = str(error).casefold()
    return any(
        marker in message
        for marker in (
            "目录配置在读取后已被更新",
            "conflict",
            "冲突",
            "并发",
        )
    )


async def sync_catalog_serialized(
    space: Any,
    *,
    access_token: str,
    resource_name: str,
) -> dict[str, Any]:
    async with _publication_lock(space.id):
        for attempt in range(4):
            try:
                return await sync_space_catalog(
                    space,
                    access_token=access_token,
                    resource_name=resource_name,
                )
            except CatalogSyncError as error:
                if attempt >= 3 or not _catalog_conflict(error):
                    raise
                await asyncio.sleep(0.15 * (2**attempt))
    raise CatalogSyncError("Vega 发布重试未完成")


def is_orphan_excel_sheet(
    dataset: Dataset,
    dataset_ids: set[str],
) -> bool:
    metadata = dataset.source_metadata or {}
    return (
        metadata.get("kind") == "excel_sheet"
        and metadata.get("base_dataset_id") not in dataset_ids
    )


def dataset_sample_payloads(
    dataset: Dataset,
    db: Session,
    *,
    sample_size: int,
) -> tuple[int, list[SimpleNamespace]]:
    if dataset.physical_table:
        total = count_dedicated_records(db.get_bind(), dataset.physical_table)
        records = [
            SimpleNamespace(payload=item["payload"])
            for item in sample_dedicated_records(
                db.get_bind(),
                dataset.physical_table,
                limit=sample_size,
            )
        ]
        return total, records
    total = (
        db.scalar(
            select(func.count(DatasetRecord.id)).where(
                DatasetRecord.dataset_id == dataset.id
            )
        )
        or 0
    )
    records = list(
        db.scalars(
            select(DatasetRecord)
            .where(DatasetRecord.dataset_id == dataset.id)
            .order_by(DatasetRecord.created_at.desc(), DatasetRecord.id.desc())
            .limit(sample_size)
        ).all()
    )
    return total, records


def serialize_dataset_publication(
    dataset_id: str,
    publication: DatasetPublication | None,
) -> dict[str, Any]:
    return {
        "dataset_id": dataset_id,
        "catalog_id": publication.catalog_id if publication else "",
        "resource_id": publication.resource_id if publication else "",
        "status": publication.status if publication else "not_published",
        "discovery_started": (publication.discovery_started if publication else False),
        "last_error": publication.last_error if publication else "",
        "last_published_at": (
            publication.last_published_at.isoformat()
            if publication and publication.last_published_at
            else None
        ),
    }


async def refresh_dataset_publication(
    request: Request,
    dataset: Dataset,
    publication: DatasetPublication | None,
    db: Session,
) -> DatasetPublication | None:
    if (
        publication is None
        or publication.resource_id
        or not publication.catalog_id
        or publication.status != "discovering"
    ):
        return publication
    authorization = request.headers.get("authorization", "")
    access_token = (
        authorization[7:].strip() if authorization.startswith("Bearer ") else ""
    )
    resource_id = await find_catalog_resource_id(
        catalog_id=publication.catalog_id,
        resource_name=dataset.physical_table or "dataset_records",
        access_token=access_token,
    )
    if resource_id:
        publication.resource_id = resource_id
        publication.status = "ready"
        publication.last_error = ""
        db.commit()
        db.refresh(publication)
    return publication


def iter_dataset_payloads(dataset: Dataset, db: Session):
    if dataset.physical_table:
        for payload in iter_dedicated_payloads(
            db.get_bind(),
            dataset.physical_table,
        ):
            yield SimpleNamespace(payload=payload)
        return
    statement = (
        select(DatasetRecord)
        .where(DatasetRecord.dataset_id == dataset.id)
        .order_by(DatasetRecord.created_at.asc(), DatasetRecord.id.asc())
        .execution_options(yield_per=1000)
    )
    yield from db.scalars(statement)


def run_full_quality_check(
    check_id: str,
    dataset_id: str,
    space_id: str,
) -> None:
    db = session_for_space(space_id)
    try:
        check = db.get(DataQualityCheck, check_id)
        if check is None:
            return
        check.status = "running"
        check.started_at = utc_now()
        db.commit()
        try:
            dataset = db.get(Dataset, dataset_id)
            if dataset is None:
                raise LookupError("数据集不存在")
            latest_run = db.scalar(
                select(IngestionRun)
                .where(IngestionRun.dataset_id == dataset_id)
                .order_by(IngestionRun.created_at.desc())
                .limit(1)
            )
            total = (
                count_dedicated_records(db.get_bind(), dataset.physical_table)
                if dataset.physical_table
                else (
                    db.scalar(
                        select(func.count(DatasetRecord.id)).where(
                            DatasetRecord.dataset_id == dataset_id
                        )
                    )
                    or 0
                )
            )
            report = build_quality_report(
                iter_dataset_payloads(dataset, db),
                total_records=total,
                primary_key_fields=dataset.upsert_keys or [],
                duplicate_count=latest_run.duplicate_count if latest_run else 0,
                error_count=latest_run.error_count if latest_run else 0,
                scope="full",
            )
            check.total_records = total
            check.report = report
            check.status = "completed"
            check.finished_at = utc_now()
        except Exception as error:
            db.rollback()
            check = db.get(DataQualityCheck, check_id)
            if check is not None:
                check.status = "failed"
                check.error_message = f"{type(error).__name__}: {error}"
                check.finished_at = utc_now()
        db.commit()
    finally:
        db.close()


def serialize_quality_check(check: DataQualityCheck) -> dict[str, Any]:
    return {
        "id": check.id,
        "dataset_id": check.dataset_id,
        "status": check.status,
        "scope": check.scope,
        "total_records": check.total_records,
        "report": check.report or {},
        "error_message": check.error_message,
        "started_at": check.started_at.isoformat() if check.started_at else None,
        "finished_at": check.finished_at.isoformat() if check.finished_at else None,
        "created_at": check.created_at.isoformat(),
    }


async def read_upload_bytes(file: UploadFile) -> bytes:
    declared_size = getattr(file, "size", None)
    if isinstance(declared_size, int) and declared_size > MAX_UPLOAD_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"文件大小 {declared_size} 字节超过上限 {MAX_UPLOAD_BYTES} 字节",
        )
    chunks: list[bytes] = []
    total = 0
    while chunk := await file.read(1024 * 1024):
        total += len(chunk)
        if total > MAX_UPLOAD_BYTES:
            raise HTTPException(status_code=413, detail="文件超过上传大小限制")
        chunks.append(chunk)
    return b"".join(chunks)


async def _database_pressure_monitor() -> None:
    while True:
        db = SessionLocal()
        try:
            sample_database_pressure(db)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("database pressure probe failed", exc_info=True)
        finally:
            db.close()
        await asyncio.sleep(DB_PRESSURE_MONITOR_SECONDS)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    storage.ensure_ready()
    initialized = False
    pressure_task: asyncio.Task[None] | None = None
    try:
        init_database()
        initialized = True
    except ControlDatabaseNotInitialized:
        logger.warning(
            "Data-ingestion control database is not initialized; "
            "waiting for an administrator to configure it in Studio."
        )
    if initialized:
        from .database import SessionLocal

        db = SessionLocal()
        try:
            seed_database(db, include_examples=False)
        finally:
            db.close()
        await auto_scan_scheduler.start()
        pressure_task = asyncio.create_task(
            _database_pressure_monitor(),
            name="database-pressure-monitor",
        )
    try:
        yield
    finally:
        if pressure_task is not None:
            pressure_task.cancel()
            try:
                await pressure_task
            except asyncio.CancelledError:
                pass
        await auto_scan_scheduler.stop()


app = FastAPI(
    title=APP_NAME,
    description="多源数据接入、清洗、入库和过程追踪 API",
    version="0.1.0",
    lifespan=lifespan,
)


async def _database_unavailable_response(
    request: Request,
    _error: Exception,
) -> JSONResponse:
    trace_id = str(
        getattr(request.state, "trace_id", "") or request.headers.get("x-trace-id", "")
    )
    return JSONResponse(
        status_code=503,
        content={
            "error_code": "DATABASE_UNAVAILABLE",
            "message": "数据库暂时繁忙或连接不可用，请稍后重试。",
            "trace_id": trace_id,
        },
        headers={"x-trace-id": trace_id, "x-request-id": trace_id},
    )


for database_error in (
    DisconnectionError,
    InterfaceError,
    OperationalError,
    PendingRollbackError,
    SQLAlchemyTimeoutError,
):
    app.add_exception_handler(database_error, _database_unavailable_response)

if CORS_ALLOW_ORIGINS:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=CORS_ALLOW_ORIGINS,
        allow_credentials=True,
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=[
            "Authorization",
            "Content-Type",
            "Accept-Language",
            "X-Data-Ingestion-Space",
            "x-data-ingestion-agent-session-id",
            "x-trace-id",
        ],
    )
app.add_middleware(PlatformAuthMiddleware)
app.include_router(bootstrap_router)
app.include_router(capability_router)
app.include_router(instance_mount_router)
app.include_router(agent_router)
app.include_router(agent_batch_router)
app.include_router(auto_scan_router)
app.include_router(data_asset_router)
app.include_router(space_router)
app.include_router(source_route_router)
app.include_router(report_graph_router)


def serialize_run(run: IngestionRun) -> dict[str, Any]:
    return RunOut.model_validate(run).model_dump(mode="json")


def template_types_text(types: list[str]) -> str:
    labels = {
        "csv": "CSV",
        "excel": "Excel",
        "pdf": "PDF",
        "txt": "TXT",
        "document": "DOCX",
        "image": "图片",
        "video": "视频",
    }
    return "、".join(labels.get(item, item) for item in types)


def get_template_steps(template_code: str) -> list[dict[str, str]]:
    template = load_pipeline_template(template_code)
    if template:
        return template.steps
    fallback = next(
        (item for item in TEMPLATES if item["code"] == template_code),
        TEMPLATES[0],
    )
    return fallback["steps"]


def add_stages(
    db: Session,
    run: IngestionRun,
    steps: list[dict[str, Any]],
) -> None:
    for sequence, step in enumerate(steps, start=1):
        db.add(
            StageRun(
                run_id=run.id,
                sequence=sequence,
                stage_key=step["key"],
                name=(
                    str(step.get("name") or "").strip()
                    or str(step.get("tool_name") or "").strip()
                    or step["key"]
                ),
                status="pending",
            )
        )


@app.get("/api/health")
async def health() -> dict[str, str]:
    # Keep liveness independent from the shared sync worker pool. Report
    # extraction background tasks run in that pool, so a sync health endpoint
    # can be starved even while the ASGI event loop is still responsive.
    status = control_database_status()
    return {
        "status": "ok",
        "service": "ingestion-api",
        "control_database": "ready" if status.initialized else "uninitialized",
        "time": datetime.now(UTC).isoformat(),
    }


@app.get("/api/metrics")
def runtime_metrics(db: Session = Depends(get_db)) -> dict[str, Any]:
    snapshot = metrics_snapshot()
    snapshot["tasks"] = task_runtime_snapshot()
    database = sample_database_pressure(db)
    snapshot["backpressure"] = metrics_snapshot()["backpressure"]
    snapshot["database"] = database
    return snapshot


@app.get("/api/internal-tables")
def internal_tables() -> dict[str, list[str]]:
    return {"tables": sorted(SPACE_TABLE_NAMES)}


@app.get("/api/storage/info")
def storage_info(
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    info = storage.info()
    space = resolve_data_space(current_space_id(request))
    return {
        **info,
        "space_id": space.id,
        "space_name": space.name,
        "database_backend": space.database_label.split(":", 1)[0],
        "database_label": space.database_label,
        "raw_storage": "raw/<run_id>/<filename>",
        "artifact_storage": "artifacts/<run_id>/",
    }


@app.get("/api/agent/manifest")
def agent_manifest(
    agent_key: str = "marine-data-ingestion-agent",
    db: Session = Depends(get_control_db),
) -> dict[str, Any]:
    if agent_key not in AGENT_PROFILES:
        raise HTTPException(status_code=400, detail="不支持的 Agent 类型")
    return get_agent_manifest(db, agent_key)


@app.get("/api/agent/skill")
def agent_skill(
    agent_key: str = "marine-data-ingestion-agent",
    db: Session = Depends(get_control_db),
) -> dict[str, Any]:
    if agent_key not in AGENT_PROFILES:
        raise HTTPException(status_code=400, detail="不支持的 Agent 类型")
    return get_skill_content(db, agent_key)


@app.get("/api/overview")
def overview(db: Session = Depends(get_db)) -> dict[str, Any]:
    dataset_rows = db.execute(
        select(
            Dataset.id,
            Dataset.source_metadata,
            Dataset.record_count,
        )
    ).all()
    all_dataset_ids = {
        str(dataset_id) for dataset_id, _metadata, _count in dataset_rows
    }
    visible_records = [
        int(record_count or 0)
        for dataset_id, metadata, record_count in dataset_rows
        if not (
            (metadata or {}).get("kind") == "excel_sheet"
            and (metadata or {}).get("base_dataset_id") not in all_dataset_ids
        )
    ]
    dataset_count = len(visible_records)
    # record_count is maintained by the ingestion write path. Summing it avoids
    # issuing one COUNT(*) against every dataset table whenever the overview loads.
    record_count = sum(max(0, item) for item in visible_records)
    run_count = db.scalar(select(func.count(IngestionRun.id))) or 0
    success_count = (
        db.scalar(
            select(func.count(IngestionRun.id)).where(IngestionRun.status == "success")
        )
        or 0
    )
    active_count = (
        db.scalar(
            select(func.count(IngestionRun.id)).where(
                IngestionRun.status.in_(["queued", "running"])
            )
        )
        or 0
    )
    recent = db.scalars(
        select(IngestionRun).order_by(IngestionRun.created_at.desc()).limit(6)
    ).all()
    return {
        "datasets": dataset_count,
        "records": record_count,
        "runs": run_count,
        "success_runs": success_count,
        "active_runs": active_count,
        "success_rate": round((success_count / run_count) * 100, 1) if run_count else 0,
        "recent_runs": [
            RunListItem.model_validate(item).model_dump(mode="json") for item in recent
        ],
    }


@app.get("/api/datasets", response_model=list[DatasetOut])
def datasets(
    q: Annotated[str | None, Query()] = None,
    targetable: Annotated[bool, Query()] = False,
    db: Session = Depends(get_db),
) -> list[Dataset]:
    statement = (
        select(Dataset)
        .options(selectinload(Dataset.publication))
        .order_by(Dataset.created_at.asc())
    )
    if q:
        like = f"%{q}%"
        statement = statement.where(
            or_(Dataset.name.like(like), Dataset.description.like(like))
        )
    rows = list(db.scalars(statement).all())
    dataset_ids = set(db.scalars(select(Dataset.id)).all())
    visible = [
        dataset for dataset in rows if not is_orphan_excel_sheet(dataset, dataset_ids)
    ]
    if not targetable:
        return visible
    allowed_ids = targetable_dataset_ids(db)
    return [
        dataset for dataset in visible if dataset_is_targetable(dataset, allowed_ids)
    ]


@app.get("/api/datasets/page", response_model=DatasetPageOut)
def datasets_page(
    q: Annotated[str | None, Query()] = None,
    targetable: Annotated[bool, Query()] = False,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    statement = select(
        Dataset.id,
        Dataset.source_metadata,
    ).order_by(Dataset.created_at.asc(), Dataset.id.asc())
    if q:
        like = f"%{q}%"
        statement = statement.where(
            or_(Dataset.name.like(like), Dataset.description.like(like))
        )
    rows = db.execute(statement).all()
    all_dataset_ids = set(db.scalars(select(Dataset.id)).all())
    visible_ids = [
        str(dataset_id)
        for dataset_id, metadata in rows
        if not (
            (metadata or {}).get("kind") == "excel_sheet"
            and (metadata or {}).get("base_dataset_id") not in all_dataset_ids
        )
    ]
    if targetable:
        allowed_ids = targetable_dataset_ids(db)
        visible_ids = [
            dataset_id for dataset_id in visible_ids if dataset_id in allowed_ids
        ]
    total = len(visible_ids)
    offset = (page - 1) * page_size
    page_ids = visible_ids[offset : offset + page_size]
    page_rows = {
        item.id: item
        for item in (
            db.scalars(
                select(Dataset)
                .options(selectinload(Dataset.publication))
                .where(Dataset.id.in_(page_ids))
            ).all()
            if page_ids
            else []
        )
    }
    return {
        "items": [
            page_rows[dataset_id] for dataset_id in page_ids if dataset_id in page_rows
        ],
        "total": total,
        "page": page,
        "page_size": page_size,
    }


@app.get("/api/datasets/resolve", response_model=DatasetResolveOut)
def resolve_dataset(
    ref: Annotated[str, Query(min_length=1)],
    targetable: Annotated[bool, Query()] = False,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return resolve_dataset_reference(
        db,
        ref,
        targetable_only=targetable,
    )


@app.get("/api/datasets/validate-name", response_model=DatasetNameValidationOut)
def validate_dataset_name(
    name: Annotated[str, Query()],
    dataset_id: Annotated[str | None, Query()] = None,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    normalized = str(name or "").strip()
    conflict = (
        dataset_name_conflict(
            db,
            normalized,
            exclude_dataset_id=dataset_id or "",
        )
        if normalized
        else None
    )
    return {
        "name": normalized,
        "normalized_name": normalize_dataset_name(normalized),
        "valid": bool(normalized) and len(normalized) <= 120,
        "available": bool(normalized) and len(normalized) <= 120 and conflict is None,
        "conflict_dataset_id": conflict.id if conflict else None,
        "conflict_dataset_name": conflict.name if conflict else "",
    }


@app.post("/api/datasets", response_model=DatasetOut)
def create_dataset(
    name: Annotated[str, Form()],
    description: Annotated[str, Form()] = "",
    data_type: Annotated[str, Form()] = "mixed",
    storage_mode: Annotated[str, Form()] = "dedicated",
    upsert_keys: Annotated[str, Form()] = "",
    source_metadata: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> Dataset:
    # A dataset is the durable unit exposed to downstream consumers. Keep one
    # physical table per dataset so source bindings cannot mix tables together.
    try:
        metadata = json.loads(source_metadata) if source_metadata.strip() else {}
    except (TypeError, ValueError) as error:
        raise HTTPException(
            status_code=400, detail="source_metadata 不是合法 JSON"
        ) from error
    if not isinstance(metadata, dict):
        raise HTTPException(status_code=400, detail="source_metadata 必须是 JSON 对象")
    try:
        return create_dataset_record(
            db,
            name=name,
            description=description,
            data_type=data_type,
            upsert_keys=[
                item.strip() for item in upsert_keys.split(",") if item.strip()
            ],
            source_metadata=metadata,
        )
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail="独立数据表创建失败",
        ) from error


@app.put("/api/datasets/{dataset_id}", response_model=DatasetOut)
def update_dataset(
    dataset_id: str,
    payload: DatasetUpdate,
    db: Session = Depends(get_db),
) -> Dataset:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    values = payload.model_dump(exclude_unset=True)
    if "name" in values and values["name"] is not None:
        name = str(values["name"]).strip()
        if not name:
            raise HTTPException(status_code=400, detail="数据集名称不能为空")
        conflict = dataset_name_conflict(
            db,
            name,
            exclude_dataset_id=dataset.id,
        )
        if conflict is not None:
            raise HTTPException(
                status_code=409,
                detail="同一数据空间内已存在规范化名称相同的数据集",
            )
        slug = dataset_slug(name, fallback=dataset.slug)
        duplicate = db.scalar(
            select(Dataset.id).where(
                Dataset.slug == slug,
                Dataset.id != dataset.id,
            )
        )
        if duplicate:
            raise HTTPException(status_code=409, detail="同名数据集已存在")
        dataset.name = name
        dataset.name_normalized = normalize_dataset_name(name)
        dataset.slug = slug
        dataset.target_table = slug.replace("-", "_")[:120]
    if "description" in values and values["description"] is not None:
        dataset.description = str(values["description"])
    if "data_type" in values and values["data_type"] is not None:
        dataset.data_type = str(values["data_type"])
    if "upsert_keys" in values and values["upsert_keys"] is not None:
        dataset.upsert_keys = [
            str(item).strip() for item in values["upsert_keys"] if str(item).strip()
        ]
        if dataset.upsert_keys:
            database_source_ids = set(
                db.scalars(
                    select(DataSource.id).where(
                        DataSource.source_type.in_({"mysql", "postgres", "postgresql"})
                    )
                ).all()
            )
            if dataset.physical_table:
                backfill_dedicated_record_keys(
                    db.get_bind(),
                    dataset.physical_table,
                    dataset.upsert_keys,
                    scoped_source_ids=database_source_ids,
                )
            else:
                for record in db.scalars(
                    select(DatasetRecord).where(DatasetRecord.dataset_id == dataset.id)
                ).all():
                    record.record_key = business_record_key(
                        dataset.upsert_keys,
                        record.payload or {},
                    )
                    if record.record_key and record.source_id in database_source_ids:
                        record.record_key = scope_record_key(
                            record.record_key,
                            record.source_object,
                        )
    db.commit()
    db.refresh(dataset)
    return dataset


@app.get("/api/datasets/{dataset_id}", response_model=DatasetOut)
def dataset_detail(
    dataset_id: str,
    db: Session = Depends(get_db),
) -> Dataset:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    return dataset


@app.delete("/api/datasets/{dataset_id}", status_code=204)
def delete_dataset(
    dataset_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> Response:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    dataset_links = list(db.execute(select(Dataset.id, Dataset.source_metadata)).all())
    child_ids_by_parent: dict[str, list[str]] = {}
    for candidate_id, metadata in dataset_links:
        parent_id = str((metadata or {}).get("base_dataset_id") or "")
        if parent_id:
            child_ids_by_parent.setdefault(parent_id, []).append(candidate_id)
    dataset_ids = [dataset_id]
    pending = [dataset_id]
    while pending:
        parent_id = pending.pop()
        for child_id in child_ids_by_parent.get(parent_id, []):
            if child_id not in dataset_ids:
                dataset_ids.append(child_id)
                pending.append(child_id)
    dataset_rows = list(
        db.scalars(select(Dataset).where(Dataset.id.in_(dataset_ids))).all()
    )
    physical_tables = {
        item.physical_table for item in dataset_rows if item.physical_table
    }
    active = db.scalar(
        select(IngestionRun.id).where(
            IngestionRun.dataset_id.in_(dataset_ids),
            IngestionRun.status.in_(["queued", "running"]),
        )
    )
    if active:
        raise HTTPException(status_code=409, detail="数据集仍有运行中的入库任务")
    active_batch = db.scalar(
        select(AgentBatchItem.id)
        .join(
            AgentBatchPlan,
            AgentBatchPlan.id == AgentBatchItem.plan_id,
        )
        .where(
            AgentBatchItem.target_dataset_id.in_(dataset_ids),
            AgentBatchItem.status.in_(["queued", "running"]),
            AgentBatchPlan.status.in_(["approved", "running"]),
        )
        .limit(1)
    )
    if active_batch:
        raise HTTPException(
            status_code=409, detail="数据集仍被待执行或运行中的入库批次引用"
        )
    run_ids = list(
        db.scalars(
            select(IngestionRun.id).where(IngestionRun.dataset_id.in_(dataset_ids))
        )
    )
    stored_paths: set[str] = set()
    if run_ids:
        for source_path, artifact_path in db.execute(
            select(IngestionRun.source_path, IngestionRun.artifact_path).where(
                IngestionRun.id.in_(run_ids)
            )
        ):
            if source_path:
                stored_paths.add(source_path)
            if artifact_path:
                stored_paths.add(artifact_path)
        for stored_path, thumbnail_path, preview_path in db.execute(
            select(
                DataAsset.stored_path,
                DataAsset.thumbnail_path,
                DataAsset.preview_path,
            ).where(DataAsset.run_id.in_(run_ids))
        ):
            stored_paths.update(
                path for path in (stored_path, thumbnail_path, preview_path) if path
            )
    try:
        db.query(DataSourceRoute).filter(
            DataSourceRoute.target_dataset_id.in_(dataset_ids)
        ).delete(synchronize_session=False)
        job_ids = select(AutoScanJob.id).where(AutoScanJob.dataset_id.in_(dataset_ids))
        scan_run_ids = select(AutoScanRun.id).where(AutoScanRun.job_id.in_(job_ids))
        db.query(AutoScanEvent).filter(
            AutoScanEvent.scan_run_id.in_(scan_run_ids)
        ).delete(synchronize_session=False)
        db.query(AutoScanRun).filter(AutoScanRun.job_id.in_(job_ids)).delete(
            synchronize_session=False
        )
        db.query(AutoScanJob).filter(AutoScanJob.dataset_id.in_(dataset_ids)).delete(
            synchronize_session=False
        )
        db.query(DatasetPublication).filter(
            DatasetPublication.dataset_id.in_(dataset_ids)
        ).delete(synchronize_session=False)
        db.query(DataQualityCheck).filter(
            DataQualityCheck.dataset_id.in_(dataset_ids)
        ).delete(synchronize_session=False)
        if run_ids:
            db.query(AgentBatchRun).filter(AgentBatchRun.run_id.in_(run_ids)).delete(
                synchronize_session=False
            )
            db.query(DataAsset).filter(DataAsset.run_id.in_(run_ids)).delete(
                synchronize_session=False
            )
            db.query(StageRun).filter(StageRun.run_id.in_(run_ids)).delete(
                synchronize_session=False
            )
        db.query(DatasetRecord).filter(
            DatasetRecord.dataset_id.in_(dataset_ids)
        ).delete(synchronize_session=False)
        db.query(AgentBatchRun).filter(
            AgentBatchRun.dataset_id.in_(dataset_ids)
        ).delete(synchronize_session=False)
        if run_ids:
            db.query(IngestionRun).filter(IngestionRun.id.in_(run_ids)).delete(
                synchronize_session=False
            )
        db.query(Dataset).filter(Dataset.id.in_(dataset_ids)).delete(
            synchronize_session=False
        )
        db.commit()
        mount_db = SessionLocal()
        try:
            actor = getattr(
                getattr(request.state, "caller", None),
                "subject",
                "system:dataset-deleted",
            )
            for deleted_dataset_id in dataset_ids:
                mark_dataset_mounts_stale(
                    mount_db,
                    source_space_id=current_space_id(request),
                    dataset_id=deleted_dataset_id,
                    actor=actor,
                )
            mount_db.commit()
        except Exception as error:
            mount_db.rollback()
            logger.warning(
                "Failed to mark dataset mounts stale: %s",
                error,
            )
        finally:
            mount_db.close()
        referenced_paths: set[str] = set()
        for source_path, artifact_path in db.execute(
            select(IngestionRun.source_path, IngestionRun.artifact_path)
        ):
            referenced_paths.update(
                path for path in (source_path, artifact_path) if path
            )
        for stored_path, thumbnail_path, preview_path in db.execute(
            select(
                DataAsset.stored_path,
                DataAsset.thumbnail_path,
                DataAsset.preview_path,
            )
        ):
            referenced_paths.update(
                path for path in (stored_path, thumbnail_path, preview_path) if path
            )
        for stored_path in stored_paths:
            if stored_path in referenced_paths:
                continue
            try:
                storage.delete(stored_path)
            except Exception:
                logger.warning("Failed to delete dataset file: %s", stored_path)
        for physical_table in physical_tables:
            drop_dedicated_table(db.get_bind(), physical_table)
    except Exception as error:
        db.rollback()
        raise HTTPException(
            status_code=409, detail="数据集删除失败，仍有引用"
        ) from error
    return Response(status_code=204)


@app.get("/api/datasets/{dataset_id}/schema", response_model=DatasetSchemaOut)
def dataset_schema(
    dataset_id: str,
    sample_size: Annotated[int, Query(ge=1, le=500)] = 100,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    total, records = dataset_sample_payloads(dataset, db, sample_size=sample_size)
    return infer_dataset_schema(
        records,
        total_records=total,
        primary_key_fields=dataset.upsert_keys or [],
    )


@app.get("/api/datasets/{dataset_id}/quality")
def dataset_quality(
    dataset_id: str,
    sample_size: Annotated[int, Query(ge=1, le=500)] = 200,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    total, records = dataset_sample_payloads(dataset, db, sample_size=sample_size)
    latest_run = db.scalar(
        select(IngestionRun)
        .where(IngestionRun.dataset_id == dataset_id)
        .order_by(IngestionRun.created_at.desc())
        .limit(1)
    )
    return build_quality_report(
        records,
        total_records=total,
        primary_key_fields=dataset.upsert_keys or [],
        duplicate_count=latest_run.duplicate_count if latest_run else 0,
        error_count=latest_run.error_count if latest_run else 0,
    )


@app.post("/api/datasets/{dataset_id}/quality-checks", status_code=202)
def create_full_quality_check(
    dataset_id: str,
    request: Request,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    if db.get(Dataset, dataset_id) is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    check = DataQualityCheck(
        dataset_id=dataset_id,
        scope="full",
        status="queued",
    )
    db.add(check)
    db.commit()
    db.refresh(check)
    background_tasks.add_task(
        submit_pipeline_task,
        run_full_quality_check,
        check.id,
        dataset_id,
        current_space_id(request),
        task_key=f"quality:{dataset_id}",
        priority=10,
    )
    return serialize_quality_check(check)


@app.get("/api/datasets/{dataset_id}/quality-checks/latest")
def latest_full_quality_check(
    dataset_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    if db.get(Dataset, dataset_id) is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    check = db.scalar(
        select(DataQualityCheck)
        .where(
            DataQualityCheck.dataset_id == dataset_id,
            DataQualityCheck.scope == "full",
        )
        .order_by(DataQualityCheck.created_at.desc())
        .limit(1)
    )
    return (
        serialize_quality_check(check)
        if check is not None
        else {
            "id": "",
            "dataset_id": dataset_id,
            "status": "not_started",
            "scope": "full",
            "total_records": 0,
            "report": {},
            "error_message": "",
            "started_at": None,
            "finished_at": None,
            "created_at": None,
        }
    )


@app.get("/api/datasets/{dataset_id}/quality-checks/{check_id}")
def full_quality_check(
    dataset_id: str,
    check_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    check = db.get(DataQualityCheck, check_id)
    if check is None or check.dataset_id != dataset_id:
        raise HTTPException(status_code=404, detail="质量检查任务不存在")
    return serialize_quality_check(check)


@app.post("/api/datasets/{dataset_id}/provenance/backfill")
def backfill_dataset_provenance(
    dataset_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    runs = list(
        db.scalars(
            select(IngestionRun).where(IngestionRun.dataset_id == dataset_id)
        ).all()
    )
    run_metadata = {
        run.id: {
            "source_id": run.source_id,
            "source_object": run.source_object,
            "original_name": run.original_name,
            "source_path": run.source_path,
        }
        for run in runs
    }
    changed = 0
    if dataset.physical_table:
        changed = backfill_dedicated_provenance(
            db.get_bind(),
            dataset.physical_table,
            run_metadata,
        )
    else:
        row_number = 0
        records = db.scalars(
            select(DatasetRecord)
            .where(DatasetRecord.dataset_id == dataset_id)
            .order_by(DatasetRecord.created_at.asc(), DatasetRecord.id.asc())
        )
        for record in records:
            row_number += 1
            if record.source_object and record.source_locator:
                continue
            metadata = run_metadata.get(record.run_id, {})
            source_object = str(
                record.source_object
                or metadata.get("source_object")
                or metadata.get("original_name")
                or ""
            )
            record.source_id = record.source_id or metadata.get("source_id")
            record.source_object = source_object
            if not record.source_locator:
                record.source_locator = {
                    "kind": "legacy_backfill",
                    "file": source_object,
                    "row_number": row_number,
                    "source_uri": metadata.get("source_path") or "",
                }
            changed += 1
        db.commit()
    return {
        "dataset_id": dataset_id,
        "updated_records": changed,
        "status": "completed",
    }


@app.get("/api/datasets/{dataset_id}/publication")
async def dataset_publication(
    dataset_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    publication = db.get(DatasetPublication, dataset_id)
    publication = await refresh_dataset_publication(
        request,
        dataset,
        publication,
        db,
    )
    return serialize_dataset_publication(
        dataset_id,
        publication,
    )


@app.post("/api/datasets/{dataset_id}/publish")
async def publish_dataset(
    dataset_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    space = resolve_data_space(current_space_id(request))
    authorization = request.headers.get("authorization", "")
    access_token = (
        authorization[7:].strip() if authorization.startswith("Bearer ") else ""
    )
    publication = db.get(DatasetPublication, dataset_id)
    if publication is None:
        publication = DatasetPublication(dataset_id=dataset_id)
        db.add(publication)
    try:
        result = await sync_catalog_serialized(
            space,
            access_token=access_token,
            resource_name=dataset.physical_table or "dataset_records",
        )
        publication.catalog_id = str(result.get("catalog_id") or "")
        publication.resource_id = str(result.get("resource_id") or "")
        publication.discovery_started = bool(result.get("discovery_started"))
        publication.status = (
            "ready"
            if publication.resource_id
            else "discovering"
            if publication.discovery_started
            else "catalog_ready"
        )
        publication.last_error = ""
        publication.last_published_at = utc_now()
        db.commit()
        db.refresh(publication)
        return serialize_dataset_publication(dataset_id, publication)
    except Exception as error:
        db.rollback()
        publication = db.get(DatasetPublication, dataset_id)
        if publication is None:
            publication = DatasetPublication(dataset_id=dataset_id)
            db.add(publication)
        publication.status = "failed"
        publication.last_error = f"{type(error).__name__}: {error}"
        publication.last_published_at = utc_now()
        db.commit()
        message = (
            str(error)
            if isinstance(error, CatalogSyncError)
            else f"Vega 发布失败：{type(error).__name__}: {error}"
        )
        raise HTTPException(status_code=502, detail=message) from error


@app.get("/api/datasets/{dataset_id}/contract")
async def dataset_contract(
    dataset_id: str,
    request: Request,
    sample_size: Annotated[int, Query(ge=1, le=500)] = 200,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")

    def build_contract():
        total, records = dataset_sample_payloads(
            dataset,
            db,
            sample_size=sample_size,
        )
        contract_schema = infer_dataset_schema(
            records,
            total_records=total,
            primary_key_fields=dataset.upsert_keys or [],
        )
        latest_run = db.scalar(
            select(IngestionRun)
            .where(IngestionRun.dataset_id == dataset_id)
            .order_by(IngestionRun.created_at.desc())
            .limit(1)
        )
        contract_quality = build_quality_report(
            records,
            total_records=total,
            primary_key_fields=dataset.upsert_keys or [],
            duplicate_count=latest_run.duplicate_count if latest_run else 0,
            error_count=latest_run.error_count if latest_run else 0,
        )
        return contract_schema, contract_quality

    schema, quality = await run_upload_parse(build_contract)
    publication = db.get(DatasetPublication, dataset_id)
    publication = await refresh_dataset_publication(
        request,
        dataset,
        publication,
        db,
    )
    return {
        "dataset": DatasetOut.model_validate(dataset).model_dump(mode="json"),
        "schema": schema,
        "quality": quality,
        "publication": serialize_dataset_publication(
            dataset_id,
            publication,
        ),
    }


@app.get(
    "/api/datasets/{dataset_id}/records/changes",
    response_model=DatasetRecordChangesOut,
)
def dataset_record_changes(
    dataset_id: str,
    cursor: Annotated[str | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 200,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    if dataset.physical_table:
        clauses = ["1=1"]
        params: dict[str, Any] = {"limit": limit + 1}
        if cursor:
            try:
                position = decode_record_cursor(cursor, dataset_id)
            except ValueError as error:
                raise HTTPException(status_code=400, detail=str(error)) from error
            clauses.append(
                "(created_at > :cursor_time OR "
                "(created_at = :cursor_time AND id > :cursor_id))"
            )
            params.update(
                {
                    "cursor_time": position.created_at.replace(tzinfo=None),
                    "cursor_id": position.record_id,
                }
            )
        with db.get_bind().connect() as connection:
            rows = (
                connection.execute(
                    text(
                        "SELECT id, run_id, fingerprint, record_key, data_type, "
                        "asset_path, source_id, source_object, source_locator, "
                        "payload, created_at "
                        f"FROM `{dataset.physical_table}` "
                        f"WHERE {' AND '.join(clauses)} "
                        "ORDER BY created_at ASC, id ASC LIMIT :limit"
                    ),
                    params,
                )
                .mappings()
                .all()
            )
        has_more = len(rows) > limit
        visible_rows = rows[:limit]
        visible = [
            {
                "id": row["id"],
                "dataset_id": dataset_id,
                "run_id": row["run_id"],
                "data_type": row["data_type"],
                "record_key": row["record_key"],
                "payload": (
                    json.loads(row["payload"])
                    if isinstance(row["payload"], str)
                    else row["payload"]
                ),
                "asset_path": row["asset_path"],
                "source_id": row["source_id"],
                "source_object": row["source_object"],
                "source_locator": (
                    json.loads(row["source_locator"])
                    if isinstance(row["source_locator"], str)
                    else row["source_locator"] or {}
                ),
                "stable_record_id": stable_record_id(
                    dataset_id,
                    str(row["fingerprint"]),
                    str(row["record_key"] or ""),
                ),
                "created_at": row["created_at"],
            }
            for row in visible_rows
        ]
        next_cursor = None
        if visible_rows:
            last = visible_rows[-1]
            next_cursor = encode_record_cursor(
                DatasetRecord(
                    id=last["id"],
                    dataset_id=dataset_id,
                    created_at=last["created_at"],
                )
            )
        return {
            "items": visible,
            "next_cursor": next_cursor or cursor,
            "has_more": has_more,
        }
    statement = select(DatasetRecord).where(DatasetRecord.dataset_id == dataset_id)
    if cursor:
        try:
            position = decode_record_cursor(cursor, dataset_id)
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        statement = statement.where(
            or_(
                DatasetRecord.created_at > position.created_at,
                and_(
                    DatasetRecord.created_at == position.created_at,
                    DatasetRecord.id > position.record_id,
                ),
            )
        )
    records = db.scalars(
        statement.order_by(
            DatasetRecord.created_at.asc(),
            DatasetRecord.id.asc(),
        ).limit(limit + 1)
    ).all()
    has_more = len(records) > limit
    visible = records[:limit]
    return {
        "items": [
            DatasetRecordOut.model_validate(item).model_dump(mode="json")
            for item in visible
        ],
        "next_cursor": (encode_record_cursor(visible[-1]) if visible else cursor),
        "has_more": has_more,
    }


@app.get("/api/templates", response_model=list[TemplateOut])
def templates(db: Session = Depends(get_control_db)) -> list[PipelineTemplate]:
    return list(
        db.scalars(
            select(PipelineTemplate)
            .where(PipelineTemplate.enabled.is_(True))
            .order_by(PipelineTemplate.created_at.asc())
        ).all()
    )


@app.get("/api/templates/{template_code}", response_model=TemplateOut)
def template_detail(
    template_code: str,
    db: Session = Depends(get_control_db),
) -> PipelineTemplate:
    template = db.scalar(
        select(PipelineTemplate).where(PipelineTemplate.code == template_code)
    )
    if template is None:
        raise HTTPException(status_code=404, detail="入库管线不存在")
    return template


def serialize_source(source: DataSource) -> dict[str, Any]:
    return {
        "id": source.id,
        "name": source.name,
        "source_type": source.source_type,
        "config": public_source_config(source.config),
        "status": source.status,
        "last_checked_at": (
            source.last_checked_at.isoformat() if source.last_checked_at else None
        ),
        "created_at": source.created_at.isoformat(),
    }


@app.get("/api/sources")
def sources(
    limit: Annotated[int, Query(ge=1, le=1000)] = 500,
    db: Session = Depends(get_db),
) -> list[dict[str, Any]]:
    items = db.scalars(
        select(DataSource).order_by(DataSource.created_at.asc()).limit(limit)
    ).all()
    return [serialize_source(item) for item in items]


@app.post("/api/sources/database-catalog")
def database_source_catalog(
    payload: DatabaseCatalogRequest,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    source = db.get(DataSource, payload.source_id) if payload.source_id else None
    if payload.source_id and source is None:
        raise HTTPException(status_code=404, detail="数据源不存在")
    source_type = source.source_type if source is not None else payload.source_type
    config = resolved_source_config(source) if source is not None else {}
    config.update(
        {
            key: value
            for key, value in payload.config.items()
            if value is not None and value != ""
        }
    )
    try:
        return inspect_database_catalog(
            source_type,
            config,
            table_name=payload.table_name,
        )
    except Exception as error:
        raise HTTPException(
            status_code=502,
            detail=f"数据库表结构读取失败：{type(error).__name__}: {error}",
        ) from error


@app.post("/api/sources")
def create_source(
    payload: DataSourceCreate,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    name = payload.name.strip()
    if not name:
        raise HTTPException(status_code=400, detail="请填写数据源名称")
    try:
        validate_source_config(payload.source_type, payload.config)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    source = DataSource(
        name=name,
        source_type=payload.source_type,
        config=prepare_source_config(payload.config),
        status="ready" if payload.source_type == "upload" else "configured",
    )
    db.add(source)
    db.commit()
    db.refresh(source)
    return serialize_source(source)


@app.put("/api/sources/{source_id}")
def update_source(
    source_id: str,
    payload: DataSourceUpdate,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    source = db.get(DataSource, source_id)
    if source is None:
        raise HTTPException(status_code=404, detail="数据源不存在")
    values = payload.model_dump(exclude_unset=True)
    if "name" in values and values["name"] is not None:
        name = str(values["name"]).strip()
        if not name:
            raise HTTPException(status_code=400, detail="数据源名称不能为空")
        source.name = name
    target_source_type = str(values.get("source_type") or source.source_type)
    target_config = (
        values["config"]
        if "config" in values and values["config"] is not None
        else source.config
    )
    try:
        validate_source_config(target_source_type, target_config)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    source.source_type = target_source_type
    if "config" in values and values["config"] is not None:
        source.config = prepare_source_config_update(
            source.config or {},
            values["config"],
        )
    source.status = "ready" if source.source_type == "upload" else "configured"
    source.last_checked_at = None
    db.commit()
    db.refresh(source)
    return serialize_source(source)


@app.post("/api/sources/{source_id}/test")
def test_source(source_id: str, db: Session = Depends(get_db)) -> dict[str, Any]:
    source = db.get(DataSource, source_id)
    if source is None:
        raise HTTPException(status_code=404, detail="数据源不存在")
    config = resolved_source_config(source)
    try:
        details = test_source_connection(source.source_type, config)
        source.status = "ready"
        source.last_checked_at = utc_now()
        db.commit()
        db.refresh(source)
        return {
            **serialize_source(source),
            "test_result": details,
        }
    except Exception as error:
        source.status = "error"
        source.last_checked_at = utc_now()
        db.commit()
        raise HTTPException(
            status_code=502,
            detail=f"{type(error).__name__}: {error}",
        ) from error


@app.delete("/api/sources/{source_id}", status_code=204)
def delete_source(source_id: str, db: Session = Depends(get_db)) -> Response:
    source = db.get(DataSource, source_id)
    if source is None:
        raise HTTPException(status_code=404, detail="数据源不存在")
    try:
        db.query(DataSourceRoute).filter(DataSourceRoute.source_id == source_id).delete(
            synchronize_session=False
        )
        db.query(AutoScanJob).filter(AutoScanJob.source_id == source_id).delete(
            synchronize_session=False
        )
        db.query(IngestionRun).filter(IngestionRun.source_id == source_id).update(
            {IngestionRun.source_id: None},
            synchronize_session=False,
        )
        db.delete(source)
        db.commit()
    except Exception as error:
        db.rollback()
        raise HTTPException(
            status_code=409, detail="数据源删除失败，仍有引用"
        ) from error
    return Response(status_code=204)


@app.get("/api/runs", response_model=list[RunListItem])
def runs(
    status: Annotated[str | None, Query()] = None,
    dataset_id: Annotated[str | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    db: Session = Depends(get_db),
) -> list[IngestionRun]:
    statement = select(IngestionRun)
    if status:
        statement = statement.where(IngestionRun.status == status)
    if dataset_id:
        statement = statement.where(IngestionRun.dataset_id == dataset_id)
    statement = statement.order_by(IngestionRun.created_at.desc()).limit(limit)
    return list(db.scalars(statement).all())


@app.get("/api/runs/page")
def runs_page(
    status: Annotated[str | None, Query()] = None,
    dataset_id: Annotated[str | None, Query()] = None,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 100,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    filters = []
    if status:
        filters.append(IngestionRun.status == status)
    if dataset_id:
        filters.append(IngestionRun.dataset_id == dataset_id)
    total = db.scalar(select(func.count(IngestionRun.id)).where(*filters)) or 0
    items = db.scalars(
        select(IngestionRun)
        .where(*filters)
        .order_by(IngestionRun.created_at.desc(), IngestionRun.id.desc())
        .offset((page - 1) * page_size)
        .limit(page_size)
    ).all()
    return {
        "items": [
            RunListItem.model_validate(item).model_dump(mode="json") for item in items
        ],
        "page": page,
        "page_size": page_size,
        "total": total,
    }


@app.get("/api/runs/{run_id}")
def run_detail(run_id: str, db: Session = Depends(get_db)) -> dict[str, Any]:
    run = db.scalar(
        select(IngestionRun)
        .where(IngestionRun.id == run_id)
        .options(selectinload(IngestionRun.stages))
    )
    if run is None:
        raise HTTPException(status_code=404, detail="入库任务不存在")
    return serialize_run(run)


@app.delete("/api/runs/{run_id}", status_code=204)
def delete_run(
    run_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> Response:
    run = db.get(IngestionRun, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="入库任务不存在")
    if run.status in {"queued", "running"}:
        raise HTTPException(status_code=409, detail="运行中的入库任务不能删除")
    source_path = run.source_path
    artifact_path = run.artifact_path
    dataset_id = run.dataset_id
    dataset = db.get(Dataset, dataset_id)
    asset_paths = {
        path
        for stored_path, thumbnail_path, preview_path in db.execute(
            select(
                DataAsset.stored_path,
                DataAsset.thumbnail_path,
                DataAsset.preview_path,
            ).where(DataAsset.run_id == run_id)
        )
        for path in (stored_path, thumbnail_path, preview_path)
        if path
    }
    try:
        db.query(DataAsset).filter(DataAsset.run_id == run_id).delete(
            synchronize_session=False
        )
        db.query(StageRun).filter(StageRun.run_id == run_id).delete(
            synchronize_session=False
        )
        if dataset is not None and dataset.physical_table:
            delete_dedicated_run(
                db.get_bind(),
                dataset.physical_table,
                run_id,
            )
        else:
            db.query(DatasetRecord).filter(DatasetRecord.run_id == run_id).delete(
                synchronize_session=False
            )
        db.delete(run)
        db.flush()
        source_path_still_referenced = bool(
            source_path
            and db.scalar(
                select(IngestionRun.id)
                .where(IngestionRun.source_path == source_path)
                .limit(1)
            )
        )
        if dataset is not None:
            dataset.record_count = (
                count_dedicated_records(db.get_bind(), dataset.physical_table)
                if dataset.physical_table
                else (
                    db.scalar(
                        select(func.count(DatasetRecord.id)).where(
                            DatasetRecord.dataset_id == dataset_id
                        )
                    )
                    or 0
                )
            )
        db.commit()
        mount_db = SessionLocal()
        try:
            mark_run_mounts_stale(
                mount_db,
                source_space_id=current_space_id(request),
                run_id=run_id,
                actor=getattr(
                    getattr(request.state, "caller", None),
                    "subject",
                    "system:run-deleted",
                ),
            )
            mount_db.commit()
        except Exception as error:
            mount_db.rollback()
            logger.warning(
                "Failed to mark run mounts stale: %s",
                error,
            )
        finally:
            mount_db.close()
        for uri in {source_path, artifact_path, *asset_paths}:
            if uri and not (uri == source_path and source_path_still_referenced):
                try:
                    storage.delete(uri)
                except Exception:
                    logger.warning("Failed to delete stored object: %s", uri)
    except Exception as error:
        db.rollback()
        logger.exception("Failed to delete ingestion run: %s", run_id)
        raise HTTPException(status_code=409, detail="入库任务删除失败") from error
    return Response(status_code=204)


@app.post("/api/uploads/inspect", response_model=InspectionOut)
async def inspect_upload(
    file: Annotated[UploadFile, File()],
    sheet_plans: Annotated[str, Form()] = "",
) -> dict[str, Any]:
    filename = safe_upload_filename(file.filename or "", "unnamed")
    content = await read_upload_bytes(file)
    try:
        parsed_plans = json.loads(sheet_plans) if sheet_plans.strip() else None
        if parsed_plans is not None and not isinstance(parsed_plans, (dict, list)):
            raise ValueError("sheet_plans 必须是对象或数组")
        return await run_upload_parse(
            inspect_file,
            filename,
            content,
            sheet_plans=parsed_plans,
        )
    except Exception as error:
        raise HTTPException(
            status_code=422,
            detail=f"文件预览失败：{type(error).__name__}: {error}",
        ) from error


@app.post("/api/runs")
async def create_run(
    background_tasks: BackgroundTasks,
    request: Request,
    file: Annotated[UploadFile, File()],
    dataset_id: Annotated[str, Form()],
    template_code: Annotated[str, Form()] = "tabular_standard",
    source_id: Annotated[str | None, Form()] = None,
    parse_plan: Annotated[str, Form()] = "",
    resource_key: Annotated[str, Form()] = "",
    member_key: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    viewer = viewer_from_request(request)
    filename = safe_upload_filename(file.filename or "", "unnamed")
    content = await read_upload_bytes(file)
    source = db.get(DataSource, source_id) if source_id else None
    try:
        parsed_plan = json.loads(parse_plan) if parse_plan.strip() else None
        if parsed_plan is not None and not isinstance(parsed_plan, dict):
            raise ValueError("parse_plan 必须是 JSON 对象")
        resolved_plan = SheetParsePlan.from_value(
            parsed_plan,
            sheet_name=str((parsed_plan or {}).get("sheet_name") or ""),
        )
    except (TypeError, ValueError) as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    dedupe_fingerprint = ingestion_dedupe_fingerprint(
        content,
        parse_plans=resolved_plan.as_dict(),
    )
    target_dataset = lock_dataset_for_write(db, dataset_id)
    if target_dataset is None:
        raise HTTPException(status_code=404, detail="目标数据集不存在")
    try:
        inspection = await run_upload_parse(
            inspect_file,
            filename,
            content,
            sheet_plans=(
                {resolved_plan.sheet_name or filename: resolved_plan.as_dict()}
                if parsed_plan is not None
                else None
            ),
        )
        validate_dataset_file_type(
            target_dataset,
            str(inspection["file_type"]),
        )
    except IngestionValidationError as error:
        raise HTTPException(
            status_code=error.status_code,
            detail=str(error),
        ) from error
    except Exception as error:
        raise HTTPException(
            status_code=422,
            detail=f"文件无法识别：{type(error).__name__}: {error}",
        ) from error
    duplicate = find_duplicate_ingestion_run(
        db,
        dataset_id=dataset_id,
        fingerprint=content_fingerprint(content),
        dedupe_fingerprint=dedupe_fingerprint,
    )
    if duplicate is not None:
        return {
            **serialize_run(duplicate),
            "duplicate": True,
        }

    try:
        run = create_ingestion_run(
            db,
            filename=filename,
            content=content,
            dataset_id=dataset_id,
            template_code=template_code,
            source_id=source_id,
            space_id=current_space_id(request),
            source_object=source.name if source is not None else filename,
            resource_key=resource_key,
            member_key=member_key,
            source_context={
                "kind": "file",
                "filename": filename,
                "resource_key": resource_key,
                "member_key": member_key,
                "owner_subject": viewer.subject,
                "owner_is_admin": viewer.is_admin,
                **resolved_plan.as_dict(),
                "parse_plan": resolved_plan.as_dict(),
                "sheet_title": inspection.get("sheet_title", ""),
                "preamble_text": inspection.get("preamble_text", []),
            },
            inspection_override=inspection,
            dedupe_fingerprint=dedupe_fingerprint,
        )
    except IngestionValidationError as error:
        raise HTTPException(
            status_code=error.status_code,
            detail=str(error),
        ) from error
    try:
        submit_pipeline_task(
            run_pipeline,
            run.id,
            current_space_id(request),
            task_key=f"dataset:{dataset_id}",
            priority=0,
        )
    except QueueCapacityError as error:
        run.status = "failed"
        run.error_message = str(error)
        run.finished_at = utc_now()
        db.commit()
        raise HTTPException(status_code=429, detail=str(error)) from error
    return serialize_run(run)


@app.post("/api/runs/excel-sheets")
async def create_excel_sheet_runs(
    background_tasks: BackgroundTasks,
    request: Request,
    file: Annotated[UploadFile, File()],
    dataset_id: Annotated[str, Form()],
    template_code: Annotated[str, Form()] = "tabular_standard",
    source_id: Annotated[str | None, Form()] = None,
    sheet_names: Annotated[str, Form()] = "[]",
    sheet_plans: Annotated[str, Form()] = "",
    resource_key: Annotated[str, Form()] = "",
    member_key: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    filename = safe_upload_filename(file.filename or "", "unnamed")
    content = await read_upload_bytes(file)
    base_dataset = db.get(Dataset, dataset_id)
    if base_dataset is None:
        raise HTTPException(status_code=404, detail="命名基准数据集不存在")
    try:
        validate_dataset_file_type(base_dataset, "excel")
    except IngestionValidationError as error:
        raise HTTPException(
            status_code=error.status_code,
            detail=str(error),
        ) from error
    try:
        try:
            parsed_sheet_names = json.loads(sheet_names)
        except (TypeError, ValueError) as error:
            raise ValueError("sheet_names 不是合法 JSON") from error
        if not isinstance(parsed_sheet_names, list):
            raise ValueError("sheet_names 必须是数组")
        requested_names = [
            str(item).strip() for item in parsed_sheet_names if str(item).strip()
        ]
        try:
            parsed_sheet_plans = (
                json.loads(sheet_plans) if sheet_plans.strip() else None
            )
        except (TypeError, ValueError) as error:
            raise ValueError("sheet_plans 不是合法 JSON") from error
        if parsed_sheet_plans is not None and not isinstance(
            parsed_sheet_plans,
            (dict, list),
        ):
            raise ValueError("sheet_plans 必须是对象或数组")

        def prepare_sheet_runs():
            inspection = inspect_file(
                filename,
                content,
                sheet_plans=parsed_sheet_plans,
            )
            if inspection["file_type"] != "excel":
                raise ValueError("当前文件不是 Excel 工作簿")
            source = db.get(DataSource, source_id) if source_id else None
            return prepare_excel_sheet_runs(
                db,
                base_dataset=base_dataset,
                filename=filename,
                content=content,
                template_code=template_code,
                source_id=source_id,
                space_id=current_space_id(request),
                source_object=source.name if source is not None else filename,
                resource_key=resource_key,
                member_key=member_key,
                sheet_names=requested_names,
                source_context={
                    "kind": "file",
                    "filename": filename,
                    "source_id": source_id,
                },
                inspection=inspection,
                sheet_plans=parsed_sheet_plans,
            )

        plans = await run_upload_parse(prepare_sheet_runs)
    except IngestionValidationError as error:
        raise HTTPException(
            status_code=error.status_code,
            detail=str(error),
        ) from error
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except Exception as error:
        raise HTTPException(
            status_code=422,
            detail=f"Excel 工作表拆分失败：{type(error).__name__}: {error}",
        ) from error

    for plan in plans:
        if not plan.duplicate:
            try:
                submit_pipeline_task(
                    run_pipeline,
                    plan.run.id,
                    current_space_id(request),
                    task_key=f"dataset:{plan.dataset.id}",
                    priority=0,
                )
            except QueueCapacityError as error:
                plan.run.status = "failed"
                plan.run.error_message = str(error)
                plan.run.finished_at = utc_now()
                db.commit()
    return {
        "items": [
            {
                "dataset": DatasetOut.model_validate(plan.dataset),
                "run": {
                    **serialize_run(plan.run),
                    "duplicate": plan.duplicate,
                },
                "duplicate": plan.duplicate,
            }
            for plan in plans
        ]
    }


@app.post("/api/runs/{run_id}/retry")
def retry_run(
    run_id: str,
    background_tasks: BackgroundTasks,
    request: Request,
    db: Session = Depends(get_db),
    control_db: Session = Depends(get_control_db),
) -> dict[str, Any]:
    previous = db.get(IngestionRun, run_id)
    if previous is None:
        raise HTTPException(status_code=404, detail="原任务不存在")
    dataset = db.get(Dataset, previous.dataset_id)
    if dataset is None:
        raise HTTPException(status_code=409, detail="原任务目标数据集不存在")
    try:
        validate_dataset_file_type(dataset, previous.file_type)
    except IngestionValidationError as error:
        raise HTTPException(
            status_code=error.status_code,
            detail=str(error),
        ) from error
    if not previous.source_path or not storage.exists(previous.source_path):
        raise HTTPException(status_code=409, detail="原始文件已丢失，无法重试")
    template = control_db.scalar(
        select(PipelineTemplate).where(
            PipelineTemplate.code == previous.template_code,
            PipelineTemplate.enabled.is_(True),
        )
    )
    if template is None:
        raise HTTPException(status_code=409, detail="原任务使用的管线已删除或停用")
    content = storage.read_bytes(previous.source_path)
    new_run = IngestionRun(
        dataset_id=previous.dataset_id,
        source_id=previous.source_id,
        template_code=previous.template_code,
        status="queued",
        original_name=previous.original_name,
        source_object=previous.source_object or previous.original_name,
        source_context=previous.source_context or {"kind": "file"},
        file_type=previous.file_type,
        media_type=previous.media_type,
        file_size=previous.file_size,
        fingerprint=content_fingerprint(content),
        dedupe_fingerprint=previous.dedupe_fingerprint or content_fingerprint(content),
        incremental_cursor_before=previous.incremental_cursor_before,
        incremental_cursor_after="",
    )
    db.add(new_run)
    db.flush()
    new_run.source_path = storage.save_bytes(
        "raw",
        new_run.id,
        previous.original_name,
        content,
        space_id=current_space_id(request),
    )
    add_stages(db, new_run, template.steps)
    db.commit()
    try:
        submit_pipeline_task(
            run_pipeline,
            new_run.id,
            current_space_id(request),
            task_key=f"dataset:{previous.dataset_id}",
            priority=20,
        )
    except QueueCapacityError as error:
        new_run.status = "failed"
        new_run.error_message = str(error)
        new_run.finished_at = utc_now()
        db.commit()
        raise HTTPException(status_code=429, detail=str(error)) from error
    db.refresh(new_run)
    return serialize_run(new_run)


@app.post("/api/runs/{run_id}/cancel")
def cancel_run(
    run_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    run = db.get(IngestionRun, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="入库任务不存在")
    if run.status not in {"queued", "running"}:
        raise HTTPException(
            status_code=409,
            detail="只有排队中或运行中的入库任务可以取消",
        )
    run.cancel_requested = True
    if run.status == "queued":
        run.status = "cancelled"
        run.finished_at = utc_now()
        run.error_message = "入库任务已取消"
        for stage in run.stages:
            if stage.status in {"pending", "running"}:
                stage.status = "cancelled"
                stage.finished_at = utc_now()
                stage.summary = {"error": "入库任务在开始执行前已取消"}
    db.commit()
    db.refresh(run)
    return serialize_run(run)


@app.get("/api/datasets/{dataset_id}/records")
def dataset_records(
    dataset_id: str,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    q: Annotated[str | None, Query()] = None,
    run_id: Annotated[str | None, Query()] = None,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    if dataset.physical_table:
        total, items = page_dedicated_records(
            db.get_bind(),
            dataset.physical_table,
            page=page,
            page_size=page_size,
            query=q or "",
            run_id=run_id or "",
        )
        return {
            "total": total,
            "page": page,
            "page_size": page_size,
            "items": [
                {
                    **item,
                    "dataset_id": dataset_id,
                    "stable_record_id": stable_record_id(
                        dataset_id,
                        str(item["fingerprint"]),
                        str(item.get("record_key") or ""),
                    ),
                }
                for item in items
            ],
        }
    statement = select(DatasetRecord).where(DatasetRecord.dataset_id == dataset_id)
    count_statement = select(func.count(DatasetRecord.id)).where(
        DatasetRecord.dataset_id == dataset_id
    )
    if q:
        like = f"%{q}%"
        statement = statement.where(DatasetRecord.payload.cast(str).like(like))
        count_statement = count_statement.where(
            DatasetRecord.payload.cast(str).like(like)
        )
    if run_id:
        statement = statement.where(DatasetRecord.run_id == run_id)
        count_statement = count_statement.where(DatasetRecord.run_id == run_id)
    total = db.scalar(count_statement) or 0
    records = db.scalars(
        statement.order_by(DatasetRecord.created_at.desc())
        .offset((page - 1) * page_size)
        .limit(page_size)
    ).all()
    return {
        "total": total,
        "page": page,
        "page_size": page_size,
        "items": [
            DatasetRecordOut.model_validate(item).model_dump(mode="json")
            for item in records
        ],
    }


@app.get("/api/runs/{run_id}/asset")
def download_source_asset(run_id: str, db: Session = Depends(get_db)) -> Response:
    run = db.get(IngestionRun, run_id)
    if run is None or not run.source_path:
        raise HTTPException(status_code=404, detail="原始文件不存在")
    if not storage.exists(run.source_path):
        raise HTTPException(status_code=404, detail="原始文件已丢失")
    try:
        content = storage.read_bytes(run.source_path)
    except Exception as error:
        raise HTTPException(status_code=404, detail="原始文件已丢失") from error
    if not content:
        raise HTTPException(status_code=404, detail="原始文件已丢失")
    encoded = quote(run.original_name)
    return Response(
        content=content,
        media_type=run.media_type or "application/octet-stream",
        headers={
            "Content-Disposition": f"attachment; filename*=UTF-8''{encoded}",
        },
    )


@app.get("/api/runs/{run_id}/asset/preview")
def preview_source_asset(run_id: str, db: Session = Depends(get_db)) -> Response:
    run = db.get(IngestionRun, run_id)
    if run is None or not run.source_path:
        raise HTTPException(status_code=404, detail="原始文件不存在")
    if run.file_type not in {"image", "video"}:
        raise HTTPException(status_code=415, detail="当前资源不是可预览图片或视频")
    quality = getattr(run, "quality_metadata", {}) or {}
    metadata = (
        quality.get("metadata") if isinstance(quality.get("metadata"), dict) else {}
    )
    if str(metadata.get("validation_status") or "").lower() in {
        "failed",
        "invalid",
    }:
        raise HTTPException(status_code=409, detail="媒体未通过解码校验，禁止预览")
    if not storage.exists(run.source_path):
        raise HTTPException(status_code=404, detail="原始文件已丢失")
    try:
        import io

        from PIL import Image, ImageOps

        content = storage.read_bytes(run.source_path)
        if run.file_type == "image":
            with Image.open(io.BytesIO(content)) as source:
                image = ImageOps.exif_transpose(source)
                image.seek(0)
                image.thumbnail((1600, 1600))
                if image.mode in {"RGBA", "LA"} or (
                    image.mode == "P" and "transparency" in image.info
                ):
                    converted = image.convert("RGBA")
                    background = Image.new("RGB", converted.size, "white")
                    background.paste(converted, mask=converted.getchannel("A"))
                    preview = background
                else:
                    preview = image.convert("RGB")
                output = io.BytesIO()
                preview.save(output, format="JPEG", quality=88, optimize=True)
        elif run.file_type == "video":
            asset = db.scalar(
                select(DataAsset)
                .where(DataAsset.run_id == run.id)
                .order_by(DataAsset.created_at.desc())
                .limit(1)
            )
            if (
                asset is not None
                and asset.thumbnail_path
                and storage.exists(asset.thumbnail_path)
            ):
                output = io.BytesIO(storage.read_bytes(asset.thumbnail_path))
            else:
                from .media_inspection import video_cover_frame

                output = io.BytesIO(video_cover_frame(content))
    except Exception as error:
        if isinstance(error, HTTPException):
            raise
        media_label = "视频" if run.file_type == "video" else "图片"
        raise HTTPException(
            status_code=422,
            detail=f"{media_label}预览生成失败：{type(error).__name__}",
        ) from error
    return Response(
        content=output.getvalue(),
        media_type="image/jpeg",
        headers={"Cache-Control": "private, max-age=3600"},
    )


@app.get("/api/runs/{run_id}/asset/stream")
def stream_source_video(run_id: str, db: Session = Depends(get_db)) -> Response:
    run = db.get(IngestionRun, run_id)
    if run is None or not run.source_path:
        raise HTTPException(status_code=404, detail="原始文件不存在")
    if run.file_type != "video":
        raise HTTPException(status_code=415, detail="当前资源不是视频")
    quality = run.quality_metadata or {}
    metadata = (
        quality.get("metadata") if isinstance(quality.get("metadata"), dict) else {}
    )
    if str(metadata.get("validation_status") or "").lower() == "failed":
        raise HTTPException(status_code=409, detail="视频未通过真实解码校验，禁止预览")
    asset = db.scalar(
        select(DataAsset)
        .where(DataAsset.run_id == run.id)
        .order_by(DataAsset.created_at.desc())
        .limit(1)
    )
    if asset is not None and asset.preview_path and storage.exists(asset.preview_path):
        return Response(
            content=storage.read_bytes(asset.preview_path),
            media_type="video/mp4",
            headers={"Cache-Control": "private, max-age=3600"},
        )
    if not storage.exists(run.source_path):
        raise HTTPException(status_code=404, detail="原始文件已丢失")
    content = storage.read_bytes(run.source_path)
    if bool(metadata.get("browser_preview_supported")):
        media_type = run.media_type or "video/mp4"
    else:
        try:
            from .media_inspection import video_browser_preview

            content = video_browser_preview(content)
            media_type = "video/mp4"
        except Exception as error:
            raise HTTPException(
                status_code=422,
                detail=f"浏览器兼容预览生成失败：{type(error).__name__}: {error}",
            ) from error
    return Response(
        content=content,
        media_type=media_type,
        headers={"Cache-Control": "private, max-age=3600"},
    )
