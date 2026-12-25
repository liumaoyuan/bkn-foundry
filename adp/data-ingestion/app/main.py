from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import threading
import time
import weakref
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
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
from fastapi.responses import JSONResponse, Response, StreamingResponse
from sqlalchemy import and_, func, or_, select, text
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.postgresql import insert as postgresql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import (
    DisconnectionError,
    InterfaceError,
    OperationalError,
    PendingRollbackError,
    TimeoutError as SQLAlchemyTimeoutError,
)
from sqlalchemy.orm import Session, selectinload

from .config import (
    APP_ENV,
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
    excel_sheet_dedupe_fingerprint,
    hidden_catalog_dataset_ids,
    prepare_excel_sheet_runs,
    resolve_dataset_reference,
    targetable_dataset_ids,
)
from .dataset_table_service import (
    AmbiguousDatasetTableError,
    match_or_create_dataset_table,
    recalculate_dataset_record_count,
    resolve_dataset_table,
    shared_record_conditions,
    stable_record_id_for_table,
    table_uses_physical_storage,
    table_serializable,
    tables_for_dataset,
)
from .dataset_naming import dataset_slug, normalize_dataset_name
from .models import (
    AgentBatchItem,
    AgentBatchPlan,
    AgentBatchRun,
    AutoScanEvent,
    AutoScanJob,
    AutoScanRun,
    BulkBatch,
    BulkBatchItem,
    DataAsset,
    DataQualityCheck,
    DataSource,
    Dataset,
    DatasetPublication,
    DatasetRecord,
    DatasetRecordDedupe,
    DatasetRecordRevision,
    DatasetRecordSnapshot,
    DatasetTable,
    DatasetTablePublication,
    IngestionBatch,
    IngestionRun,
    PipelineTemplate,
    SPACE_TABLE_NAMES,
    DataSourceRoute,
    StageRun,
    utc_now,
)
from .pipeline import run_pipeline
from .query_safety import iter_ordered_models, ordered_models
from .publication_context import publication_context_from_request
from .instance_mount_service import (
    mark_dataset_mounts_stale,
    mark_run_mounts_stale,
)
from .version_service import mark_dataset_deleted, write_audit_log
from .record_storage import (
    backfill_dedicated_record_keys,
    backfill_dedicated_provenance,
    business_record_key,
    count_dedicated_records,
    delete_dedicated_run,
    display_record_payload,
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
    DatasetDeleteRequest,
    DatasetOut,
    DatasetPageOut,
    DatasetNameValidationOut,
    DatasetResolveOut,
    DatasetUpdate,
    DatasetRecordOut,
    DatasetRecordChangesOut,
    DatasetRestoreRequest,
    DatasetSchemaOut,
    InspectionOut,
    RunListItem,
    RunOut,
    TemplateOut,
)
from .seed import TEMPLATES, seed_database
from .storage import storage
from .runtime_metrics import increment, metrics_snapshot, observe_ms
from .task_executors import (
    QueueCapacityError,
    run_upload_parse,
    submit_pipeline_task,
    task_runtime_snapshot,
)
from .agent_catalog import AGENT_PROFILES, get_agent_manifest, get_skill_content
from .agent_api import router as agent_router
from .agent_batch_api import router as agent_batch_router
from .bulk_batch_api import router as bulk_batch_router
from .structured_profile_api import router as structured_profile_router
from .structured_profile import StructuredParseProfileSpec
from .structured_profile_service import (
    profile_snapshot_payload,
    resolve_structured_profile,
)
from .structured_ingestion import structured_format
from .bulk_batch_service import enqueue_existing_ingestion_run
from .auto_scan import auto_scan_scheduler
from .auto_scan_api import router as auto_scan_router
from .bootstrap_api import router as bootstrap_router
from .capability_api import router as capability_router
from .data_asset_api import router as data_asset_router
from .dataset_table_api import router as dataset_table_router
from .dataset_export_api import router as dataset_export_router
from .instance_mount_api import router as instance_mount_router
from .report_graph.router import router as report_graph_router
from .report_graph.export_router import router as report_graph_export_router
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
    refresh_ingestion_batch_status,
    resolve_version_group_current_flags,
    validate_dataset_file_type,
    validate_pipeline_dataset_type,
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


def _publication_auth_failure(error: Exception) -> bool:
    message = str(error).casefold()
    return any(
        marker in message
        for marker in (
            "认证失败",
            "unauthorized",
            "access token is not valid",
            "oauth info is not active",
            "http 401",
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
        total = count_dedicated_records(db.connection(), dataset.physical_table)
        records = [
            SimpleNamespace(payload=item["payload"])
            for item in sample_dedicated_records(
                db.connection(),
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
    records = ordered_models(
        db,
        select(DatasetRecord).where(DatasetRecord.dataset_id == dataset.id),
        model=DatasetRecord,
        order_by=(
            DatasetRecord.created_at.desc(),
            DatasetRecord.id.desc(),
        ),
        limit=sample_size,
    )
    return total, records


def table_sample_payloads(
    table: DatasetTable,
    db: Session,
    *,
    sample_size: int,
) -> tuple[int, list[SimpleNamespace]]:
    table_filter = (
        ""
        if table.is_default or table.legacy_dataset_id
        else table.id
    )
    if table_uses_physical_storage(db, table):
        total = count_dedicated_records(
            db.connection(),
            table.physical_table,
            table_id=table_filter,
        )
        records = [
            SimpleNamespace(payload=item["payload"])
            for item in sample_dedicated_records(
                db.connection(),
                table.physical_table,
                limit=sample_size,
                table_id=table_filter,
            )
        ]
        return total, records
    total = (
        db.scalar(
            select(func.count(DatasetRecord.id)).where(
                *shared_record_conditions(
                    dataset_id=table.dataset_id,
                    table=table,
                ),
                DatasetRecord.is_deleted.is_(False),
            )
        )
        or 0
    )
    records = ordered_models(
        db,
        select(DatasetRecord).where(
                *shared_record_conditions(
                    dataset_id=table.dataset_id,
                    table=table,
                ),
                DatasetRecord.is_deleted.is_(False),
        ),
        model=DatasetRecord,
        order_by=(
            DatasetRecord.created_at.desc(),
            DatasetRecord.id.desc(),
        ),
        limit=sample_size,
    )
    return total, [
        SimpleNamespace(payload=record.payload or {})
        for record in records
    ]


def table_payload_iterator(
    table: DatasetTable,
    db: Session,
):
    if table_uses_physical_storage(db, table):
        table_filter = (
            ""
            if table.is_default or table.legacy_dataset_id
            else table.id
        )
        for payload in iter_dedicated_payloads(
            db.get_bind(),
            table.physical_table,
            table_id=table_filter,
        ):
            yield SimpleNamespace(payload=payload)
        return
    for record in db.scalars(
        select(DatasetRecord).where(
            *shared_record_conditions(
                dataset_id=table.dataset_id,
                table=table,
            ),
            DatasetRecord.is_deleted.is_(False),
        )
    ):
        yield SimpleNamespace(payload=record.payload or {})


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


def serialize_table_publication(
    publication: DatasetTablePublication,
    table: DatasetTable,
) -> dict[str, Any]:
    return {
        "table_id": table.id,
        "dataset_id": table.dataset_id,
        "table_name": table.display_name,
        "resource_id": publication.resource_id,
        "status": publication.status,
        "last_error": publication.last_error,
        "last_published_at": publication.last_published_at.isoformat()
        if publication.last_published_at
        else None,
        "updated_at": publication.updated_at.isoformat()
        if publication.updated_at
        else None,
    }


def _refresh_dataset_publication_aggregate(
    db: Session,
    dataset_id: str,
) -> str:
    publication = _ensure_dataset_publication(db, dataset_id)
    publication = db.scalar(
        select(DatasetPublication)
        .where(DatasetPublication.dataset_id == dataset_id)
        .with_for_update()
    ) or publication
    tables = tables_for_dataset(
        db,
        dataset_id,
        create_default=False,
    )
    publications = [
        db.get(DatasetTablePublication, table.id)
        for table in tables
    ]
    statuses = {
        publication.status
        for publication in publications
        if publication is not None
    }
    if "failed" in statuses:
        status = "failed"
    elif tables and all(
        publication is not None and publication.status == "ready"
        for publication in publications
    ):
        status = "ready"
    elif "discovering" in statuses:
        status = "discovering"
    elif "pending" in statuses or "catalog_ready" in statuses:
        status = "pending"
    else:
        status = "not_published"
    publication.status = status
    publication.last_error = "；".join(
        item.last_error
        for item in publications
        if item is not None and item.last_error
    )[:4000]
    publication.last_published_at = utc_now()
    for table, item in zip(tables, publications):
        table.publication_status = (
            item.status if item is not None else "not_published"
        )
    return status


def _ensure_dataset_publication(
    db: Session,
    dataset_id: str,
) -> DatasetPublication:
    dialect = db.get_bind().dialect.name
    values = {
        "dataset_id": dataset_id,
        "catalog_id": "",
        "resource_id": "",
        "status": "not_published",
        "discovery_started": False,
        "last_error": "",
        "last_published_at": None,
        "updated_at": utc_now(),
    }
    if dialect in {"mysql", "mariadb"}:
        statement = mysql_insert(DatasetPublication).values(**values)
        db.execute(
            statement.on_duplicate_key_update(
                dataset_id=statement.inserted.dataset_id,
            )
        )
    elif dialect == "postgresql":
        db.execute(
            postgresql_insert(DatasetPublication)
            .values(**values)
            .on_conflict_do_nothing(index_elements=["dataset_id"])
        )
    elif dialect == "sqlite":
        db.execute(
            sqlite_insert(DatasetPublication)
            .values(**values)
            .on_conflict_do_nothing(index_elements=["dataset_id"])
        )
    else:
        publication = db.get(DatasetPublication, dataset_id)
        if publication is None:
            db.add(DatasetPublication(dataset_id=dataset_id))
            db.flush()
    publication = db.get(DatasetPublication, dataset_id)
    if publication is None:
        publication = db.scalar(
            select(DatasetPublication)
            .where(DatasetPublication.dataset_id == dataset_id)
            .with_for_update()
        )
    if publication is None:
        raise RuntimeError("数据集发布记录创建失败")
    return publication


def _refresh_dataset_publication_aggregate_safely(
    db: Session,
    dataset_id: str,
) -> str:
    last_error: Exception | None = None
    for _attempt in range(3):
        try:
            db.rollback()
            if db.get(Dataset, dataset_id) is None:
                return ""
            status = _refresh_dataset_publication_aggregate(db, dataset_id)
            db.commit()
            return status
        except Exception as error:
            db.rollback()
            last_error = error
            if _attempt < 2:
                time.sleep(0.05 * (_attempt + 1))
    logger.warning(
        "Dataset publication aggregate refresh failed dataset_id=%s: %s",
        dataset_id,
        last_error,
    )
    return ""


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
    yield from iter_ordered_models(
        db,
        select(DatasetRecord).where(DatasetRecord.dataset_id == dataset.id),
        model=DatasetRecord,
        order_by=(
            DatasetRecord.created_at.asc(),
            DatasetRecord.id.asc(),
        ),
    )


_TABLE_TYPE_PIPELINE_CODES = {
    "tabular": "tabular_standard",
    "document": "document_standard",
    "ocr": "ocr_standard",
    "media": "media_standard",
}


def quality_pipeline_code(
    *,
    table: DatasetTable | None = None,
    latest_run: IngestionRun | None = None,
    dataset: Dataset | None = None,
) -> str:
    if table is not None:
        metadata = dict(table.source_metadata or {})
        return (
            str(
                (latest_run.template_code if latest_run is not None else "")
                or metadata.get("pipeline_code")
                or ""
            ).strip()
            or _TABLE_TYPE_PIPELINE_CODES.get(str(table.table_type or ""), "")
        )
    if dataset is not None:
        return {
            "tabular": "tabular_standard",
            "document": "document_standard",
            "ocr": "ocr_standard",
            "media": "media_standard",
        }.get(str(dataset.data_type or ""), "")
    return ""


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
            table = None
            if check.table_id:
                table, _tables, error = resolve_dataset_table(
                    db,
                    dataset_id=dataset_id,
                    table_id=check.table_id,
                    create_default=False,
                )
                if table is None:
                    raise LookupError(error or "目标表不存在")
                dataset = db.get(Dataset, table.dataset_id) or db.get(
                    Dataset,
                    dataset_id,
                )
            else:
                dataset = db.get(Dataset, dataset_id)
            if dataset is None:
                raise LookupError("数据集不存在")
            latest_run_rows = ordered_models(
                db,
                select(IngestionRun).where(
                    *(
                        [
                            IngestionRun.table_id == table.id,
                        ]
                        if table is not None
                        else [IngestionRun.dataset_id == dataset_id]
                    ),
                ),
                model=IngestionRun,
                order_by=(IngestionRun.created_at.desc(),),
                limit=1,
            )
            latest_run = latest_run_rows[0] if latest_run_rows else None
            if table is not None:
                total = int(table.record_count or 0)
                payload_source = table_payload_iterator(table, db)
                primary_keys = list(table.upsert_keys or [])
            else:
                total = (
                    count_dedicated_records(db.connection(), dataset.physical_table)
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
                payload_source = iter_dataset_payloads(dataset, db)
                primary_keys = list(dataset.upsert_keys or [])
            report = build_quality_report(
                payload_source,
                total_records=total,
                primary_key_fields=primary_keys,
                duplicate_count=latest_run.duplicate_count if latest_run else 0,
                error_count=latest_run.error_count if latest_run else 0,
                scope="full",
                pipeline_code=quality_pipeline_code(
                    table=table,
                    latest_run=latest_run,
                    dataset=dataset if table is None else None,
                ),
            )
            check.total_records = total
            check.report = report
            check.status = "completed"
            check.finished_at = utc_now()
            if table is not None:
                table.quality_status = (
                    "passed"
                    if report.get("status") == "passed"
                    else "failed"
                )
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
        "table_id": check.table_id or "",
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
        from .bulk_worker import bulk_batch_worker

        db = SessionLocal()
        try:
            seed_database(db, include_examples=False)
        finally:
            db.close()
        if APP_ENV != "test":
            bulk_batch_worker.start()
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
        if initialized and APP_ENV != "test":
            from .bulk_worker import bulk_batch_worker

            bulk_batch_worker.stop()


app = FastAPI(
    title=APP_NAME,
    description="多源数据接入、清洗、入库和过程追踪 API",
    version="0.1.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def _api_runtime_metrics(request: Request, call_next):
    started = time.perf_counter()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = int(response.status_code)
        return response
    finally:
        observe_ms(
            "api_request_ms",
            (time.perf_counter() - started) * 1000,
        )
        increment(
            "api_request_errors" if status_code >= 500 else "api_requests",
            1,
        )


async def _database_unavailable_response(
    request: Request,
    _error: Exception,
) -> JSONResponse:
    trace_id = str(
        getattr(request.state, "trace_id", "") or request.headers.get("x-trace-id", "")
    )
    logger.warning(
        "Database unavailable trace_id=%s error=%s: %s",
        trace_id,
        type(_error).__name__,
        str(_error)[:500],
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
app.include_router(bulk_batch_router)
app.include_router(structured_profile_router)
app.include_router(auto_scan_router)
app.include_router(data_asset_router)
app.include_router(dataset_table_router)
app.include_router(dataset_export_router)
app.include_router(space_router)
app.include_router(source_route_router)
app.include_router(report_graph_router)
app.include_router(report_graph_export_router)


def serialize_run(
    run: IngestionRun,
    *,
    is_current: bool | None = None,
) -> dict[str, Any]:
    run_data = {
        column.key: getattr(run, column.key)
        for column in IngestionRun.__table__.columns
    }
    run_data["table_name"] = run.table_name
    run_data["stages"] = sorted(
        run.stages,
        key=lambda item: (int(item.sequence or 0), str(item.id or "")),
    )
    run_data["assets"] = sorted(
        run.assets,
        key=lambda item: (
            item.created_at.isoformat() if item.created_at else "",
            str(item.id or ""),
        ),
    )
    payload = RunOut.model_validate(run_data).model_dump(mode="json")
    if is_current is not None:
        payload["is_current"] = is_current
    return payload


def serialize_run_list_item(
    run: IngestionRun,
    *,
    is_current: bool | None = None,
) -> dict[str, Any]:
    payload = RunListItem.model_validate(run).model_dump(mode="json")
    if is_current is not None:
        payload["is_current"] = is_current
    return payload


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
    waiting_statuses = (
        "pending_upload",
        "awaiting_approval",
        "queued",
        "waiting_capacity",
    )
    waiting_count = int(
        db.scalar(
            select(func.count(BulkBatchItem.id)).where(
                BulkBatchItem.status.in_(waiting_statuses)
            )
        )
        or 0
    )
    running_count = int(
        db.scalar(
            select(func.count(BulkBatchItem.id)).where(
                BulkBatchItem.status == "running"
            )
        )
        or 0
    )
    oldest_waiting = db.scalar(
        select(func.min(BulkBatchItem.created_at)).where(
            BulkBatchItem.status.in_(waiting_statuses)
        )
    )
    oldest_wait_seconds = 0.0
    if oldest_waiting is not None:
        oldest_wait_seconds = max(
            0.0,
            (
                utc_now()
                - (
                    oldest_waiting
                    if oldest_waiting.tzinfo is not None
                    else oldest_waiting.replace(tzinfo=UTC)
                )
            ).total_seconds(),
        )
    snapshot["bulk_batches"] = {
        "waiting": waiting_count,
        "running": running_count,
        "oldest_wait_seconds": round(oldest_wait_seconds, 3),
    }
    try:
        from .bulk_upload_service import staging_usage_bytes

        snapshot["staging"] = {
            "bytes": staging_usage_bytes(),
        }
    except Exception:
        snapshot["staging"] = {"bytes": 0, "error": "unavailable"}
    disk = shutil.disk_usage(Path.cwd())
    memory = {}
    try:
        import psutil

        process = psutil.Process()
        vm = psutil.virtual_memory()
        memory = {
            "process_rss_bytes": int(process.memory_info().rss),
            "system_available_bytes": int(vm.available),
            "system_percent": float(vm.percent),
        }
    except Exception:
        try:
            status_values = {}
            with Path("/proc/self/status").open(
                "r",
                encoding="utf-8",
            ) as handle:
                for line in handle:
                    key, _, value = line.partition(":")
                    status_values[key] = value.strip()
            memory_values = {}
            with Path("/proc/meminfo").open(
                "r",
                encoding="utf-8",
            ) as handle:
                for line in handle:
                    key, _, value = line.partition(":")
                    memory_values[key] = value.strip()
            rss_kib = int(status_values.get("VmRSS", "0 kB").split()[0])
            total_kib = int(memory_values.get("MemTotal", "0 kB").split()[0])
            available_kib = int(
                memory_values.get("MemAvailable", "0 kB").split()[0]
            )
            memory = {
                "process_rss_bytes": rss_kib * 1024,
                "system_available_bytes": available_kib * 1024,
                "system_percent": (
                    round(
                        max(0, total_kib - available_kib)
                        / max(1, total_kib)
                        * 100,
                        2,
                    )
                ),
            }
        except Exception:
            memory = {}
    snapshot["system"] = {
        "cpu_count": os.cpu_count() or 1,
        "load_average": list(os.getloadavg()) if hasattr(os, "getloadavg") else [],
        "disk_total_bytes": int(disk.total),
        "disk_used_bytes": int(disk.used),
        "disk_free_bytes": int(disk.free),
        "memory": memory,
    }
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
    hidden_ids = hidden_catalog_dataset_ids(db)
    visible_records = [
        int(record_count or 0)
        for dataset_id, _metadata, record_count in dataset_rows
        if str(dataset_id) not in hidden_ids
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
    recent = ordered_models(
        db,
        select(IngestionRun),
        model=IngestionRun,
        order_by=(IngestionRun.created_at.desc(),),
        limit=6,
    )
    recent_current_flags = resolve_version_group_current_flags(db, recent)
    return {
        "datasets": dataset_count,
        "records": record_count,
        "runs": run_count,
        "success_runs": success_count,
        "active_runs": active_count,
        "success_rate": round((success_count / run_count) * 100, 1) if run_count else 0,
        "recent_runs": [
            serialize_run_list_item(
                item,
                is_current=recent_current_flags.get(
                    item.id,
                    bool(item.is_current),
                ),
            )
            for item in recent
        ],
    }


@app.get("/api/datasets", response_model=list[DatasetOut])
def datasets(
    q: Annotated[str | None, Query()] = None,
    targetable: Annotated[bool, Query()] = False,
    db: Session = Depends(get_db),
) -> list[Dataset]:
    statement = select(Dataset).options(
        selectinload(Dataset.publication),
        selectinload(Dataset.tables),
    )
    if q:
        like = f"%{q}%"
        statement = statement.where(
            or_(Dataset.name.like(like), Dataset.description.like(like))
        )
    rows = ordered_models(
        db,
        statement,
        model=Dataset,
        order_by=(Dataset.created_at.asc(),),
    )
    hidden_ids = hidden_catalog_dataset_ids(db)
    visible = [
        dataset for dataset in rows if str(dataset.id) not in hidden_ids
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
    )
    if q:
        like = f"%{q}%"
        statement = statement.where(
            or_(Dataset.name.like(like), Dataset.description.like(like))
        )
    ordered_ids = list(
        db.scalars(
            statement.with_only_columns(Dataset.id).order_by(
                Dataset.created_at.asc(),
                Dataset.id.asc(),
            )
        ).all()
    )
    rows_by_id = {
        row.id: row
        for row in db.execute(
            statement.where(Dataset.id.in_(ordered_ids))
        ).all()
    } if ordered_ids else {}
    rows = [
        rows_by_id[item_id]
        for item_id in ordered_ids
        if item_id in rows_by_id
    ]
    hidden_ids = hidden_catalog_dataset_ids(db)
    visible_ids = [
        str(dataset_id)
        for dataset_id, _metadata in rows
        if str(dataset_id) not in hidden_ids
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
                .options(
                    selectinload(Dataset.publication),
                    selectinload(Dataset.tables),
                )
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
    include_deleted: Annotated[bool, Query()] = False,
    db: Session = Depends(get_db),
) -> Dataset:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None or (
        not include_deleted
        and str(dataset.lifecycle_status or "active") == "deleted"
    ):
        raise HTTPException(status_code=404, detail="数据集不存在")
    return dataset


@app.delete("/api/datasets/{dataset_id}", status_code=204)
def delete_dataset(
    dataset_id: str,
    request: Request,
    permanent: Annotated[bool, Query()] = False,
    reason: Annotated[str, Query(min_length=1, max_length=1000)] = "删除数据集",
    confirm: Annotated[bool, Query()] = True,
    db: Session = Depends(get_db),
) -> Response:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    if not confirm:
        raise HTTPException(status_code=400, detail="删除数据集需要明确确认")
    if not permanent:
        active = db.scalar(
            select(IngestionRun.id).where(
                IngestionRun.dataset_id == dataset_id,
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
                AgentBatchItem.target_dataset_id == dataset_id,
                AgentBatchItem.status.in_(["queued", "running"]),
                AgentBatchPlan.status.in_(["approved", "running"]),
            )
            .limit(1)
        )
        if active_batch:
            raise HTTPException(
                status_code=409,
                detail="数据集仍被待执行或运行中的入库批次引用",
            )
        db.query(DataSourceRoute).filter(
            DataSourceRoute.target_dataset_id == dataset_id
        ).update(
            {DataSourceRoute.enabled: False},
            synchronize_session=False,
        )
        db.query(AutoScanJob).filter(
            AutoScanJob.dataset_id == dataset_id
        ).update(
            {
                AutoScanJob.enabled: False,
                AutoScanJob.status: "disabled",
                AutoScanJob.last_error: "目标数据集已删除",
            },
            synchronize_session=False,
        )
        result = mark_dataset_deleted(
            db,
            dataset=dataset,
            reason=reason,
            actor=str(
                getattr(
                    getattr(request.state, "caller", None),
                    "subject",
                    "",
                )
                or "system:data-ingestion"
            ),
            deleted=True,
        )
        mount_db = SessionLocal()
        try:
            mark_dataset_mounts_stale(
                mount_db,
                source_space_id=current_space_id(request),
                dataset_id=dataset_id,
                actor=str(
                    getattr(
                        getattr(request.state, "caller", None),
                        "subject",
                        "",
                    )
                    or "system:data-ingestion"
                ),
            )
            mount_db.commit()
        except Exception:
            mount_db.rollback()
        finally:
            mount_db.close()
        del result
        return Response(status_code=204)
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
    dataset_table_rows = list(
        db.scalars(
            select(DatasetTable).where(
                or_(
                    DatasetTable.dataset_id.in_(dataset_ids),
                    DatasetTable.legacy_dataset_id.in_(dataset_ids),
                )
            )
        ).all()
    )
    dataset_table_ids = [table.id for table in dataset_table_rows]
    physical_tables = {
        item.physical_table for item in dataset_rows if item.physical_table
    } | {
        item.physical_table for item in dataset_table_rows if item.physical_table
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
        if dataset_table_ids:
            db.query(DatasetTablePublication).filter(
                DatasetTablePublication.table_id.in_(dataset_table_ids)
            ).delete(synchronize_session=False)
            db.query(DatasetRecordSnapshot).filter(
                DatasetRecordSnapshot.table_id.in_(dataset_table_ids)
            ).delete(synchronize_session=False)
            db.query(DatasetRecordRevision).filter(
                DatasetRecordRevision.table_id.in_(dataset_table_ids)
            ).delete(synchronize_session=False)
            db.query(DatasetRecordDedupe).filter(
                DatasetRecordDedupe.table_id.in_(dataset_table_ids)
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
        db.query(IngestionBatch).filter(
            IngestionBatch.dataset_id.in_(dataset_ids)
        ).delete(synchronize_session=False)
        db.query(DatasetTable).filter(
            DatasetTable.id.in_(dataset_table_ids)
        ).delete(synchronize_session=False)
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


@app.post("/api/datasets/{dataset_id}/restore", response_model=DatasetOut)
def restore_dataset(
    dataset_id: str,
    payload: DatasetRestoreRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> Dataset:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    if not payload.confirm or not payload.reason.strip():
        raise HTTPException(status_code=400, detail="恢复数据集需要确认并填写原因")
    mark_dataset_deleted(
        db,
        dataset=dataset,
        reason=payload.reason,
        actor=str(
            getattr(
                getattr(request.state, "caller", None),
                "subject",
                "",
            )
            or "system:data-ingestion"
        ),
        deleted=False,
    )
    db.refresh(dataset)
    return dataset


@app.get("/api/datasets/{dataset_id}/schema", response_model=DatasetSchemaOut)
def dataset_schema(
    dataset_id: str,
    sample_size: Annotated[int, Query(ge=1, le=500)] = 100,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = db.get(Dataset, dataset_id)
    table, tables, error = resolve_dataset_table(
        db,
        dataset_id=dataset_id,
        allow_default=False,
    )
    if dataset is None and not tables:
        raise HTTPException(status_code=404, detail="数据集不存在")
    if table is None:
        raise HTTPException(
            status_code=409,
            detail={
                "message": error,
                "tables": [
                    {
                        "id": item.id,
                        "display_name": item.display_name,
                        "table_type": item.table_type,
                    }
                    for item in tables
                ],
            },
        )
    total, records = table_sample_payloads(
        table,
        db,
        sample_size=sample_size,
    )
    return infer_dataset_schema(
        records,
        total_records=total,
        primary_key_fields=table.upsert_keys or [],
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
    latest_run_rows = ordered_models(
        db,
        select(IngestionRun).where(IngestionRun.dataset_id == dataset_id),
        model=IngestionRun,
        order_by=(IngestionRun.created_at.desc(),),
        limit=1,
    )
    latest_run = latest_run_rows[0] if latest_run_rows else None
    return build_quality_report(
        records,
        total_records=total,
        primary_key_fields=dataset.upsert_keys or [],
        duplicate_count=latest_run.duplicate_count if latest_run else 0,
        error_count=latest_run.error_count if latest_run else 0,
        pipeline_code=quality_pipeline_code(
            latest_run=latest_run,
            dataset=dataset,
        ),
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


@app.post(
    "/api/datasets/{dataset_id}/tables/{table_id}/quality-checks",
    status_code=202,
)
def create_table_quality_check(
    dataset_id: str,
    table_id: str,
    request: Request,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = db.get(Dataset, dataset_id)
    table, _tables, _error = resolve_dataset_table(
        db,
        dataset_id=dataset_id,
        table_id=table_id,
        create_default=False,
    )
    canonical_dataset = (
        db.get(Dataset, table.dataset_id)
        if table is not None
        else None
    )
    if table is None or (dataset is None and canonical_dataset is None):
        raise HTTPException(status_code=404, detail="目标表不存在或不属于当前数据集")
    if dataset is None:
        dataset = canonical_dataset
    check = DataQualityCheck(
        dataset_id=dataset_id,
        table_id=table_id,
        scope="full",
        status="queued",
    )
    db.add(check)
    db.flush()
    write_audit_log(
        db,
        dataset_id=dataset_id,
        table_id=table_id,
        action="table_quality_check",
        actor=(
            str(getattr(getattr(request.state, "caller", None), "subject", "") or "")
            or "system:data-ingestion"
        ),
        object_type="dataset_table",
        object_id=table_id,
        details={"check_id": check.id},
    )
    db.commit()
    db.refresh(check)
    background_tasks.add_task(
        submit_pipeline_task,
        run_full_quality_check,
        check.id,
        dataset_id,
        current_space_id(request),
        task_key=f"quality:{table_id}",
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
    check_rows = ordered_models(
        db,
        select(DataQualityCheck).where(
            DataQualityCheck.dataset_id == dataset_id,
            DataQualityCheck.scope == "full",
        ),
        model=DataQualityCheck,
        order_by=(DataQualityCheck.created_at.desc(),),
        limit=1,
    )
    check = check_rows[0] if check_rows else None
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
        records = ordered_models(
            db,
            select(DatasetRecord).where(
                DatasetRecord.dataset_id == dataset_id
            ),
            model=DatasetRecord,
            order_by=(
                DatasetRecord.created_at.asc(),
                DatasetRecord.id.asc(),
            ),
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
    publication = _ensure_dataset_publication(db, dataset_id)
    db.commit()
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
    except Exception as error:
        db.rollback()
        publication = _ensure_dataset_publication(db, dataset_id)
        auth_failure = _publication_auth_failure(error)
        publication.status = "pending" if auth_failure else "failed"
        publication.last_error = (
            "发布认证已失效，等待登录令牌刷新后重试"
            if auth_failure
            else f"{type(error).__name__}: {error}"
        )
        publication.last_published_at = utc_now()
        db.commit()
        message = (
            str(error)
            if isinstance(error, CatalogSyncError)
            else f"Vega 发布失败：{type(error).__name__}: {error}"
        )
        raise HTTPException(status_code=502, detail=message) from error

    # A dataset publication is an aggregate view in the multi-table model.
    # Publish every table independently so a failure on one table does not
    # prevent the remaining tables from becoming available.
    tables = tables_for_dataset(
        db,
        dataset_id,
        create_default=True,
    )
    table_failures: list[str] = []
    for table in tables:
        try:
            await publish_dataset_table(
                dataset_id,
                table.id,
                request,
                db,
            )
        except HTTPException as error:
            table_failures.append(
                f"{table.display_name}: {error.detail}"
            )

    async with _publication_lock(f"dataset-publication:{dataset_id}"):
        db.expire_all()
        dataset_publication = _ensure_dataset_publication(db, dataset_id)
        aggregate_status = _refresh_dataset_publication_aggregate(
            db,
            dataset_id,
        )
        db.commit()
        db.refresh(dataset_publication)

    table_publications = [
        db.get(DatasetTablePublication, table.id)
        for table in tables
    ]
    if (
        table_failures
        and table_publications
        and all(
            publication is not None and publication.status == "failed"
            for publication in table_publications
        )
    ):
        raise HTTPException(
            status_code=502,
            detail=(
                dataset_publication.last_error
                or "；".join(table_failures)
                or "数据集表发布失败"
            ),
        )
    if aggregate_status == "failed" and not dataset_publication.last_error:
        dataset_publication.last_error = "；".join(table_failures)
        db.commit()
        db.refresh(dataset_publication)
    return serialize_dataset_publication(dataset_id, dataset_publication)


@app.post("/api/datasets/{dataset_id}/tables/{table_id}/publish")
async def publish_dataset_table(
    dataset_id: str,
    table_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    async with _publication_lock(f"dataset-publication:{dataset_id}"):
        return await _publish_dataset_table_locked(
            dataset_id,
            table_id,
            request,
            db,
        )


async def _publish_dataset_table_locked(
    dataset_id: str,
    table_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = db.get(Dataset, dataset_id)
    table, _tables, _error = resolve_dataset_table(
        db,
        dataset_id=dataset_id,
        table_id=table_id,
        create_default=False,
    )
    canonical_dataset = (
        db.get(Dataset, table.dataset_id)
        if table is not None
        else None
    )
    if table is None or (dataset is None and canonical_dataset is None):
        raise HTTPException(status_code=404, detail="目标表不存在或不属于当前数据集")
    if dataset is None:
        dataset = canonical_dataset
    space = resolve_data_space(current_space_id(request))
    authorization = request.headers.get("authorization", "")
    access_token = (
        authorization[7:].strip() if authorization.startswith("Bearer ") else ""
    )
    resource_id = (
        f"data-ingestion:table:{space.id}:{dataset_id}:{table_id}"
    )
    actor = (
        str(getattr(getattr(request.state, "caller", None), "subject", "") or "")
        or "system:data-ingestion"
    )

    def target_removed() -> bool:
        db.expire_all()
        return (
            db.get(Dataset, dataset_id) is None
            or db.get(DatasetTable, table_id) is None
        )

    def record_publish_failure(error: Exception) -> None:
        db.rollback()
        if target_removed():
            raise HTTPException(
                status_code=404,
                detail="目标表不存在或不属于当前数据集",
            ) from error
        failed_publication = db.get(DatasetTablePublication, table_id)
        if failed_publication is None:
            failed_publication = DatasetTablePublication(
                table_id=table_id,
                dataset_id=dataset_id,
                resource_id=resource_id,
            )
            db.add(failed_publication)
        auth_failure = _publication_auth_failure(error)
        failed_publication.status = "pending" if auth_failure else "failed"
        failed_publication.last_error = (
            "发布认证已失效，等待登录令牌刷新后重试"
            if auth_failure
            else f"{type(error).__name__}: {error}"
        )
        failed_publication.last_published_at = utc_now()
        failed_table = db.get(DatasetTable, table_id)
        if failed_table is not None:
            failed_table.publication_status = failed_publication.status
        db.flush()
        write_audit_log(
            db,
            dataset_id=dataset_id,
            table_id=table_id,
            action="table_publish_failed",
            actor=actor,
            object_type="dataset_table",
            object_id=table_id,
            details={"error": failed_publication.last_error[:1000]},
        )
        db.commit()
        _refresh_dataset_publication_aggregate_safely(db, dataset_id)
        raise HTTPException(
            status_code=502,
            detail=failed_publication.last_error,
        ) from error

    try:
        result = await sync_catalog_serialized(
            space,
            access_token=access_token,
            resource_name=table.physical_table,
        )
    except Exception as error:
        record_publish_failure(error)

    # Catalog sync awaits an external service. A concurrent permanent delete
    # can remove the table during that await, so close the old read snapshot
    # and reload the target before persisting publication state.
    db.rollback()
    db.expire_all()
    table = db.get(DatasetTable, table_id)
    dataset = db.get(Dataset, dataset_id)
    if table is None or dataset is None:
        raise HTTPException(
            status_code=404,
            detail="目标表不存在或不属于当前数据集",
        )
    publication = db.get(DatasetTablePublication, table_id)
    if publication is None:
        publication = DatasetTablePublication(
            table_id=table_id,
            dataset_id=dataset_id,
        )
        db.add(publication)
    publication.resource_id = resource_id
    try:
        publication.catalog_id = str(result.get("catalog_id") or "")
        publication.discovery_started = bool(result.get("discovery_started"))
        publication.status = (
            "ready"
            if result.get("resource_id")
            else "discovering"
            if publication.discovery_started
            else "catalog_ready"
        )
        publication.last_error = ""
        publication.last_published_at = utc_now()
        table.publication_status = publication.status
        db.flush()
        write_audit_log(
            db,
            dataset_id=dataset_id,
            table_id=table_id,
            action="table_publish",
            actor=actor,
            object_type="dataset_table",
            object_id=table_id,
            details={
                "status": publication.status,
                "catalog_id": publication.catalog_id,
                "resource_id": publication.resource_id,
            },
        )
        db.commit()
        db.refresh(publication)
        _refresh_dataset_publication_aggregate_safely(db, dataset_id)
        return serialize_table_publication(publication, table)
    except Exception as error:
        record_publish_failure(error)


@app.get("/api/datasets/{dataset_id}/contract")
async def dataset_contract(
    dataset_id: str,
    request: Request,
    sample_size: Annotated[int, Query(ge=1, le=500)] = 200,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = db.get(Dataset, dataset_id)
    table, tables, error = resolve_dataset_table(
        db,
        dataset_id=dataset_id,
        allow_default=False,
    )
    if dataset is None and not tables:
        raise HTTPException(status_code=404, detail="数据集不存在")
    if table is None:
        raise HTTPException(
            status_code=409,
            detail={
                "message": error,
                "tables": [
                    {
                        "id": item.id,
                        "display_name": item.display_name,
                        "table_type": item.table_type,
                    }
                    for item in tables
                ],
            },
        )
    if dataset is None and table is not None:
        dataset = db.get(Dataset, table.dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")

    def build_contract():
        total, records = table_sample_payloads(
            table,
            db,
            sample_size=sample_size,
        )
        contract_schema = infer_dataset_schema(
            records,
            total_records=total,
            primary_key_fields=table.upsert_keys or [],
        )
        latest_run_rows = ordered_models(
            db,
            select(IngestionRun).where(IngestionRun.table_id == table.id),
            model=IngestionRun,
            order_by=(IngestionRun.created_at.desc(),),
            limit=1,
        )
        latest_run = latest_run_rows[0] if latest_run_rows else None
        contract_quality = build_quality_report(
            records,
            total_records=total,
            primary_key_fields=table.upsert_keys or [],
            duplicate_count=latest_run.duplicate_count if latest_run else 0,
            error_count=latest_run.error_count if latest_run else 0,
            pipeline_code=quality_pipeline_code(
                table=table,
                latest_run=latest_run,
            ),
        )
        return contract_schema, contract_quality

    schema, quality = await run_upload_parse(build_contract)
    publication = db.get(DatasetTablePublication, table.id)
    table_publication = {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "catalog_id": publication.catalog_id if publication else "",
        "resource_id": (
            publication.resource_id
            if publication
            else (
                "data-ingestion:table:"
                f"{str(getattr(request.state, 'data_space_id', '') or 'default')}:"
                f"{dataset_id}:{table.id}"
            )
        ),
        "status": publication.status if publication else "not_published",
        "last_error": publication.last_error if publication else "",
        "last_published_at": (
            publication.last_published_at
            if publication
            else None
        ),
    }
    return {
        "dataset": DatasetOut.model_validate(dataset).model_dump(mode="json"),
        "table": table_serializable(table),
        "schema": schema,
        "quality": quality,
        "publication": table_publication,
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
    records = ordered_models(
        db,
        statement,
        model=DatasetRecord,
        order_by=(
            DatasetRecord.created_at.asc(),
            DatasetRecord.id.asc(),
        ),
        limit=limit + 1,
    )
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
    builtin_codes = {item["code"] for item in TEMPLATES}
    return ordered_models(
        db,
        select(PipelineTemplate).where(
                PipelineTemplate.enabled.is_(True),
                PipelineTemplate.code.in_(builtin_codes),
        ),
        model=PipelineTemplate,
        order_by=(PipelineTemplate.created_at.asc(),),
    )


@app.get("/api/templates/{template_code}", response_model=TemplateOut)
def template_detail(
    template_code: str,
    db: Session = Depends(get_control_db),
) -> PipelineTemplate:
    if template_code not in {item["code"] for item in TEMPLATES}:
        raise HTTPException(status_code=404, detail="入库管线不存在")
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
    items = ordered_models(
        db,
        select(DataSource),
        model=DataSource,
        order_by=(DataSource.created_at.asc(),),
        limit=limit,
    )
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
) -> list[dict[str, Any]]:
    statement = select(IngestionRun)
    if status:
        statement = statement.where(IngestionRun.status == status)
    if dataset_id:
        statement = statement.where(IngestionRun.dataset_id == dataset_id)
    items = ordered_models(
        db,
        statement,
        model=IngestionRun,
        order_by=(IngestionRun.created_at.desc(),),
        limit=limit,
    )
    current_flags = resolve_version_group_current_flags(db, items)
    return [
        serialize_run_list_item(
            item,
            is_current=current_flags.get(item.id, bool(item.is_current)),
        )
        for item in items
    ]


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
    items = ordered_models(
        db,
        select(IngestionRun).where(*filters),
        model=IngestionRun,
        order_by=(
            IngestionRun.created_at.desc(),
            IngestionRun.id.desc(),
        ),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    current_flags = resolve_version_group_current_flags(db, list(items))
    return {
        "items": [
            serialize_run_list_item(
                item,
                is_current=current_flags.get(
                    item.id,
                    bool(item.is_current),
                ),
            )
            for item in items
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
    current_flags = resolve_version_group_current_flags(db, [run])
    return serialize_run(
        run,
        is_current=current_flags.get(run.id, bool(run.is_current)),
    )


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
    table = db.get(DatasetTable, run.table_id) if run.table_id else None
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
        db.query(DatasetRecordSnapshot).filter(
            DatasetRecordSnapshot.run_id == run_id
        ).delete(synchronize_session=False)
        db.query(DatasetRecordRevision).filter(
            DatasetRecordRevision.run_id == run_id
        ).delete(synchronize_session=False)
        db.query(DatasetRecordDedupe).filter(
            DatasetRecordDedupe.run_id == run_id
        ).delete(synchronize_session=False)
        physical_table = ""
        if table is not None and table_uses_physical_storage(db, table):
            physical_table = table.physical_table
        elif (
            dataset is not None
            and dataset.physical_table
            and dataset.storage_mode == "dedicated"
        ):
            physical_table = dataset.physical_table
        if physical_table:
            delete_dedicated_run(
                db.get_bind(),
                physical_table,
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
        if table is not None:
            table.record_count = (
                count_dedicated_records(
                    db.get_bind(),
                    table.physical_table,
                    table_id=(
                        ""
                        if table.is_default or table.legacy_dataset_id
                        else table.id
                    ),
                )
                if table_uses_physical_storage(db, table)
                else (
                    db.scalar(
                        select(func.count(DatasetRecord.id)).where(
                            *shared_record_conditions(
                                dataset_id=dataset_id,
                                table=table,
                            ),
                            DatasetRecord.is_deleted.is_(False),
                        )
                    )
                    or 0
                )
            )
            if table.current_run_id == run_id:
                latest_rows = ordered_models(
                    db,
                    select(IngestionRun).where(
                        IngestionRun.table_id == table.id,
                        IngestionRun.status == "success",
                    ),
                    model=IngestionRun,
                    order_by=(IngestionRun.created_at.desc(),),
                    limit=1,
                )
                latest = latest_rows[0] if latest_rows else None
                table.current_run_id = latest.id if latest else ""
                table.current_version_number = (
                    latest.version_number if latest else 0
                )
        if dataset is not None:
            recalculate_dataset_record_count(
                db,
                dataset,
                create_default=False,
            )
        db.commit()
        mount_db = SessionLocal()
        try:
            mark_run_mounts_stale(
                mount_db,
                source_space_id=current_space_id(request),
                run_id=run_id,
                table_id=table.id if table is not None else "",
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
    structured_profile: Annotated[str, Form()] = "",
    structured_profile_id: Annotated[str, Form()] = "",
    structured_profile_version: Annotated[int, Form()] = 0,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    filename = safe_upload_filename(file.filename or "", "unnamed")
    content = await read_upload_bytes(file)
    try:
        parsed_plans = json.loads(sheet_plans) if sheet_plans.strip() else None
        if parsed_plans is not None and not isinstance(parsed_plans, (dict, list)):
            raise ValueError("sheet_plans 必须是对象或数组")
        parsed_structured_profile = (
            json.loads(structured_profile)
            if structured_profile.strip()
            else None
        )
        if parsed_structured_profile is not None and not isinstance(
            parsed_structured_profile,
            dict,
        ):
            raise ValueError("structured_profile 必须是 JSON 对象")
        effective_profile: dict[str, Any] | None = None
        if structured_format(filename):
            _profile_id, _version, _checksum, spec = resolve_structured_profile(
                db,
                profile_id=structured_profile_id,
                version=structured_profile_version,
                inline_profile=parsed_structured_profile,
            )
            effective_profile = spec.for_format(
                structured_format(filename)
            ).to_dict()
        return await run_upload_parse(
            inspect_file,
            filename,
            content,
            sheet_plans=parsed_plans,
            structured_profile=effective_profile,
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
    table_id: Annotated[str | None, Form()] = None,
    batch_id: Annotated[str, Form()] = "",
    bulk_batch_id: Annotated[str, Form()] = "",
    structured_profile: Annotated[str, Form()] = "",
    structured_profile_id: Annotated[str, Form()] = "",
    structured_profile_version: Annotated[int, Form()] = 0,
) -> dict[str, Any]:
    viewer = viewer_from_request(request)
    filename = safe_upload_filename(file.filename or "", "unnamed")
    content = await read_upload_bytes(file)
    try:
        parsed_plan = json.loads(parse_plan) if parse_plan.strip() else None
        if parsed_plan is not None and not isinstance(parsed_plan, dict):
            raise ValueError("parse_plan 必须是 JSON 对象")
        resolved_plan = SheetParsePlan.from_value(
            parsed_plan,
            sheet_name=str((parsed_plan or {}).get("sheet_name") or ""),
        )
        parsed_structured_profile = (
            json.loads(structured_profile)
            if structured_profile.strip()
            else None
        )
        if parsed_structured_profile is not None and not isinstance(
            parsed_structured_profile,
            dict,
        ):
            raise ValueError("structured_profile 必须是 JSON 对象")
    except (TypeError, ValueError) as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    target_dataset = db.get(Dataset, dataset_id)
    if target_dataset is None:
        raise HTTPException(status_code=404, detail="目标数据集不存在")
    template = load_pipeline_template(template_code, enabled_only=True)
    if template is None:
        raise HTTPException(status_code=404, detail="入库管线不存在或已停用")
    try:
        validate_pipeline_dataset_type(
            target_dataset,
            template_code,
            template.name,
        )
    except IngestionValidationError as error:
        raise HTTPException(
            status_code=error.status_code,
            detail=str(error),
        ) from error
    try:
        structured_snapshot: dict[str, Any] | None = None
        effective_structured_profile: dict[str, Any] | None = None
        if structured_format(filename):
            (
                resolved_profile_id,
                resolved_profile_version,
                profile_checksum,
                profile_spec,
            ) = resolve_structured_profile(
                db,
                profile_id=structured_profile_id,
                version=structured_profile_version,
                inline_profile=parsed_structured_profile,
            )
            profile_spec = profile_spec.for_format(structured_format(filename))
            effective_structured_profile = profile_spec.to_dict()
            structured_snapshot = profile_snapshot_payload(
                profile_id=resolved_profile_id,
                profile_version=resolved_profile_version,
                checksum=profile_checksum,
                spec=profile_spec,
            )
        inspection = await run_upload_parse(
            inspect_file,
            filename,
            content,
            sheet_plans=(
                {resolved_plan.sheet_name or filename: resolved_plan.as_dict()}
                if parsed_plan is not None
                else None
            ),
            structured_profile=effective_structured_profile,
        )
    except Exception as error:
        raise HTTPException(
            status_code=422,
            detail=f"文件无法识别：{type(error).__name__}: {error}",
        ) from error
    target_dataset = lock_dataset_for_write(db, dataset_id)
    if target_dataset is None:
        raise HTTPException(status_code=404, detail="目标数据集不存在")
    try:
        validate_dataset_file_type(
            target_dataset,
            str(inspection["file_type"]),
        )
    except IngestionValidationError as error:
        raise HTTPException(
            status_code=error.status_code,
            detail=str(error),
        ) from error
    sheet_name = str(resolved_plan.sheet_name or "").strip()
    effective_inspection = inspection
    if inspection.get("file_type") == "excel":
        sheets = [
            item
            for item in (inspection.get("sheets") or [])
            if isinstance(item, dict)
        ]
        visible_sheets = [
            item
            for item in sheets
            if str(item.get("state") or "visible") == "visible"
        ]
        if not sheet_name and len(visible_sheets) == 1:
            sheet_name = str(visible_sheets[0].get("name") or "")
        elif not sheet_name and len(visible_sheets) > 1:
            raise HTTPException(
                status_code=409,
                detail={
                    "message": "工作簿包含多个工作表，请按 Sheet 分别写入数据集下的表",
                    "sheets": [item.get("name") for item in visible_sheets],
                    "endpoint": "/api/runs/excel-sheets",
                },
            )
        selected_sheet = next(
            (
                item
                for item in sheets
                if str(item.get("name") or "") == sheet_name
            ),
            None,
        )
        if selected_sheet is None:
            raise HTTPException(status_code=400, detail="指定的工作表不存在")
        effective_inspection = {
            **inspection,
            "columns": list(selected_sheet.get("columns") or []),
            "rows": list(selected_sheet.get("rows") or []),
            "metadata": (
                selected_sheet.get("metadata")
                if isinstance(selected_sheet.get("metadata"), dict)
                else {}
            ),
            "sheet_name": sheet_name,
        }
    if inspection.get("file_type") == "excel":
        dedupe_fingerprint = excel_sheet_dedupe_fingerprint(
            content,
            sheet_name=sheet_name,
            columns=list(effective_inspection.get("columns") or []),
            metadata=(
                effective_inspection.get("metadata")
                if isinstance(effective_inspection.get("metadata"), dict)
                else {}
            ),
        )
    else:
        dedupe_fingerprint = ingestion_dedupe_fingerprint(
            content,
            parse_plans=(
                resolved_plan.as_dict()
                if parsed_plan is not None
                else None
            ),
        )
    source = db.get(DataSource, source_id) if source_id else None
    source_object = (
        filename
        if source is None
        or str(source.source_type or "").strip().lower() in {"upload", "local_dir", "local"}
        else source.name
    )
    if structured_snapshot is not None:
        structured_snapshot = {
            **structured_snapshot,
            "schema_snapshot": {
                "field_schema": list(
                    (effective_inspection.get("metadata") or {}).get(
                        "field_schema"
                    )
                    or []
                ),
                "schema_version": str(
                    (effective_inspection.get("metadata") or {}).get(
                        "schema_version"
                    )
                    or ""
                ),
                "source": "full_scan",
            },
        }
    duplicate = find_duplicate_ingestion_run(
        db,
        dataset_id=dataset_id,
        fingerprint=content_fingerprint(content),
        template_code=template_code,
        dedupe_fingerprint=dedupe_fingerprint,
        source_id=source_id,
        source_object=source_object,
    )
    if duplicate is not None:
        duplicate_table = (
            db.get(DatasetTable, duplicate.table_id)
            if duplicate.table_id
            else None
        )
        if duplicate_table is None and template_code != "report_graph_standard":
            duplicate_table, _, _ = match_or_create_dataset_table(
                db,
                dataset=target_dataset,
                inspection=effective_inspection,
                filename=filename,
                template_code=template_code,
                source_object=source_object,
                source_id=source_id,
                sheet_name=sheet_name,
                explicit_table_id=table_id or None,
                ambiguous_policy="error",
                reuse_existing_source=False,
            )
        duplicate_current_flags = resolve_version_group_current_flags(
            db,
            [duplicate],
        )
        return {
            **serialize_run(
                duplicate,
                is_current=duplicate_current_flags.get(
                    duplicate.id,
                    bool(duplicate.is_current),
                ),
            ),
            "duplicate": True,
            "table": (
                table_serializable(duplicate_table)
                if duplicate_table is not None
                else None
            ),
            "table_action": "skip",
            "table_match_reason": "同一数据集、管线和内容完全重复",
        }
    if template_code == "report_graph_standard":
        target_table = None
        table_action = "specialized"
        table_match_reason = "报文图谱使用独立专用存储"
    else:
        try:
            target_table, table_action, table_match_reason = (
                match_or_create_dataset_table(
                    db,
                    dataset=target_dataset,
                    inspection=effective_inspection,
                    filename=filename,
                    template_code=template_code,
                    source_object=source_object,
                    source_id=source_id,
                    sheet_name=sheet_name,
                    explicit_table_id=table_id or None,
                    ambiguous_policy="error",
                )
            )
        except AmbiguousDatasetTableError as error:
            raise HTTPException(
                status_code=409,
                detail={
                    "message": str(error),
                    "tables": [
                        {
                            "id": item.id,
                            "display_name": item.display_name,
                            "table_type": item.table_type,
                        }
                        for item in error.candidates
                    ],
                },
            ) from error
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error

    try:
        run = create_ingestion_run(
            db,
            filename=filename,
            content=content,
            dataset_id=dataset_id,
            table_id=target_table.id if target_table is not None else "",
            batch_id=batch_id,
            template_code=template_code,
            source_id=source_id,
            space_id=current_space_id(request),
            source_object=source_object,
            resource_key=resource_key,
            member_key=member_key,
            source_context={
                "kind": "file",
                "filename": filename,
                "table_id": target_table.id if target_table is not None else "",
                "table_name": target_table.display_name if target_table is not None else "",
                "table_action": table_action,
                "table_match_reason": table_match_reason,
                "resource_key": resource_key,
                "member_key": member_key,
                "owner_subject": viewer.subject,
                "owner_is_admin": viewer.is_admin,
                **resolved_plan.as_dict(),
                "parse_plan": (
                    effective_inspection.get("parse_plan")
                    if effective_inspection.get("parse_plan")
                    else resolved_plan.as_dict()
                ),
                "sheet_name": sheet_name or resolved_plan.sheet_name or "",
                "sheet_title": effective_inspection.get("sheet_title", ""),
                "preamble_text": effective_inspection.get("preamble_text", []),
                **(
                    {"structured_profile": structured_snapshot}
                    if structured_snapshot is not None
                    else {}
                ),
            },
            inspection_override=effective_inspection,
            dedupe_fingerprint=dedupe_fingerprint,
            structured_profile_id=(
                str(structured_snapshot.get("profile_id") or "")
                if structured_snapshot
                else ""
            ),
            structured_profile_version=(
                int(structured_snapshot.get("profile_version") or 0)
                if structured_snapshot
                else 0
            ),
            schema_snapshot=(
                dict(structured_snapshot.get("schema_snapshot") or {})
                if structured_snapshot
                else {}
            ),
        )
    except IngestionValidationError as error:
        raise HTTPException(
            status_code=error.status_code,
            detail=str(error),
        ) from error
    batch, _bulk_item = enqueue_existing_ingestion_run(
        db,
        run,
        space_id=current_space_id(request),
        created_by=viewer.subject,
        operation_batch_id=batch_id,
        bulk_batch_id=bulk_batch_id,
        owner_metadata={
            "owner_subject": viewer.subject,
            "owner_is_admin": viewer.is_admin,
        },
    )
    db.commit()
    if APP_ENV == "test":
        publication_context = publication_context_from_request(request)
        publication_kwargs = (
            {"publish_context": publication_context}
            if publication_context is not None
            else {}
        )
        submit_pipeline_task(
            run_pipeline,
            run.id,
            current_space_id(request),
            task_key=f"dataset:{dataset_id}",
            priority=0,
            **publication_kwargs,
        )
    return {
        **serialize_run(run),
        "bulk_batch_id": batch.id,
        "table": (
            table_serializable(target_table)
            if target_table is not None
            else None
        ),
        "table_action": table_action,
        "table_match_reason": table_match_reason,
    }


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
    batch_id: Annotated[str, Form()] = "",
    bulk_batch_id: Annotated[str, Form()] = "",
) -> dict[str, Any]:
    filename = safe_upload_filename(file.filename or "", "unnamed")
    content = await read_upload_bytes(file)
    base_dataset = db.get(Dataset, dataset_id)
    if base_dataset is None:
        raise HTTPException(status_code=404, detail="命名基准数据集不存在")
    template = load_pipeline_template(template_code, enabled_only=True)
    if template is None:
        raise HTTPException(status_code=404, detail="入库管线不存在或已停用")
    try:
        validate_pipeline_dataset_type(
            base_dataset,
            template_code,
            template.name,
        )
    except IngestionValidationError as error:
        raise HTTPException(
            status_code=error.status_code,
            detail=str(error),
        ) from error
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
                batch_id=batch_id,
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

    requested_bulk_batch_id = bulk_batch_id.strip()
    resolved_bulk_batch_id = requested_bulk_batch_id
    test_submission_run_ids: list[str] = []
    operation_batch_id = (
        requested_bulk_batch_id
        or batch_id
        or (
            plans[0].run.batch_id
            if plans and plans[0].run.batch_id
            else ""
        )
    )
    for plan in plans:
        if not plan.duplicate:
            bulk_batch, _item = enqueue_existing_ingestion_run(
                db,
                plan.run,
                space_id=current_space_id(request),
                created_by=viewer_from_request(request).subject,
                operation_batch_id=operation_batch_id,
                bulk_batch_id=requested_bulk_batch_id,
                owner_metadata={
                    "owner_subject": viewer_from_request(request).subject,
                    "owner_is_admin": viewer_from_request(request).is_admin,
                },
            )
            resolved_bulk_batch_id = bulk_batch.id
            test_submission_run_ids.append(plan.run.id)
    db.commit()
    if APP_ENV == "test":
        publication_context = publication_context_from_request(request)
        publication_kwargs = (
            {"publish_context": publication_context}
            if publication_context is not None
            else {}
        )
        for run_id in test_submission_run_ids:
            submit_pipeline_task(
                run_pipeline,
                run_id,
                current_space_id(request),
                task_key=f"dataset:{dataset_id}",
                priority=0,
                **publication_kwargs,
            )
    plan_current_flags = resolve_version_group_current_flags(
        db,
        [plan.run for plan in plans],
    )
    return {
        "bulk_batch_id": resolved_bulk_batch_id or operation_batch_id,
        "items": [
            {
                "dataset": DatasetOut.model_validate(plan.dataset),
                "table": (
                    table_serializable(plan.table)
                    if plan.table is not None
                    else None
                ),
                "table_action": plan.table_action,
                "table_match_reason": plan.table_match_reason,
                "run": {
                    **serialize_run(
                        plan.run,
                        is_current=plan_current_flags.get(
                            plan.run.id,
                            bool(plan.run.is_current),
                        ),
                    ),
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
    if previous.template_code not in {item["code"] for item in TEMPLATES}:
        raise HTTPException(status_code=409, detail="原任务使用的管线已移除或停用")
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
        table_id=previous.table_id,
        batch_id=previous.batch_id,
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
        pipeline_signature=previous.pipeline_signature or previous.template_code,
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
    viewer = viewer_from_request(request)
    batch, _item = enqueue_existing_ingestion_run(
        db,
        new_run,
        space_id=current_space_id(request),
        created_by=viewer.subject,
        operation_batch_id="",
        owner_metadata={
            "owner_subject": viewer.subject,
            "owner_is_admin": viewer.is_admin,
        },
    )
    db.commit()
    if APP_ENV == "test":
        publication_context = publication_context_from_request(request)
        publication_kwargs = (
            {"publish_context": publication_context}
            if publication_context is not None
            else {}
        )
        submit_pipeline_task(
            run_pipeline,
            new_run.id,
            current_space_id(request),
            task_key=f"dataset:{previous.dataset_id}",
            priority=20,
            **publication_kwargs,
        )
    db.refresh(new_run)
    return {**serialize_run(new_run), "bulk_batch_id": batch.id}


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
    bulk_item = None
    bulk_batch = None
    if run.bulk_item_id:
        from .models import BulkBatchItem
        from .bulk_batch_service import refresh_batch_state

        bulk_item = db.get(BulkBatchItem, run.bulk_item_id)
        bulk_batch = db.get(BulkBatch, run.bulk_batch_id) if run.bulk_batch_id else None
    if run.status == "queued":
        run.status = "cancelled"
        run.finished_at = utc_now()
        run.error_message = "入库任务已取消"
        for stage in run.stages:
            if stage.status in {"pending", "running"}:
                stage.status = "cancelled"
                stage.finished_at = utc_now()
                stage.summary = {"error": "入库任务在开始执行前已取消"}
        if bulk_item is not None and bulk_item.status in {
            "queued",
            "waiting_capacity",
        }:
            bulk_item.status = "cancelled"
            bulk_item.error_type = "cancelled"
            bulk_item.error = "入库任务已取消"
            bulk_item.finished_at = utc_now()
    elif bulk_item is not None:
        bulk_item.checkpoint = {
            **(bulk_item.checkpoint or {}),
            "cancel_requested": True,
        }
    if bulk_batch is not None:
        refresh_batch_state(db, bulk_batch, status_reason="用户取消单个入库任务")
    refresh_ingestion_batch_status(db, run.batch_id)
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
    table, tables, error = resolve_dataset_table(
        db,
        dataset_id=dataset_id,
        allow_default=False,
    )
    if dataset is None and not tables:
        raise HTTPException(status_code=404, detail="数据集不存在")
    if table is None:
        raise HTTPException(
            status_code=409,
            detail={
                "message": error,
                "tables": [
                    {
                        "id": item.id,
                        "display_name": item.display_name,
                        "table_type": item.table_type,
                    }
                    for item in tables
                ],
            },
        )
    table_filter = (
        ""
        if table.is_default or table.legacy_dataset_id
        else table.id
    )
    effective_dataset_id = (
        dataset.id if dataset is not None else table.dataset_id
    )
    if table_uses_physical_storage(db, table):
        total, items = page_dedicated_records(
            db.get_bind(),
            table.physical_table,
            page=page,
            page_size=page_size,
            query=q or "",
            run_id=run_id or "",
            table_id=table_filter,
        )
        return {
            "total": total,
            "page": page,
            "page_size": page_size,
            "dataset_id": dataset_id,
            "table_id": table.id,
            "table_name": table.display_name,
            "items": [
                {
                    **item,
                    "payload": display_record_payload(item.get("payload")),
                    "dataset_id": effective_dataset_id,
                    "table_id": table.id,
                    "table_name": table.display_name,
                    "stable_record_id": stable_record_id_for_table(
                        dataset_id=effective_dataset_id,
                        table=table,
                        fingerprint=str(item["fingerprint"]),
                        record_key=str(item.get("record_key") or ""),
                    ),
                }
                for item in items
            ],
        }
    shared_conditions = shared_record_conditions(
        dataset_id=effective_dataset_id,
        table=table,
    )
    statement = select(DatasetRecord).where(
        *shared_conditions,
        DatasetRecord.is_deleted.is_(False),
    )
    count_statement = select(func.count(DatasetRecord.id)).where(
        *shared_conditions,
        DatasetRecord.is_deleted.is_(False),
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
    records = ordered_models(
        db,
        statement,
        model=DatasetRecord,
        order_by=(DatasetRecord.created_at.desc(),),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    return {
        "total": total,
        "page": page,
        "page_size": page_size,
        "dataset_id": dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        "items": [
            {
                **DatasetRecordOut.model_validate(item).model_dump(mode="json"),
                "payload": display_record_payload(item.payload or {}),
            }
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
        chunks = storage.iter_chunks(run.source_path)
        first_chunk = next(chunks, b"")
    except Exception as error:
        raise HTTPException(status_code=404, detail="原始文件已丢失") from error
    if not first_chunk:
        raise HTTPException(status_code=404, detail="原始文件已丢失")

    def stream_asset():
        yield first_chunk
        yield from chunks

    encoded = quote(run.original_name)
    return StreamingResponse(
        stream_asset(),
        media_type=run.media_type or "application/octet-stream",
        headers={
            "Content-Disposition": f"attachment; filename*=UTF-8''{encoded}",
        },
    )


@app.get("/api/runs/{run_id}/cleaning/rejected")
def download_cleaning_rejected(
    run_id: str,
    db: Session = Depends(get_db),
) -> StreamingResponse:
    run = db.get(IngestionRun, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="入库任务不存在")
    artifact = ""
    for stage in run.stages:
        summary = stage.summary if isinstance(stage.summary, dict) else {}
        value = str(summary.get("rejected_artifact_path") or "").strip()
        if value:
            artifact = value
            break
    if not artifact:
        cleaning = (
            (run.quality_metadata or {}).get("cleaning")
            if isinstance(run.quality_metadata, dict)
            else None
        )
        if isinstance(cleaning, dict):
            artifact = str(cleaning.get("rejected_artifact_path") or "").strip()
    if not artifact or not storage.exists(artifact):
        raise HTTPException(status_code=404, detail="拒绝行明细不存在")
    try:
        chunks = storage.iter_chunks(artifact)
        first_chunk = next(chunks, b"")
    except Exception as error:
        raise HTTPException(status_code=404, detail="拒绝行明细已丢失") from error
    if not first_chunk:
        raise HTTPException(status_code=404, detail="拒绝行明细为空")

    def stream_rejected():
        yield first_chunk
        yield from chunks

    original = Path(run.original_name or f"{run.id}.csv").stem or run.id
    filename = f"{original}-cleaning-rejected.jsonl"
    return StreamingResponse(
        stream_rejected(),
        media_type="application/x-ndjson",
        headers={
            "Content-Disposition": (
                f"attachment; filename*=UTF-8''{quote(filename)}"
            ),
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
            asset_rows = ordered_models(
                db,
                select(DataAsset).where(DataAsset.run_id == run.id),
                model=DataAsset,
                order_by=(DataAsset.created_at.desc(),),
                limit=1,
            )
            asset = asset_rows[0] if asset_rows else None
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
    asset_rows = ordered_models(
        db,
        select(DataAsset).where(DataAsset.run_id == run.id),
        model=DataAsset,
        order_by=(DataAsset.created_at.desc(),),
        limit=1,
    )
    asset = asset_rows[0] if asset_rows else None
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
