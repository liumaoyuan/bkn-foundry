# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Annotated, Any

from fastapi import (
    APIRouter,
    Depends,
    File,
    Form,
    HTTPException,
    Query,
    Request,
    UploadFile,
)
from fastapi.responses import Response
from sqlalchemy import case, func, inspect, or_, select
from sqlalchemy.orm import Session
from starlette.concurrency import run_in_threadpool

from .database import SessionLocal, current_space_id, get_db
from .dataset_table_service import (
    create_dataset_table_record,
    delete_dataset_table,
    match_or_create_dataset_table,
    normalize_table_display_name,
    recalculate_dataset_record_count,
    resolve_dataset_table,
    shared_record_conditions,
    stable_record_id_for_table,
    table_schema_signature,
    table_serializable,
    table_uses_physical_storage,
    tables_for_dataset,
    table_type_for,
)
from .downstream_contract import build_quality_report, infer_dataset_schema
from .file_inspector import inspect_file
from .ingestion_service import (
    content_fingerprint,
    create_ingestion_run,
    resolve_version_group_current_flags,
    version_group_key,
)
from .instance_mount_service import mark_table_mounts_stale
from .models import (
    AutoScanJob,
    DataSourceRoute,
    Dataset,
    DatasetPublication,
    DatasetRecord,
    DatasetRecordRevision,
    DatasetRecordSnapshot,
    DatasetTable,
    DatasetTablePublication,
    IngestionBatch,
    IngestionRun,
    new_id,
)
from .pipeline import preview_replacement_pipeline, run_pipeline
from .query_safety import ordered_models
from .record_contract import RecordValidationError
from .record_storage import (
    count_dedicated_records,
    dedicated_record_by_id,
    display_record_payload,
    page_dedicated_records,
    sample_dedicated_records,
)
from .report_graph.models import (
    ReportGraphCollection,
    ReportGraphCollectionVersion,
)
from .schemas import (
    DatasetRecordBatchDeleteRequest,
    DatasetRecordBatchUpdateRequest,
    DatasetRestoreRequest,
    DatasetOut,
    DatasetSchemaOut,
    DatasetTableCreate,
    DatasetTableDeleteRequest,
    DatasetTableMatchPreviewRequest,
    DatasetTableOut,
    DatasetTableUpdate,
    VersionRestoreRequest,
)
from .storage import storage
from .upload_names import safe_upload_filename
from .table_record_service import (
    compare_record_sets,
    load_version_snapshot,
)
from .version_service import (
    VersionConflictError,
    delete_table_records,
    logical_delete_dataset_table,
    restore_deleted_dataset_table,
    restore_preview,
    restore_table_version,
    update_table_records,
    write_audit_log,
)


router = APIRouter(prefix="/api", tags=["dataset-tables"])


def _actor(request: Request) -> str:
    caller = getattr(request.state, "caller", None)
    subject = str(getattr(caller, "subject", "") or "").strip()
    return subject or "system:data-ingestion"


def _inspect_replacement_file(
    filename: str,
    content: bytes,
    sheet_name: str = "",
) -> tuple[dict[str, Any], str]:
    try:
        inspection = inspect_file(filename, content)
    except Exception as error:
        raise HTTPException(
            status_code=422,
            detail=f"替换文件无法识别：{type(error).__name__}: {error}",
        ) from error
    effective = inspection
    selected_sheet = sheet_name.strip()
    if inspection.get("file_type") == "excel":
        sheets = [
            item
            for item in (inspection.get("sheets") or [])
            if isinstance(item, dict)
        ]
        visible = [
            item
            for item in sheets
            if str(item.get("state") or "visible") == "visible"
        ]
        if not selected_sheet and len(visible) == 1:
            selected_sheet = str(visible[0].get("name") or "")
        if not selected_sheet and len(visible) > 1:
            raise HTTPException(
                status_code=409,
                detail="工作簿包含多个工作表，覆盖单张表时必须指定 sheet_name",
            )
        selected = next(
            (
                item
                for item in sheets
                if str(item.get("name") or "") == selected_sheet
            ),
            None,
        )
        if selected is None:
            raise HTTPException(status_code=400, detail="指定的工作表不存在")
        effective = {
            **inspection,
            "columns": list(selected.get("columns") or []),
            "rows": list(selected.get("rows") or []),
            "metadata": (
                selected.get("metadata")
                if isinstance(selected.get("metadata"), dict)
                else {}
            ),
            "sheet_name": selected_sheet,
        }
    return effective, selected_sheet


def _require_dataset(
    db: Session,
    dataset_id: str,
) -> Dataset:
    dataset = db.get(Dataset, dataset_id)
    alias = db.scalar(
        select(DatasetTable).where(
            DatasetTable.legacy_dataset_id == dataset_id
        )
    )
    if dataset is None and alias is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    if dataset is not None and str(dataset.lifecycle_status or "active") == "deleted":
        raise HTTPException(status_code=404, detail="数据集不存在")
    if dataset is not None:
        return dataset
    parent = db.get(Dataset, alias.dataset_id)
    if parent is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    return parent


def _require_table(
    db: Session,
    dataset_id: str,
    table_id: str,
) -> DatasetTable:
    _require_dataset(db, dataset_id)
    table, tables, error = resolve_dataset_table(
        db,
        dataset_id=dataset_id,
        table_id=table_id,
        create_default=False,
    )
    if table is None:
        if tables:
            raise HTTPException(
                status_code=404,
                detail="目标表不存在或不属于当前数据集",
            )
        raise HTTPException(status_code=404, detail=error or "目标表不存在")
    return table


def _require_table_history(
    db: Session,
    dataset_id: str,
    table_id: str,
) -> DatasetTable:
    dataset = _require_dataset(db, dataset_id)
    table = next(
        (
            item
            for item in tables_for_dataset(
                db,
                dataset.id,
                create_default=False,
                include_deleted=True,
            )
            if item.id == table_id
        ),
        None,
    )
    if table is None:
        raise HTTPException(status_code=404, detail="目标表不存在")
    return table


def _table_filter_id(table: DatasetTable) -> str:
    if table.is_default or table.legacy_dataset_id:
        return ""
    return table.id


def _table_pipeline_code(
    db: Session,
    table: DatasetTable,
) -> str:
    if table.current_run_id:
        run = db.get(IngestionRun, table.current_run_id)
        if run is not None and run.template_code:
            return str(run.template_code)
    metadata = dict(table.source_metadata or {})
    return str(metadata.get("pipeline_code") or "").strip() or {
        "tabular": "tabular_standard",
        "document": "document_standard",
        "ocr": "ocr_standard",
        "media": "media_standard",
    }.get(str(table.table_type or ""), "tabular_standard")


def _current_record_by_identifier(
    db: Session,
    *,
    dataset_id: str,
    table: DatasetTable,
    identifier: str,
) -> dict[str, Any]:
    page = 1
    while True:
        payload = _page_table_records(
            db,
            dataset_id=dataset_id,
            table=table,
            page=page,
            page_size=200,
            q="",
            run_id="",
        )
        for item in payload["items"]:
            if identifier in {
                str(item.get("id") or ""),
                str(item.get("stable_record_id") or ""),
            }:
                return item
        if page * 200 >= int(payload["total"]):
            break
        page += 1
    raise HTTPException(status_code=404, detail="记录不存在或不属于当前表")


def _sample_table_records(
    db: Session,
    table: DatasetTable,
    *,
    sample_size: int,
) -> tuple[int, list[Any]]:
    table_filter = _table_filter_id(table)
    if table_uses_physical_storage(db, table) and inspect(db.connection()).has_table(
        table.physical_table
    ):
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
    shared_conditions = shared_record_conditions(
        dataset_id=table.dataset_id,
        table=table,
    )
    query = select(DatasetRecord).where(
        *shared_conditions,
        DatasetRecord.is_deleted.is_(False),
    )
    total = int(db.scalar(select(func.count(DatasetRecord.id)).where(
        *shared_conditions,
        DatasetRecord.is_deleted.is_(False),
    )) or 0)
    records = ordered_models(
        db,
        query,
        model=DatasetRecord,
        order_by=(
            DatasetRecord.created_at.desc(),
            DatasetRecord.id.desc(),
        ),
        limit=sample_size,
    )
    return total, records


def _table_schema_payload(
    db: Session,
    table: DatasetTable,
    *,
    sample_size: int,
) -> dict[str, Any]:
    total, records = _sample_table_records(
        db,
        table,
        sample_size=sample_size,
    )
    schema = infer_dataset_schema(
        records,
        total_records=total,
        primary_key_fields=list(table.upsert_keys or []),
    )
    if schema["fields"] or not table.field_schema:
        return schema
    fields = [
        {
            "name": str(field.get("name") or ""),
            "data_type": str(field.get("data_type") or "string"),
            "nullable": bool(field.get("nullable", True)),
            "present_count": total,
            "completeness": 1.0 if total else 0.0,
            "sample_values": [],
            "primary_key": bool(field.get("primary_key", False)),
        }
        for field in table.field_schema
    ]
    return {
        "schema_version": f"table-v1:{table.schema_signature[:12]}",
        "sampled_records": 0,
        "total_records": total,
        "primary_key_fields": list(table.upsert_keys or []),
        "stable_key_strategy": (
            "business_key" if table.upsert_keys else "content_fingerprint"
        ),
        "fields": fields,
    }


def _serialize_record(
    *,
    dataset_id: str,
    table: DatasetTable,
    item: dict[str, Any],
) -> dict[str, Any]:
    return {
        **item,
        "payload": display_record_payload(item.get("payload")),
        "dataset_id": dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        "stable_record_id": stable_record_id_for_table(
            dataset_id=dataset_id,
            table=table,
            fingerprint=str(item.get("fingerprint") or ""),
            record_key=str(item.get("record_key") or ""),
        ),
    }


def _version_representative_key(run: IngestionRun) -> tuple[str, ...]:
    def timestamp(value: Any) -> str:
        return value.isoformat() if value is not None else ""

    return (
        "1" if run.is_current else "0",
        timestamp(run.activated_at),
        timestamp(run.finished_at),
        timestamp(run.created_at),
        run.id,
    )


def _group_version_runs(
    runs: list[IngestionRun],
) -> list[dict[str, Any]]:
    groups: list[dict[str, Any]] = []
    indexes: dict[tuple[str, ...], int] = {}
    for run in runs:
        key = version_group_key(run)
        index = indexes.get(key)
        if index is None:
            indexes[key] = len(groups)
            groups.append({"representative": run, "runs": [run]})
        else:
            group = groups[index]
            group["runs"].append(run)
            if _version_representative_key(run) > _version_representative_key(
                group["representative"]
            ):
                group["representative"] = run
    return groups


def _version_group_files(runs: list[IngestionRun]) -> list[str]:
    names: list[str] = []
    for run in sorted(
        runs,
        key=lambda item: (
            item.created_at,
            item.id,
        ),
    ):
        name = str(run.original_name or run.source_object or "").strip()
        if name and name not in names:
            names.append(name)
    return names


def _version_group_error(runs: list[IngestionRun]) -> str:
    messages: list[str] = []
    for run in runs:
        message = str(run.error_message or "").strip()
        if message and message not in messages:
            messages.append(message)
    return "；".join(messages)


def _parse_version_time(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return (
        parsed.replace(tzinfo=UTC)
        if parsed.tzinfo is None
        else parsed.astimezone(UTC)
    )


def _empty_report_graph_versions(
    *,
    page: int,
    page_size: int,
) -> dict[str, Any]:
    return {
        "items": [],
        "total": 0,
        "page": page,
        "page_size": page_size,
        "stats": {
            "datasets_with_versions": 0,
            "graph_libraries_with_versions": 0,
            "graph_versions": 0,
            "current_versions": 0,
            "history_versions": 0,
            "duplicate_skips": 0,
            "latest_updated_at": None,
        },
    }


def _list_report_graph_versions(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    scope: str,
    source_type: str,
    operation_type: str,
    started_after: datetime | None,
    started_before: datetime | None,
    page: int,
    page_size: int,
) -> dict[str, Any]:
    if source_type not in {"", "report_graph"}:
        return _empty_report_graph_versions(page=page, page_size=page_size)
    if scope in {"failed", "duplicate"}:
        return _empty_report_graph_versions(page=page, page_size=page_size)

    version = ReportGraphCollectionVersion
    collection = ReportGraphCollection
    conditions = [
        version.space_id == space_id,
        collection.space_id == space_id,
        version.operation_type != "create_collection",
    ]
    if graph_id:
        conditions.append(version.graph_id == graph_id)
    if operation_type:
        conditions.append(
            func.lower(version.operation_type) == operation_type
        )
    if scope == "current":
        conditions.append(
            version.version_number == collection.current_version_number
        )
    elif scope == "history":
        conditions.append(
            version.version_number != collection.current_version_number
        )
    if started_after is not None:
        conditions.append(version.created_at >= started_after)
    if started_before is not None:
        conditions.append(version.created_at <= started_before)

    is_current = case(
        (
            version.version_number == collection.current_version_number,
            1,
        ),
        else_=0,
    )
    join_condition = collection.id == version.graph_id
    stats_row = db.execute(
        select(
            func.count(version.id),
            func.count(func.distinct(version.graph_id)),
            func.coalesce(func.sum(is_current), 0),
            func.max(version.created_at),
        )
        .select_from(version)
        .join(collection, join_condition)
        .where(*conditions)
    ).one()
    total = int(stats_row[0] or 0)
    graph_asset_count = int(stats_row[1] or 0)
    current_count = int(stats_row[2] or 0)
    latest = stats_row[3]
    rows = db.execute(
        select(
            version.id,
            version.space_id,
            version.graph_id,
            version.version_number,
            version.operation_type,
            version.lifecycle_status,
            version.reason,
            version.actor,
            version.snapshot_json,
            version.created_at,
            collection.name.label("collection_name"),
            collection.lifecycle_status.label("collection_lifecycle_status"),
            collection.is_default.label("collection_is_default"),
            is_current.label("is_current"),
        )
        .select_from(version)
        .join(collection, join_condition)
        .where(*conditions)
        .order_by(version.created_at.desc(), version.id.desc())
        .offset((page - 1) * page_size)
        .limit(page_size)
    ).all()
    items = [
        {
            "id": f"graph:{row.id}",
            "run_id": row.id,
            "asset_type": "report_graph_collection",
            "dataset_id": "",
            "dataset_name": row.collection_name,
            "graph_id": row.graph_id,
            "table_id": "",
            "table_name": "",
            "status": "success",
            "version_number": int(row.version_number or 0),
            "dataset_version_number": int(row.version_number or 0),
            "is_current": bool(row.is_current),
            "resource_key": f"report_graph:{row.graph_id}",
            "member_key": row.id,
            "template_code": "report_graph_collection",
            "pipeline_signature": "report_graph_collection",
            "original_name": row.reason or row.collection_name,
            "source_object": row.operation_type,
            "file_names": [],
            "file_count": 0,
            "source_type": "report_graph",
            "inserted_count": 0,
            "updated_count": 0,
            "duplicate_count": 0,
            "deleted_count": 0,
            "error_count": 0,
            "operation_type": row.operation_type,
            "change_reason": row.reason or "",
            "snapshot": row.snapshot_json or {},
            "snapshot_record_count": 0,
            "can_restore": (
                row.operation_type == "delete_collection"
                and row.collection_lifecycle_status == "deleted"
                and not bool(row.collection_is_default)
            ),
            "restored_from_run_id": "",
            "restore_mode": "",
            "raw_snapshot_path": "",
            "raw_snapshot_status": "",
            "created_at": row.created_at,
            "started_at": row.created_at,
            "finished_at": row.created_at,
            "error_message": "",
            "run_ids": [row.id],
            "actor": row.actor or "",
            "lifecycle_status": row.lifecycle_status,
        }
        for row in rows
    ]
    return {
        "items": items,
        "total": total,
        "page": page,
        "page_size": page_size,
        "stats": {
            "datasets_with_versions": graph_asset_count,
            "graph_libraries_with_versions": graph_asset_count,
            "graph_versions": total,
            "current_versions": current_count,
            "history_versions": total - current_count,
            "duplicate_skips": 0,
            "latest_updated_at": latest,
        },
    }


def _page_table_records(
    db: Session,
    *,
    dataset_id: str,
    table: DatasetTable,
    page: int,
    page_size: int,
    q: str,
    run_id: str,
) -> dict[str, Any]:
    table_filter = _table_filter_id(table)
    if table_uses_physical_storage(db, table) and inspect(db.connection()).has_table(
        table.physical_table
    ):
        total, items = page_dedicated_records(
            db.connection(),
            table.physical_table,
            page=page,
            page_size=page_size,
            query=q,
            run_id=run_id,
            table_id=table_filter,
        )
        return {
            "total": total,
            "page": page,
            "page_size": page_size,
            "table_id": table.id,
            "table_name": table.display_name,
            "items": [
                _serialize_record(
                    dataset_id=dataset_id,
                    table=table,
                    item=item,
                )
                for item in items
            ],
        }
    shared_conditions = shared_record_conditions(
        dataset_id=table.dataset_id,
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
    if q.strip():
        like = f"%{q.strip()}%"
        statement = statement.where(DatasetRecord.payload.cast(str).like(like))
        count_statement = count_statement.where(
            DatasetRecord.payload.cast(str).like(like)
        )
    if run_id.strip():
        statement = statement.where(DatasetRecord.run_id == run_id.strip())
        count_statement = count_statement.where(
            DatasetRecord.run_id == run_id.strip()
        )
    total = int(db.scalar(count_statement) or 0)
    records = ordered_models(
        db,
        statement,
        model=DatasetRecord,
        order_by=(
            DatasetRecord.created_at.desc(),
            DatasetRecord.id.desc(),
        ),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    items = [
        {
            "id": record.id,
            "dataset_id": dataset_id,
            "table_id": table.id,
            "run_id": record.run_id,
            "fingerprint": record.fingerprint,
            "record_key": record.record_key,
            "data_type": record.data_type,
            "asset_path": record.asset_path,
            "source_id": record.source_id,
            "source_object": record.source_object,
            "source_locator": record.source_locator or {},
            "raw_locator": record.raw_locator or {},
            "payload": display_record_payload(record.payload or {}),
            "created_at": record.created_at,
            "updated_at": record.updated_at or record.created_at,
            "table_name": table.display_name,
            "stable_record_id": stable_record_id_for_table(
                dataset_id=dataset_id,
                table=table,
                fingerprint=record.fingerprint,
                record_key=record.record_key,
            ),
        }
        for record in records
    ]
    return {
        "total": total,
        "page": page,
        "page_size": page_size,
        "table_id": table.id,
        "table_name": table.display_name,
        "items": items,
    }


@router.get(
    "/datasets/{dataset_id}/tables",
    response_model=list[DatasetTableOut],
)
def list_dataset_tables(
    dataset_id: str,
    db: Session = Depends(get_db),
) -> list[DatasetTable]:
    _require_dataset(db, dataset_id)
    return tables_for_dataset(db, dataset_id)


@router.get("/versions")
def list_versions(
    request: Request,
    dataset_id: Annotated[str | None, Query()] = None,
    table_id: Annotated[str | None, Query()] = None,
    asset_type: Annotated[str | None, Query()] = None,
    graph_id: Annotated[str | None, Query()] = None,
    group_by: Annotated[str | None, Query()] = None,
    scope: Annotated[str | None, Query()] = None,
    source_type: Annotated[str | None, Query()] = None,
    operation_type: Annotated[str | None, Query()] = None,
    started_after: Annotated[str | None, Query()] = None,
    started_before: Annotated[str | None, Query()] = None,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=1000)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    normalized_asset_type = str(asset_type or "").strip().casefold()
    if normalized_asset_type not in {"", "dataset", "report_graph"}:
        raise HTTPException(status_code=400, detail="不支持的版本资产类型")
    normalized_group_by = str(group_by or "").strip().casefold()
    if normalized_group_by not in {"", "dataset"}:
        raise HTTPException(status_code=400, detail="不支持的版本分组方式")
    if normalized_group_by == "dataset" and normalized_asset_type != "dataset":
        raise HTTPException(
            status_code=400,
            detail="数据集分组分页仅支持数据资产版本",
        )
    normalized_graph_id = str(graph_id or "").strip()
    normalized_operation = str(operation_type or "").strip().casefold()
    normalized_scope = str(scope or "").strip().casefold()
    normalized_source = str(source_type or "").strip().casefold()
    lower = _parse_version_time(started_after)
    upper = _parse_version_time(started_before)
    if normalized_asset_type == "report_graph":
        return _list_report_graph_versions(
            db,
            space_id=space_id,
            graph_id=normalized_graph_id,
            scope=normalized_scope,
            source_type=normalized_source,
            operation_type=normalized_operation,
            started_after=lower,
            started_before=upper,
            page=page,
            page_size=page_size,
        )
    graph_only = normalized_asset_type == "report_graph" or bool(normalized_graph_id)
    dataset_only = normalized_asset_type == "dataset"
    # The grouped mode only serializes runs that belong to the requested
    # dataset page. It avoids transferring thousands of hidden rows while the
    # browser is displaying at most a few dozen dataset groups.
    runs = []
    if not graph_only:
        statement = select(
            IngestionRun.id,
            IngestionRun.dataset_id,
            IngestionRun.table_id,
            IngestionRun.batch_id,
            IngestionRun.status,
            IngestionRun.version_number,
            IngestionRun.dataset_version_number,
            IngestionRun.is_current,
            IngestionRun.activated_at,
            IngestionRun.finished_at,
            IngestionRun.created_at,
            IngestionRun.started_at,
            IngestionRun.source_context,
            IngestionRun.template_code,
            IngestionRun.operation_type,
            IngestionRun.original_name,
            IngestionRun.source_object,
            IngestionRun.resource_key,
            IngestionRun.member_key,
            IngestionRun.pipeline_signature,
            IngestionRun.inserted_count,
            IngestionRun.updated_count,
            IngestionRun.duplicate_count,
            IngestionRun.deleted_count,
            IngestionRun.error_count,
            IngestionRun.change_reason,
            IngestionRun.restored_from_run_id,
            IngestionRun.restore_mode,
            IngestionRun.raw_snapshot_path,
            IngestionRun.raw_snapshot_status,
            IngestionRun.error_message,
        )
        if dataset_id:
            statement = statement.where(IngestionRun.dataset_id == dataset_id)
        if table_id:
            statement = statement.where(IngestionRun.table_id == table_id)
        runs = list(db.execute(statement).all())
    groups = [] if graph_only else _group_version_runs(runs)

    def source_kind(run: IngestionRun) -> str:
        context = dict(run.source_context or {})
        raw = str(context.get("source_kind") or context.get("kind") or "").casefold()
        if raw in {"auto_scan", "scan"}:
            return "auto_scan"
        if raw in {"database", "api"}:
            return raw
        if str(run.operation_type or "ingest") != "ingest":
            return "version_management"
        if raw == "version_management":
            return "version_management"
        if run.template_code == "report_graph_standard":
            return "report_graph"
        if run.template_code == "ocr_standard":
            return "ocr"
        if run.template_code == "structured_standard":
            return "structured"
        if raw in {"agent", "agent_batch"} or context.get("agent_session_id"):
            return "agent"
        return "upload"

    def group_is_current(group: dict[str, Any]) -> bool:
        return any(bool(item.is_current) for item in group["runs"])

    def matches(group: dict[str, Any]) -> bool:
        run = group["representative"]
        group_runs = group["runs"]
        is_current = group_is_current(group)
        duplicate_count = sum(
            int(item.duplicate_count or 0) for item in group_runs
        )
        if normalized_scope == "current" and not is_current:
            return False
        if normalized_scope == "history" and (
            is_current or run.status != "success"
        ):
            return False
        if normalized_scope == "failed" and run.status != "failed":
            return False
        if normalized_scope == "duplicate" and duplicate_count <= 0:
            return False
        if normalized_source and source_kind(run) != normalized_source:
            return False
        if (
            normalized_operation
            and str(run.operation_type or "ingest").casefold() != normalized_operation
        ):
            return False
        created = run.started_at or run.created_at
        if lower is not None and created is not None and created < lower:
            return False
        if upper is not None and created is not None and created > upper:
            return False
        return True

    filtered = [
        group
        for group in groups
        if matches(group)
    ]
    offset = (page - 1) * page_size
    selected_groups = filtered
    group_total: int | None = None
    if normalized_group_by == "dataset":
        metadata: dict[str, dict[str, Any]] = {}
        for group in filtered:
            dataset_key = str(group["representative"].dataset_id or "")
            group_runs = sorted(
                group["runs"],
                key=lambda item: (item.created_at, item.id),
            )
            created_at = str(group_runs[0].created_at or "")
            current = metadata.get(dataset_key)
            if current is None:
                metadata[dataset_key] = {
                    "latest_at": created_at,
                }
            elif created_at > current["latest_at"]:
                current["latest_at"] = created_at
        dataset_names = dict(
            db.execute(
                select(Dataset.id, Dataset.name).where(
                    Dataset.id.in_(metadata)
                )
            ).all()
        ) if metadata else {}
        ordered_dataset_ids = sorted(
            metadata,
            key=lambda dataset_key: str(
                dataset_names.get(dataset_key) or dataset_key
            ).casefold(),
        )
        ordered_dataset_ids.sort(
            key=lambda dataset_key: str(metadata[dataset_key]["latest_at"]),
            reverse=True,
        )
        group_total = len(ordered_dataset_ids)
        selected_dataset_ids = set(
            ordered_dataset_ids[offset : offset + page_size]
        )
        selected_groups = [
            group
            for group in filtered
            if str(group["representative"].dataset_id or "")
            in selected_dataset_ids
        ]
    duplicate_skips = 0 if graph_only else sum(
        int(run.duplicate_count or 0) for run in runs
    )
    latest = (
        None
        if graph_only
        else max(
            (run.finished_at or run.created_at for run in runs),
            key=str,
            default=None,
        )
    )
    all_items: list[dict[str, Any]] = []
    for group in selected_groups:
        run = group["representative"]
        group_runs = sorted(
            group["runs"],
            key=lambda item: (item.created_at, item.id),
        )
        file_names = _version_group_files(group_runs)
        all_items.append(
            {
                "id": run.id,
                "run_id": run.id,
                "asset_type": "dataset",
                "dataset_id": run.dataset_id,
                "dataset_name": "",
                "table_id": run.table_id or "",
                "table_name": "",
                "batch_id": run.batch_id,
                "status": run.status,
                "version_number": run.version_number,
                "dataset_version_number": run.dataset_version_number,
                "is_current": group_is_current(group),
                "resource_key": str(run.resource_key or ""),
                "member_key": str(run.member_key or ""),
                "template_code": run.template_code,
                "pipeline_signature": str(run.pipeline_signature or ""),
                "original_name": run.original_name,
                "source_object": str(run.source_object or ""),
                "file_names": file_names,
                "file_count": len(file_names),
                "source_type": source_kind(run),
                "inserted_count": sum(
                    int(item.inserted_count or 0) for item in group_runs
                ),
                "updated_count": sum(
                    int(item.updated_count or 0) for item in group_runs
                ),
                "duplicate_count": sum(
                    int(item.duplicate_count or 0) for item in group_runs
                ),
                "deleted_count": sum(
                    int(item.deleted_count or 0) for item in group_runs
                ),
                "error_count": sum(
                    int(item.error_count or 0) for item in group_runs
                ),
                "operation_type": str(run.operation_type or "ingest"),
                "change_reason": str(run.change_reason or ""),
                "snapshot_record_count": 0,
                "can_restore": False,
                "restored_from_run_id": str(run.restored_from_run_id or ""),
                "restore_mode": str(run.restore_mode or ""),
                "raw_snapshot_path": str(run.raw_snapshot_path or ""),
                "raw_snapshot_status": str(run.raw_snapshot_status or ""),
                "created_at": group_runs[0].created_at,
                "started_at": next(
                    (
                        item.started_at
                        for item in group_runs
                        if item.started_at is not None
                    ),
                    None,
                ),
                "finished_at": next(
                    (
                        item.finished_at
                        for item in reversed(group_runs)
                        if item.finished_at is not None
                    ),
                    None,
                ),
                "error_message": _version_group_error(group_runs),
                "run_ids": [item.id for item in group_runs],
            }
        )

    graph_version_count = 0
    graph_current_count = 0
    graph_history_count = 0
    graph_asset_ids: set[str] = set()
    if (
        not dataset_only
        and not dataset_id
        and not table_id
        and normalized_source in {"", "report_graph"}
    ):
        collections = list(
            db.scalars(
                select(ReportGraphCollection).where(
                    ReportGraphCollection.space_id == space_id
                )
            ).all()
        )
        collection_by_id = {item.id: item for item in collections}
        graph_versions = list(
            db.scalars(
                select(ReportGraphCollectionVersion)
                .where(ReportGraphCollectionVersion.space_id == space_id)
                .order_by(
                    ReportGraphCollectionVersion.created_at.desc(),
                    ReportGraphCollectionVersion.id.desc(),
                )
            ).all()
        )
        for version in graph_versions:
            if version.operation_type == "create_collection":
                continue
            collection = collection_by_id.get(version.graph_id)
            if collection is None:
                continue
            if normalized_graph_id and collection.id != normalized_graph_id:
                continue
            if (
                normalized_operation
                and str(version.operation_type or "").casefold() != normalized_operation
            ):
                continue
            is_current = int(version.version_number or 0) == int(
                collection.current_version_number or 0
            )
            created = version.created_at
            if normalized_scope == "current" and not is_current:
                continue
            if normalized_scope == "history" and is_current:
                continue
            if normalized_scope in {"failed", "duplicate"}:
                continue
            if lower is not None and created is not None and created < lower:
                continue
            if upper is not None and created is not None and created > upper:
                continue
            graph_version_count += 1
            graph_asset_ids.add(collection.id)
            if is_current:
                graph_current_count += 1
            else:
                graph_history_count += 1
            if latest is None or (
                created is not None and str(created) > str(latest)
            ):
                latest = created
            all_items.append(
                {
                    "id": f"graph:{version.id}",
                    "run_id": version.id,
                    "asset_type": "report_graph_collection",
                    "dataset_id": "",
                    "dataset_name": collection.name,
                    "graph_id": collection.id,
                    "table_id": "",
                    "table_name": "",
                    "status": "success",
                    "version_number": int(version.version_number or 0),
                    "dataset_version_number": int(version.version_number or 0),
                    "is_current": is_current,
                    "resource_key": f"report_graph:{collection.id}",
                    "member_key": version.id,
                    "template_code": "report_graph_collection",
                    "pipeline_signature": "report_graph_collection",
                    "original_name": version.reason or collection.name,
                    "source_object": version.operation_type,
                    "file_names": [],
                    "file_count": 0,
                    "source_type": "report_graph",
                    "inserted_count": 0,
                    "updated_count": 0,
                    "duplicate_count": 0,
                    "deleted_count": 0,
                    "error_count": 0,
                    "operation_type": version.operation_type,
                    "change_reason": version.reason or "",
                    "snapshot": version.snapshot_json or {},
                    "snapshot_record_count": 0,
                    "can_restore": (
                        version.operation_type == "delete_collection"
                        and collection.lifecycle_status == "deleted"
                        and not collection.is_default
                    ),
                    "restored_from_run_id": "",
                    "restore_mode": "",
                    "raw_snapshot_path": "",
                    "raw_snapshot_status": "",
                    "created_at": created,
                    "started_at": created,
                    "finished_at": created,
                    "error_message": "",
                    "run_ids": [version.id],
                    "actor": version.actor or "",
                    "lifecycle_status": version.lifecycle_status,
                }
            )

    all_items.sort(
        key=lambda item: (
            str(item.get("created_at") or ""),
            str(item.get("id") or ""),
        ),
        reverse=True,
    )
    page_items = (
        all_items
        if normalized_group_by == "dataset"
        else all_items[offset : offset + page_size]
    )
    page_dataset_items = [
        item
        for item in page_items
        if item.get("asset_type") == "dataset"
    ]
    page_run_ids = [
        str(item["id"]) for item in page_dataset_items if item.get("id")
    ]
    page_table_ids = {
        str(item["table_id"])
        for item in page_dataset_items
        if item.get("table_id")
    }
    page_dataset_ids = {
        str(item["dataset_id"])
        for item in page_dataset_items
        if item.get("dataset_id")
    }
    page_tables = (
        {
            table.id: table
            for table in db.scalars(
                select(DatasetTable).where(
                    DatasetTable.id.in_(page_table_ids)
                )
            ).all()
        }
        if page_table_ids
        else {}
    )
    page_datasets = (
        {
            dataset.id: dataset
            for dataset in db.scalars(
                select(Dataset).where(
                    Dataset.id.in_(page_dataset_ids)
                )
            ).all()
        }
        if page_dataset_ids
        else {}
    )
    page_snapshot_counts = (
        dict(
            db.execute(
                select(
                    DatasetRecordSnapshot.run_id,
                    func.count(DatasetRecordSnapshot.id),
                )
                .where(DatasetRecordSnapshot.run_id.in_(page_run_ids))
                .group_by(DatasetRecordSnapshot.run_id)
            ).all()
        )
        if page_run_ids
        else {}
    )
    for item in page_dataset_items:
        table = page_tables.get(str(item.get("table_id") or ""))
        dataset = page_datasets.get(str(item.get("dataset_id") or ""))
        snapshot_count = int(
            page_snapshot_counts.get(str(item.get("id") or ""), 0)
        )
        item["dataset_name"] = dataset.name if dataset is not None else ""
        item["table_name"] = table.display_name if table is not None else ""
        item["snapshot_record_count"] = snapshot_count
        item["can_restore"] = bool(
            item.get("status") == "success" and snapshot_count > 0
        )
    current_count = (
        sum(1 for group in groups if group_is_current(group))
        + graph_current_count
    )
    history_count = (
        sum(
            1
            for group in groups
            if not group_is_current(group)
            and group["representative"].status == "success"
        )
        + graph_history_count
    )
    total_versions = len(filtered) + graph_version_count
    response = {
        "items": page_items,
        "total": total_versions,
        "page": page,
        "page_size": page_size,
        "stats": {
            "datasets_with_versions": len(
                {
                    group["representative"].dataset_id
                    for group in groups
                    if group["representative"].version_number
                }
            )
            + len(graph_asset_ids),
            "graph_libraries_with_versions": len(graph_asset_ids),
            "graph_versions": graph_version_count,
            "current_versions": current_count,
            "history_versions": history_count,
            "duplicate_skips": duplicate_skips,
            "latest_updated_at": latest,
        },
    }
    if group_total is not None:
        response["group_total"] = group_total
    return response


@router.post("/datasets/{dataset_id}/table-match-preview")
def preview_dataset_table_match_endpoint(
    dataset_id: str,
    payload: DatasetTableMatchPreviewRequest,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    from .dataset_table_service import preview_dataset_table_match

    dataset = _require_dataset(db, dataset_id)
    result = preview_dataset_table_match(
        db,
        dataset=dataset,
        inspection=payload.inspection,
        filename=payload.filename,
        template_code=payload.template_code,
        source_object=payload.source_object,
        source_id=payload.source_id,
        sheet_name=payload.sheet_name,
        explicit_table_id=payload.explicit_table_id or None,
    )
    return {
        "dataset_id": dataset_id,
        "filename": payload.filename,
        "sheet_name": payload.sheet_name,
        **result,
    }


@router.post(
    "/datasets/{dataset_id}/tables",
    response_model=DatasetTableOut,
    status_code=201,
)
def create_dataset_table(
    dataset_id: str,
    payload: DatasetTableCreate,
    request: Request,
    db: Session = Depends(get_db),
) -> DatasetTable:
    dataset = _require_dataset(db, dataset_id)
    if dataset_id != dataset.id:
        raise HTTPException(
            status_code=409,
            detail="兼容数据集别名下不能新建表，请在父数据集下操作",
        )
    fields = list(payload.field_schema or [])
    signature = table_schema_signature(
        fields,
        table_type=payload.table_type,
        media_kind=str(payload.source_metadata.get("media_kind") or ""),
    )
    try:
        table = create_dataset_table_record(
            db,
            dataset=dataset,
            display_name=payload.display_name,
            table_type=table_type_for(data_type=payload.table_type),
            field_schema=fields,
            schema_signature=signature,
            upsert_keys=payload.upsert_keys,
            source_metadata=payload.source_metadata,
            commit=True,
        )
        write_audit_log(
            db,
            dataset_id=dataset.id,
            table_id=table.id,
            action="table_create",
            actor=_actor(request),
            object_type="dataset_table",
            object_id=table.id,
            details={"display_name": table.display_name},
        )
        db.commit()
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    return table


@router.get(
    "/datasets/{dataset_id}/tables/{table_id}",
    response_model=DatasetTableOut,
)
def dataset_table_detail(
    dataset_id: str,
    table_id: str,
    db: Session = Depends(get_db),
) -> DatasetTable:
    return _require_table(db, dataset_id, table_id)


@router.put(
    "/datasets/{dataset_id}/tables/{table_id}",
    response_model=DatasetTableOut,
)
def update_dataset_table(
    dataset_id: str,
    table_id: str,
    payload: DatasetTableUpdate,
    request: Request,
    db: Session = Depends(get_db),
) -> DatasetTable:
    table = _require_table(db, dataset_id, table_id)
    values = payload.model_dump(exclude_unset=True)
    if "display_name" in values and values["display_name"] is not None:
        normalized = normalize_table_display_name(values["display_name"])
        duplicate = db.scalar(
            select(DatasetTable.id).where(
                DatasetTable.dataset_id == table.dataset_id,
                DatasetTable.display_name == normalized,
                DatasetTable.id != table.id,
            )
        )
        if duplicate:
            raise HTTPException(status_code=409, detail="数据集内已存在同名表")
        table.display_name = normalized
    if "upsert_keys" in values and values["upsert_keys"] is not None:
        table.upsert_keys = [
            str(item).strip()
            for item in values["upsert_keys"]
            if str(item).strip()
        ]
    if "source_metadata" in values and values["source_metadata"] is not None:
        table.source_metadata = {
            **dict(table.source_metadata or {}),
            **values["source_metadata"],
        }
    write_audit_log(
        db,
        dataset_id=table.dataset_id,
        table_id=table.id,
        action="table_update",
        actor=_actor(request),
        object_type="dataset_table",
        object_id=table.id,
        details={"changed_fields": sorted(values)},
    )
    db.commit()
    db.refresh(table)
    return table


@router.delete(
    "/datasets/{dataset_id}/tables/{table_id}",
    status_code=204,
)
def remove_dataset_table(
    dataset_id: str,
    table_id: str,
    request: Request,
    reason: Annotated[str, Query(min_length=1, max_length=1000)] = "删除整表",
    expected_current_run_id: Annotated[str, Query()] = "",
    permanent: Annotated[bool, Query()] = False,
    confirm: Annotated[bool, Query()] = True,
    db: Session = Depends(get_db),
) -> Response:
    table = _require_table(db, dataset_id, table_id)
    active = db.scalar(
        select(IngestionRun.id)
        .where(
            IngestionRun.table_id == table.id,
            IngestionRun.status.in_(["queued", "running"]),
        )
        .limit(1)
    )
    if active:
        raise HTTPException(
            status_code=409,
            detail="表仍有运行中的入库任务，暂不能删除",
        )
    if not permanent:
        try:
            logical_delete_dataset_table(
                db,
                table=table,
                expected_current_run_id=(
                    expected_current_run_id or table.current_run_id
                ),
                reason=reason,
                actor=_actor(request),
                confirm=confirm,
            )
        except VersionConflictError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        db.query(DataSourceRoute).filter(
            DataSourceRoute.target_table_id == table.id
        ).update(
            {DataSourceRoute.enabled: False},
            synchronize_session=False,
        )
        db.query(AutoScanJob).filter(
            AutoScanJob.target_table_id == table.id
        ).update(
            {
                AutoScanJob.enabled: False,
                AutoScanJob.status: "disabled",
                AutoScanJob.last_error: "目标表已删除",
            },
            synchronize_session=False,
        )
        db.query(DatasetPublication).filter(
            DatasetPublication.dataset_id == dataset_id
        ).update(
            {
                DatasetPublication.status: "stale",
                DatasetPublication.last_error: "数据表已从当前版本删除",
            },
            synchronize_session=False,
        )
        db.commit()
        mount_db = SessionLocal()
        try:
            mark_table_mounts_stale(
                mount_db,
                source_space_id=current_space_id(request),
                dataset_id=dataset_id,
                table_id=table.id,
                actor=_actor(request),
            )
            mount_db.commit()
        except Exception:
            mount_db.rollback()
        finally:
            mount_db.close()
        return Response(status_code=204)
    if not confirm or not reason.strip():
        raise HTTPException(
            status_code=400,
            detail="彻底删除整表需要明确确认并填写原因",
        )
    dataset_row = db.get(Dataset, table.dataset_id)
    deleted_dataset_id = table.dataset_id
    deleted_table_id = table.id
    table_display_name = table.display_name
    table_record_count = int(table.record_count or 0)
    db.query(DataSourceRoute).filter(
        DataSourceRoute.target_table_id == table.id
    ).update(
        {DataSourceRoute.enabled: False},
        synchronize_session=False,
    )
    db.query(AutoScanJob).filter(
        AutoScanJob.target_table_id == table.id
    ).update(
        {
            AutoScanJob.enabled: False,
            AutoScanJob.status: "disabled",
            AutoScanJob.last_error: "目标表已彻底删除",
        },
        synchronize_session=False,
    )
    paths = delete_dataset_table(db, table)
    if dataset_row is not None:
        dataset_row.current_version_number = (
            int(dataset_row.current_version_number or 0) + 1
        )
        now = datetime.now(UTC)
        db.query(IngestionRun).filter(
            IngestionRun.dataset_id == dataset_row.id,
            IngestionRun.table_id.is_(None),
            IngestionRun.is_current.is_(True),
        ).update(
            {IngestionRun.is_current: False},
            synchronize_session="fetch",
        )
        batch = IngestionBatch(
            dataset_id=dataset_row.id,
            original_name=f"permanent_delete_table: {table_display_name}"[:255],
            file_sha256=new_id(),
            file_size=0,
            source="version_management",
            raw_snapshot_format="table_operation",
            status="success",
            created_at=now,
            completed_at=now,
        )
        db.add(batch)
        db.flush()
        db.add(
            IngestionRun(
                dataset_id=dataset_row.id,
                table_id=None,
                batch_id=batch.id,
                template_code="dataset",
                pipeline_signature="version_management",
                status="success",
                original_name=table_display_name,
                file_type="dataset_table",
                media_type="",
                source_object=table_display_name,
                source_context={
                    "kind": "version_management",
                    "action": "permanent_delete_table",
                    "reason": reason,
                    "table_id": deleted_table_id,
                    "table_name": table_display_name,
                },
                fingerprint=new_id(),
                dedupe_fingerprint="",
                dataset_version_number=dataset_row.current_version_number,
                is_current=True,
                activated_at=now,
                deleted_count=table_record_count,
                operation_type="permanent_delete_table",
                change_reason=reason,
                started_at=now,
                finished_at=now,
                created_at=now,
            )
        )
        recalculate_dataset_record_count(
            db,
            dataset_row,
            create_default=False,
        )
    write_audit_log(
        db,
        dataset_id=table.dataset_id,
        table_id="",
        action="table_delete",
        actor=_actor(request),
        object_type="dataset_table",
        object_id=table.id,
        details={
            "display_name": table_display_name,
            "physical_table": table.physical_table,
            "permanent": True,
            "reason": reason,
        },
    )
    db.commit()
    mount_db = SessionLocal()
    try:
        mark_table_mounts_stale(
            mount_db,
            source_space_id=current_space_id(request),
            dataset_id=deleted_dataset_id,
            table_id=deleted_table_id,
            actor=_actor(request),
        )
        mount_db.commit()
    except Exception:
        mount_db.rollback()
    finally:
        mount_db.close()
    for path in paths:
        still_referenced = bool(
            db.scalar(
                select(IngestionRun.id)
                .where(IngestionRun.source_path == path)
                .limit(1)
            )
        )
        if still_referenced:
            continue
        try:
            storage.delete(path)
        except Exception:
            pass
    return Response(status_code=204)


@router.post("/datasets/{dataset_id}/tables/{table_id}/restore")
def restore_dataset_table(
    dataset_id: str,
    table_id: str,
    payload: DatasetRestoreRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = _require_dataset(db, dataset_id)
    table = db.scalar(
        select(DatasetTable).where(
            DatasetTable.id == table_id,
            DatasetTable.dataset_id == dataset.id,
        )
    )
    if table is None:
        raise HTTPException(status_code=404, detail="目标表不存在")
    try:
        result = restore_deleted_dataset_table(
            db,
            table=table,
            reason=payload.reason,
            actor=_actor(request),
            confirm=payload.confirm,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        **result,
    }


@router.get(
    "/datasets/{dataset_id}/tables/{table_id}/schema",
    response_model=DatasetSchemaOut,
)
def dataset_table_schema(
    dataset_id: str,
    table_id: str,
    sample_size: Annotated[int, Query(ge=1, le=500)] = 100,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table(db, dataset_id, table_id)
    return _table_schema_payload(db, table, sample_size=sample_size)


@router.get("/datasets/{dataset_id}/tables/{table_id}/contract")
def dataset_table_contract(
    dataset_id: str,
    table_id: str,
    request: Request,
    sample_size: Annotated[int, Query(ge=1, le=500)] = 200,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = _require_dataset(db, dataset_id)
    table = _require_table(db, dataset_id, table_id)
    total, samples = _sample_table_records(
        db,
        table,
        sample_size=sample_size,
    )
    schema = _table_schema_payload(
        db,
        table,
        sample_size=sample_size,
    )
    latest_run_rows = ordered_models(
        db,
        select(IngestionRun).where(IngestionRun.table_id == table.id),
        model=IngestionRun,
        order_by=(IngestionRun.created_at.desc(),),
        limit=1,
    )
    latest_run = latest_run_rows[0] if latest_run_rows else None
    quality = build_quality_report(
        samples,
        total_records=total,
        primary_key_fields=list(table.upsert_keys or []),
        duplicate_count=latest_run.duplicate_count if latest_run else 0,
        error_count=latest_run.error_count if latest_run else 0,
        pipeline_code=_table_pipeline_code(db, table),
    )
    publication = db.get(DatasetTablePublication, table.id)
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "dataset": DatasetOut.model_validate(dataset).model_dump(mode="json"),
        "table": table_serializable(table),
        "schema": schema,
        "quality": quality,
        "publication": {
            "dataset_id": dataset_id,
            "table_id": table.id,
            "catalog_id": publication.catalog_id if publication else "",
            "resource_id": (
                publication.resource_id
                if publication
                else (
                    f"data-ingestion:table:{current_space_id(request)}:"
                    f"{dataset_id}:{table.id}"
                )
            ),
            "status": publication.status if publication else "not_published",
            "last_error": publication.last_error if publication else "",
            "last_published_at": (
                publication.last_published_at.isoformat()
                if publication and publication.last_published_at
                else None
            ),
        },
    }


@router.get("/datasets/{dataset_id}/tables/{table_id}/records")
def dataset_table_records(
    dataset_id: str,
    table_id: str,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    q: Annotated[str | None, Query()] = None,
    run_id: Annotated[str | None, Query()] = None,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table(db, dataset_id, table_id)
    return _page_table_records(
        db,
        dataset_id=dataset_id,
        table=table,
        page=page,
        page_size=page_size,
        q=q or "",
        run_id=run_id or "",
    )


@router.get("/datasets/{dataset_id}/tables/{table_id}/records/{record_id}")
def dataset_table_record_detail(
    dataset_id: str,
    table_id: str,
    record_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table(db, dataset_id, table_id)
    table_filter = _table_filter_id(table)
    if table_uses_physical_storage(db, table) and inspect(db.connection()).has_table(
        table.physical_table
    ):
        item = dedicated_record_by_id(
            db.connection(),
            table.physical_table,
            record_id,
            table_id=table_filter,
        )
    else:
        record = db.scalar(
            select(DatasetRecord).where(
                DatasetRecord.id == record_id,
                *shared_record_conditions(
                    dataset_id=table.dataset_id,
                    table=table,
                ),
                DatasetRecord.is_deleted.is_(False),
            )
        )
        item = None
        if record is not None:
            item = {
                "id": record.id,
                "table_id": record.table_id,
                "run_id": record.run_id,
                "fingerprint": record.fingerprint,
                "record_key": record.record_key,
                "data_type": record.data_type,
                "asset_path": record.asset_path,
                "source_id": record.source_id,
                "source_object": record.source_object,
                "source_locator": record.source_locator or {},
                "raw_locator": record.raw_locator or {},
                "payload": record.payload or {},
                "created_at": record.created_at,
                "updated_at": record.updated_at or record.created_at,
            }
    if item is None:
        raise HTTPException(status_code=404, detail="记录不存在")
    payload = _serialize_record(
        dataset_id=dataset_id,
        table=table,
        item=item,
    )
    run = db.get(IngestionRun, str(item.get("run_id") or ""))
    if run is not None:
        run_current = resolve_version_group_current_flags(db, [run]).get(
            run.id,
            bool(run.is_current),
        )
        payload["run"] = {
            "id": run.id,
            "status": run.status,
            "version_number": run.version_number,
            "is_current": run_current,
            "restored_from_run_id": str(run.restored_from_run_id or ""),
            "restore_mode": str(run.restore_mode or ""),
            "batch_id": run.batch_id,
            "template_code": run.template_code,
            "pipeline_signature": str(run.pipeline_signature or ""),
            "created_at": run.created_at,
            "finished_at": run.finished_at,
        }
    revisions = ordered_models(
        db,
        select(DatasetRecordRevision).where(
                DatasetRecordRevision.table_id == table.id,
                DatasetRecordRevision.record_id == record_id,
        ),
        model=DatasetRecordRevision,
        order_by=(DatasetRecordRevision.created_at.desc(),),
    )
    payload["table"] = table_serializable(table)
    payload["revisions"] = [
        {
            "id": revision.id,
            "run_id": revision.run_id,
            "revision_number": revision.revision_number,
            "change_type": revision.change_type,
            "before_fingerprint": revision.before_fingerprint,
            "after_fingerprint": revision.after_fingerprint,
            "before_payload": revision.before_payload or {},
            "after_payload": revision.after_payload or {},
            "before_source_locator": revision.before_source_locator or {},
            "after_source_locator": revision.after_source_locator or {},
            "created_at": revision.created_at,
        }
        for revision in revisions
    ]
    return payload


@router.get(
    "/datasets/{dataset_id}/tables/{table_id}/records/by-stable-id/{stable_id}"
)
def dataset_table_record_by_stable_id(
    dataset_id: str,
    table_id: str,
    stable_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table(db, dataset_id, table_id)
    page = 1
    while True:
        page_payload = _page_table_records(
            db,
            dataset_id=dataset_id,
            table=table,
            page=page,
            page_size=200,
            q="",
            run_id="",
        )
        for item in page_payload["items"]:
            if item["stable_record_id"] == stable_id:
                return item
        if page * 200 >= int(page_payload["total"]):
            break
        page += 1
    raise HTTPException(status_code=404, detail="稳定记录 ID 不存在或不属于当前表")


@router.post("/datasets/{dataset_id}/tables/{table_id}/records/update")
def dataset_table_records_update(
    dataset_id: str,
    table_id: str,
    payload: DatasetRecordBatchUpdateRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table(db, dataset_id, table_id)
    try:
        result = update_table_records(
            db,
            table=table,
            updates=[item.model_dump(exclude_none=True) for item in payload.updates],
            expected_current_run_id=payload.expected_current_run_id,
            reason=payload.reason,
            actor=_actor(request),
            confirm=payload.confirm,
            replace_payload=payload.replace_payload,
            replace_editable_payload=payload.replace_editable_payload,
            action=payload.action,
            field_schema=payload.field_schema,
            field_mappings=payload.field_mappings,
        )
    except VersionConflictError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except RecordValidationError as error:
        raise HTTPException(status_code=400, detail=error.payload()) from error
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        **result,
    }


@router.post("/datasets/{dataset_id}/tables/{table_id}/records/delete")
def dataset_table_records_batch_delete(
    dataset_id: str,
    table_id: str,
    payload: DatasetRecordBatchDeleteRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table(db, dataset_id, table_id)
    try:
        result = delete_table_records(
            db,
            table=table,
            identifiers=payload.record_ids,
            expected_current_run_id=payload.expected_current_run_id,
            reason=payload.reason,
            actor=_actor(request),
            confirm=payload.confirm,
            permanent=payload.permanent,
        )
    except VersionConflictError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        **result,
    }


@router.post(
    "/datasets/{dataset_id}/tables/{table_id}/records/{record_id}/replace-file/preview"
)
async def preview_dataset_table_record_file_replacement(
    dataset_id: str,
    table_id: str,
    record_id: str,
    request: Request,
    file: Annotated[UploadFile, File()],
    sheet_name: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table(db, dataset_id, table_id)
    template_code = _table_pipeline_code(db, table)
    if template_code not in {
        "document_standard",
        "ocr_standard",
        "media_standard",
    }:
        raise HTTPException(
            status_code=400,
            detail="单条文件替换仅适用于文档、OCR 和媒体记录；表格部分数据请使用批量修改",
        )
    record = _current_record_by_identifier(
        db,
        dataset_id=dataset_id,
        table=table,
        identifier=record_id,
    )
    filename = safe_upload_filename(file.filename or "", "replacement")
    content = await file.read()
    if not content:
        raise HTTPException(status_code=400, detail="替换文件为空")
    inspection, selected_sheet = _inspect_replacement_file(
        filename,
        content,
        sheet_name,
    )
    file_type = str(inspection.get("file_type") or "")
    allowed = (
        {"document", "pdf", "txt"}
        if template_code == "document_standard"
        else {"image", "pdf"}
        if template_code == "ocr_standard"
        else {"image", "video"}
    )
    if file_type not in allowed:
        raise HTTPException(
            status_code=400,
            detail=f"当前表不能替换为 {file_type or '未知'} 文件",
        )
    try:
        preview = preview_replacement_pipeline(
            db,
            dataset=_require_dataset(db, dataset_id),
            target_table=table,
            filename=filename,
            content=content,
            template_code=template_code,
            source_context={
                "sheet_name": selected_sheet,
                "sheet_names": [selected_sheet] if selected_sheet else [],
            },
            inspection_override=inspection,
        )
    except HTTPException:
        raise
    except Exception as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "record_id": str(record.get("id") or ""),
        "stable_record_id": str(record.get("stable_record_id") or ""),
        "filename": filename,
        **preview,
    }


@router.post(
    "/datasets/{dataset_id}/tables/{table_id}/replace-file/preview"
)
async def preview_dataset_table_file_replacement(
    dataset_id: str,
    table_id: str,
    request: Request,
    file: Annotated[UploadFile, File()],
    sheet_name: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table(db, dataset_id, table_id)
    filename = safe_upload_filename(file.filename or "", "replacement")
    content = await file.read()
    if not content:
        raise HTTPException(status_code=400, detail="替换文件为空")
    inspection, selected_sheet = _inspect_replacement_file(
        filename,
        content,
        sheet_name,
    )
    template_code = _table_pipeline_code(db, table)
    try:
        preview = preview_replacement_pipeline(
            db,
            dataset=_require_dataset(db, dataset_id),
            target_table=table,
            filename=filename,
            content=content,
            template_code=template_code,
            source_context={
                "sheet_name": selected_sheet,
                "sheet_names": [selected_sheet] if selected_sheet else [],
            },
            inspection_override=inspection,
        )
    except HTTPException:
        raise
    except Exception as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "filename": filename,
        "sheet_name": selected_sheet,
        **preview,
    }


@router.post(
    "/datasets/{dataset_id}/tables/{table_id}/records/{record_id}/replace-file"
)
async def replace_dataset_table_record_file(
    dataset_id: str,
    table_id: str,
    record_id: str,
    request: Request,
    file: Annotated[UploadFile, File()],
    reason: Annotated[str, Form(max_length=1000)] = "",
    expected_current_run_id: Annotated[str, Form()] = "",
    confirm: Annotated[bool, Form()] = True,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table(db, dataset_id, table_id)
    if not confirm:
        raise HTTPException(status_code=400, detail="替换文件需要明确确认")
    if expected_current_run_id and table.current_run_id != expected_current_run_id:
        raise HTTPException(status_code=409, detail="当前版本已变化，请刷新后重试")
    template_code = _table_pipeline_code(db, table)
    if template_code not in {
        "document_standard",
        "ocr_standard",
        "media_standard",
    }:
        raise HTTPException(
            status_code=400,
            detail="单条文件替换仅适用于文档、OCR 和媒体记录；表格部分数据请使用批量修改",
        )
    record = _current_record_by_identifier(
        db,
        dataset_id=dataset_id,
        table=table,
        identifier=record_id,
    )
    filename = safe_upload_filename(file.filename or "", "replacement")
    effective_reason = reason.strip() or f"上传覆盖：{filename}"[:1000]
    content = await file.read()
    if not content:
        raise HTTPException(status_code=400, detail="替换文件为空")
    try:
        inspection = inspect_file(filename, content)
    except Exception as error:
        raise HTTPException(
            status_code=422,
            detail=f"替换文件无法识别：{type(error).__name__}: {error}",
        ) from error
    file_type = str(inspection.get("file_type") or "")
    allowed = (
        {"document", "pdf", "txt"}
        if template_code == "document_standard"
        else {"image", "pdf"}
        if template_code == "ocr_standard"
        else {"image", "video"}
    )
    if file_type not in allowed:
        raise HTTPException(
            status_code=400,
            detail=f"当前表不能替换为 {file_type or '未知'} 文件",
        )
    try:
        match_or_create_dataset_table(
            db,
            dataset=_require_dataset(db, dataset_id),
            inspection=inspection,
            filename=filename,
            template_code=template_code,
            explicit_table_id=table.id,
            ambiguous_policy="error",
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error

    new_sha256 = content_fingerprint(content)
    record_payload = dict(record.get("payload") or {})
    target_document_id = str(
        record_payload.get("documentId")
        or record_payload.get("document_id")
        or ""
    )
    group_records: list[dict[str, Any]] = []
    page = 1
    while True:
        existing = _page_table_records(
            db,
            dataset_id=dataset_id,
            table=table,
            page=page,
            page_size=200,
            q="",
            run_id="",
        )
        for item in existing["items"]:
            payload = item.get("payload") or {}
            item_document_id = str(
                payload.get("documentId")
                or payload.get("document_id")
                or ""
            )
            if (
                str(item.get("id") or "") == str(record.get("id") or "")
                or (
                    target_document_id
                    and item_document_id == target_document_id
                )
            ):
                group_records.append(item)
                continue
            if new_sha256 in {
                str(payload.get("fileSha256") or ""),
                str(payload.get("sha256") or ""),
                str(item.get("fingerprint") or ""),
            }:
                raise HTTPException(
                    status_code=409,
                    detail="替换文件内容与当前表其他记录重复",
                )
        if page * 200 >= int(existing["total"]):
            break
        page += 1
    if not any(
        str(item.get("id") or "") == str(record.get("id") or "")
        for item in group_records
    ):
        group_records.append(record)

    def _group_sort_key(item: dict[str, Any]) -> tuple[int, str]:
        payload = item.get("payload") or {}
        raw_index = (
            payload.get("page_number")
            if template_code == "ocr_standard"
            else payload.get("chunkIndex")
        )
        if raw_index is None and template_code == "ocr_standard":
            raw_index = payload.get("pageIndex")
        try:
            numeric_index = int(raw_index)
        except (TypeError, ValueError):
            numeric_index = 0
        return numeric_index, str(item.get("id") or "")

    group_records.sort(key=_group_sort_key)
    replace_record_identities = [
        str(
            item.get("record_key")
            or item.get("fingerprint")
            or item.get("id")
            or ""
        )
        for item in group_records
        if str(
            item.get("record_key")
            or item.get("fingerprint")
            or item.get("id")
            or ""
        )
    ]

    target_run = db.get(IngestionRun, str(record.get("run_id") or ""))
    source_object = str(
        record.get("source_object")
        or (target_run.source_object if target_run is not None else "")
        or (target_run.original_name if target_run is not None else "")
        or table.display_name
    )
    stable_id = str(record.get("stable_record_id") or record.get("id") or "")
    context = {
        "kind": "version_management",
        "action": "replace_file",
        "reason": effective_reason,
        "replace_source_object": True,
        "replace_record_id": str(record.get("id") or ""),
        "replace_source_object_value": source_object,
        "replace_fingerprint": str(record.get("fingerprint") or ""),
        "replace_document_id": str(
            record_payload.get("documentId")
            or record_payload.get("document_id")
            or stable_id
        ),
        "replace_media_id": str(
            record_payload.get("mediaId")
            or record_payload.get("media_id")
            or stable_id
        ),
        "replace_record_identities": replace_record_identities,
    }
    try:
        run = create_ingestion_run(
            db,
            filename=filename,
            content=content,
            dataset_id=dataset_id,
            table_id=table.id,
            template_code=template_code,
            source_id=target_run.source_id if target_run is not None else None,
            space_id=current_space_id(request),
            source_object=source_object,
            resource_key=(
                target_run.resource_key if target_run is not None else ""
            ),
            member_key=(
                target_run.member_key if target_run is not None else ""
            ),
            source_context=context,
            inspection_override=inspection,
        )
    except Exception as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    run.operation_type = "replace"
    run.change_reason = effective_reason
    if run.batch is not None:
        run.batch.source = "version_management"
    db.commit()
    await run_in_threadpool(
        run_pipeline,
        run.id,
        current_space_id(request),
    )
    db.expire_all()
    run = db.get(IngestionRun, run.id)
    if run is None:
        raise HTTPException(status_code=500, detail="替换任务记录丢失")
    if run.status != "success":
        raise HTTPException(
            status_code=502,
            detail=run.error_message or "替换文件失败",
        )
    refreshed_table = db.get(DatasetTable, table.id)
    if refreshed_table is not None:
        refreshed_table.source_metadata = {
            **dict(refreshed_table.source_metadata or {}),
            "manual_override": True,
        }
        db.commit()
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "record_id": str(record.get("id") or ""),
        "stable_record_id": stable_id,
        "run_id": run.id,
        "version_number": run.version_number,
        "dataset_version_number": run.dataset_version_number,
        "no_change": int(run.version_number or 0) <= 0,
        "deleted_count": int(run.deleted_count or 0),
    }


@router.post("/datasets/{dataset_id}/tables/{table_id}/replace-file")
async def replace_dataset_table_file(
    dataset_id: str,
    table_id: str,
    request: Request,
    file: Annotated[UploadFile, File()],
    reason: Annotated[str, Form(max_length=1000)] = "",
    expected_current_run_id: Annotated[str, Form()] = "",
    confirm: Annotated[bool, Form()] = True,
    sheet_name: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table(db, dataset_id, table_id)
    if not confirm:
        raise HTTPException(status_code=400, detail="整表覆盖需要明确确认")
    if expected_current_run_id and table.current_run_id != expected_current_run_id:
        raise HTTPException(status_code=409, detail="当前版本已变化，请刷新后重试")
    filename = safe_upload_filename(file.filename or "", "replacement")
    content = await file.read()
    if not content:
        raise HTTPException(status_code=400, detail="替换文件为空")
    try:
        inspection = inspect_file(filename, content)
    except Exception as error:
        raise HTTPException(
            status_code=422,
            detail=f"替换文件无法识别：{type(error).__name__}: {error}",
        ) from error
    effective_inspection = inspection
    if inspection.get("file_type") == "excel":
        sheets = [
            item
            for item in (inspection.get("sheets") or [])
            if isinstance(item, dict)
        ]
        visible = [
            item
            for item in sheets
            if str(item.get("state") or "visible") == "visible"
        ]
        if not sheet_name and len(visible) == 1:
            sheet_name = str(visible[0].get("name") or "")
        if not sheet_name and len(visible) > 1:
            raise HTTPException(
                status_code=409,
                detail="工作簿包含多个工作表，覆盖单张表时必须指定 sheet_name",
            )
        selected = next(
            (
                item
                for item in sheets
                if str(item.get("name") or "") == sheet_name
            ),
            None,
        )
        if selected is None:
            raise HTTPException(status_code=400, detail="指定的工作表不存在")
        effective_inspection = {
            **inspection,
            "columns": list(selected.get("columns") or []),
            "rows": list(selected.get("rows") or []),
            "metadata": (
                selected.get("metadata")
                if isinstance(selected.get("metadata"), dict)
                else {}
            ),
            "sheet_name": sheet_name,
        }
    sheet_suffix = f"（工作表 {sheet_name}）" if sheet_name else ""
    effective_reason = (
        reason.strip()
        or f"上传覆盖整表：{filename}{sheet_suffix}"[:1000]
    )
    template_code = _table_pipeline_code(db, table)
    try:
        match_or_create_dataset_table(
            db,
            dataset=_require_dataset(db, dataset_id),
            inspection=effective_inspection,
            filename=filename,
            template_code=template_code,
            explicit_table_id=table.id,
            ambiguous_policy="error",
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    context = {
        "kind": "version_management",
        "action": "replace_table",
        "reason": effective_reason,
        "replace_table_current": True,
        "sheet_name": sheet_name,
        "sheet_names": [sheet_name] if sheet_name else [],
    }
    try:
        run = create_ingestion_run(
            db,
            filename=filename,
            content=content,
            dataset_id=dataset_id,
            table_id=table.id,
            template_code=template_code,
            space_id=current_space_id(request),
            source_object=filename,
            source_context=context,
            inspection_override=effective_inspection,
        )
    except Exception as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    run.operation_type = "replace"
    run.change_reason = effective_reason
    if run.batch is not None:
        run.batch.source = "version_management"
    db.commit()
    await run_in_threadpool(
        run_pipeline,
        run.id,
        current_space_id(request),
    )
    db.expire_all()
    run = db.get(IngestionRun, run.id)
    if run is None:
        raise HTTPException(status_code=500, detail="替换任务记录丢失")
    if run.status != "success":
        raise HTTPException(
            status_code=502,
            detail=run.error_message or "整表替换失败",
        )
    refreshed_table = db.get(DatasetTable, table.id)
    if refreshed_table is not None:
        refreshed_table.source_metadata = {
            **dict(refreshed_table.source_metadata or {}),
            "manual_override": True,
        }
        db.commit()
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "run_id": run.id,
        "version_number": run.version_number,
        "dataset_version_number": run.dataset_version_number,
        "inserted_count": run.inserted_count,
        "updated_count": run.updated_count,
        "deleted_count": run.deleted_count,
        "no_change": int(run.version_number or 0) <= 0,
    }


@router.delete(
    "/datasets/{dataset_id}/tables/{table_id}/records/{record_id}",
)
def dataset_table_record_delete(
    dataset_id: str,
    table_id: str,
    record_id: str,
    request: Request,
    reason: Annotated[str, Query(min_length=1, max_length=1000)] = "删除当前记录",
    expected_current_run_id: Annotated[str, Query()] = "",
    permanent: Annotated[bool, Query()] = False,
    confirm: Annotated[bool, Query()] = True,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table(db, dataset_id, table_id)
    try:
        result = delete_table_records(
            db,
            table=table,
            identifiers=[record_id],
            expected_current_run_id=expected_current_run_id,
            reason=reason,
            actor=_actor(request),
            confirm=confirm,
            permanent=permanent,
        )
    except VersionConflictError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        **result,
    }


@router.get("/datasets/{dataset_id}/tables/{table_id}/versions")
def dataset_table_versions(
    dataset_id: str,
    table_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table_history(db, dataset_id, table_id)
    runs = ordered_models(
        db,
        select(IngestionRun).where(IngestionRun.table_id == table.id),
        model=IngestionRun,
        order_by=(
            IngestionRun.created_at.desc(),
            IngestionRun.id.desc(),
        ),
    )
    snapshot_counts = dict(
        db.execute(
            select(
                DatasetRecordSnapshot.run_id,
                func.count(DatasetRecordSnapshot.id),
            )
            .where(DatasetRecordSnapshot.table_id == table.id)
            .group_by(DatasetRecordSnapshot.run_id)
        ).all()
    )
    items: list[dict[str, Any]] = []
    for group in _group_version_runs(runs):
        representative = group["representative"]
        group_runs = sorted(
            group["runs"],
            key=lambda item: (item.created_at, item.id),
        )
        file_names = _version_group_files(group_runs)
        is_current = any(bool(item.is_current) for item in group_runs)
        snapshot_count = int(snapshot_counts.get(representative.id, 0))
        items.append(
            {
                "id": representative.id,
                "run_id": representative.id,
                "dataset_id": representative.dataset_id,
                "table_id": table.id,
                "table_name": table.display_name,
                "batch_id": representative.batch_id or "",
                "status": representative.status,
                "version_number": representative.version_number,
                "dataset_version_number": representative.dataset_version_number,
                "is_current": is_current,
                "resource_key": str(representative.resource_key or ""),
                "member_key": str(representative.member_key or ""),
                "template_code": representative.template_code,
                "original_name": representative.original_name,
                "source_object": str(representative.source_object or ""),
                "file_names": file_names,
                "file_count": len(file_names),
                "inserted_count": sum(
                    int(item.inserted_count or 0) for item in group_runs
                ),
                "updated_count": sum(
                    int(item.updated_count or 0) for item in group_runs
                ),
                "duplicate_count": sum(
                    int(item.duplicate_count or 0) for item in group_runs
                ),
                "deleted_count": sum(
                    int(item.deleted_count or 0) for item in group_runs
                ),
                "error_count": sum(
                    int(item.error_count or 0) for item in group_runs
                ),
                "operation_type": str(representative.operation_type or "ingest"),
                "change_reason": str(representative.change_reason or ""),
                "snapshot_record_count": snapshot_count,
                "can_restore": bool(
                    representative.status == "success"
                    and (is_current or snapshot_count > 0)
                ),
                "restored_from_run_id": str(
                    representative.restored_from_run_id or ""
                ),
                "restore_mode": str(representative.restore_mode or ""),
                "created_at": group_runs[0].created_at,
                "started_at": next(
                    (
                        item.started_at
                        for item in group_runs
                        if item.started_at is not None
                    ),
                    None,
                ),
                "finished_at": next(
                    (
                        item.finished_at
                        for item in reversed(group_runs)
                        if item.finished_at is not None
                    ),
                    None,
                ),
                "error_message": _version_group_error(group_runs),
                "run_ids": [item.id for item in group_runs],
            }
        )
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        "current_run_id": table.current_run_id,
        "current_version_number": table.current_version_number,
        "table_revision": table.table_revision,
        "items": items,
    }


@router.get("/datasets/{dataset_id}/tables/{table_id}/versions/compare")
def dataset_table_version_compare(
    dataset_id: str,
    table_id: str,
    left_run_id: Annotated[str, Query(min_length=1)],
    right_run_id: Annotated[str, Query(min_length=1)],
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table_history(db, dataset_id, table_id)
    left_run = db.get(IngestionRun, left_run_id)
    right_run = db.get(IngestionRun, right_run_id)
    if (
        left_run is None
        or left_run.table_id != table.id
        or right_run is None
        or right_run.table_id != table.id
    ):
        raise HTTPException(status_code=404, detail="对比版本不存在或不属于当前表")
    left_records = load_version_snapshot(db, table, left_run.id)
    right_records = load_version_snapshot(db, table, right_run.id)
    comparison = compare_record_sets(left_records, right_records)
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        "left_run_id": left_run.id,
        "left_version_number": left_run.version_number,
        "right_run_id": right_run.id,
        "right_version_number": right_run.version_number,
        **comparison,
    }


@router.get(
    "/datasets/{dataset_id}/tables/{table_id}/versions/{run_id}/restore-preview"
)
def dataset_table_restore_preview(
    dataset_id: str,
    table_id: str,
    run_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table_history(db, dataset_id, table_id)
    target_run = db.get(IngestionRun, run_id)
    if target_run is None or target_run.table_id != table.id:
        raise HTTPException(status_code=404, detail="历史版本不存在或不属于当前表")
    return restore_preview(
        db,
        table=table,
        target_run=target_run,
    )


@router.post(
    "/datasets/{dataset_id}/tables/{table_id}/versions/{run_id}/restore"
)
def dataset_table_restore(
    dataset_id: str,
    table_id: str,
    run_id: str,
    payload: VersionRestoreRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table_history(db, dataset_id, table_id)
    target_run = db.get(IngestionRun, run_id)
    if target_run is None or target_run.table_id != table.id:
        raise HTTPException(status_code=404, detail="历史版本不存在或不属于当前表")
    try:
        result = restore_table_version(
            db,
            table=table,
            target_run=target_run,
            expected_current_run_id=payload.expected_current_run_id,
            reason=payload.reason,
            confirm=payload.confirm,
            actor=_actor(request),
        )
    except VersionConflictError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        **result,
    }


@router.get("/datasets/{dataset_id}/tables/{table_id}/versions/{run_id}")
def dataset_table_version_detail(
    dataset_id: str,
    table_id: str,
    run_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table_history(db, dataset_id, table_id)
    run = db.get(IngestionRun, run_id)
    if run is None or run.table_id != table.id:
        raise HTTPException(status_code=404, detail="版本不存在或不属于当前表")
    run_current = resolve_version_group_current_flags(db, [run]).get(
        run.id,
        bool(run.is_current),
    )
    return {
        "id": run.id,
        "run_id": run.id,
        "dataset_id": dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        "status": run.status,
        "version_number": run.version_number,
        "is_current": run_current,
        "resource_key": str(run.resource_key or ""),
        "member_key": str(run.member_key or ""),
        "template_code": run.template_code,
        "pipeline_signature": str(run.pipeline_signature or ""),
        "original_name": run.original_name,
        "source_object": str(run.source_object or ""),
        "inserted_count": run.inserted_count,
        "updated_count": run.updated_count,
        "duplicate_count": run.duplicate_count,
        "error_count": run.error_count,
        "restored_from_run_id": str(run.restored_from_run_id or ""),
        "restore_mode": str(run.restore_mode or ""),
        "raw_snapshot_path": str(run.raw_snapshot_path or ""),
        "raw_snapshot_status": str(run.raw_snapshot_status or ""),
        "created_at": run.created_at,
        "started_at": run.started_at,
        "finished_at": run.finished_at,
        "error_message": str(run.error_message or ""),
    }


@router.get("/datasets/{dataset_id}/tables/{table_id}/versions/{run_id}/records")
def dataset_table_version_records(
    dataset_id: str,
    table_id: str,
    run_id: str,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table_history(db, dataset_id, table_id)
    run = db.get(IngestionRun, run_id)
    if run is None or run.table_id != table.id:
        raise HTTPException(status_code=404, detail="版本不存在或不属于当前表")
    snapshot_query = select(DatasetRecordSnapshot).where(
        DatasetRecordSnapshot.table_id == table.id,
        DatasetRecordSnapshot.run_id == run.id,
    )
    snapshot_total = int(
        db.scalar(
            select(func.count(DatasetRecordSnapshot.id)).where(
                DatasetRecordSnapshot.table_id == table.id,
                DatasetRecordSnapshot.run_id == run.id,
            )
        )
        or 0
    )
    if snapshot_total:
        snapshots = ordered_models(
            db,
            snapshot_query,
            model=DatasetRecordSnapshot,
            order_by=(
                DatasetRecordSnapshot.created_at.desc(),
                DatasetRecordSnapshot.id.desc(),
            ),
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        return {
            "total": snapshot_total,
            "page": page,
            "page_size": page_size,
            "source": "snapshot",
            "table_id": table.id,
            "table": table_serializable(table),
            "run_id": run.id,
            "items": [
                {
                    "id": item.record_id or item.id,
                    "dataset_id": dataset_id,
                    "table_id": table.id,
                    "run_id": item.run_id,
                    "fingerprint": item.fingerprint,
                    "record_key": item.record_key,
                    "data_type": item.data_type,
                    "payload": display_record_payload(item.payload or {}),
                    "raw_locator": item.raw_locator or {},
                    "source_id": item.source_id,
                    "source_object": str(item.source_object or ""),
                    "source_locator": item.source_locator or {},
                    "asset_path": item.asset_path,
                    "change_type": item.change_type,
                    "stable_record_id": stable_record_id_for_table(
                        dataset_id=dataset_id,
                        table=table,
                        fingerprint=item.fingerprint,
                        record_key=item.record_key,
                    ),
                }
                for item in snapshots
            ],
        }
    # Legacy runs do not have snapshots; expose their directly written rows.
    payload = _page_table_records(
        db,
        dataset_id=dataset_id,
        table=table,
        page=page,
        page_size=page_size,
        q="",
        run_id=run.id,
    )
    payload["source"] = "legacy_run"
    payload["run_id"] = run.id
    payload["table"] = table_serializable(table)
    return payload


@router.get("/datasets/{dataset_id}/versions")
def dataset_versions_summary(
    dataset_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    dataset = _require_dataset(db, dataset_id)
    tables = tables_for_dataset(db, dataset_id, include_deleted=True)
    table_ids = [table.id for table in tables]
    runs = ordered_models(
        db,
        select(IngestionRun).where(
                IngestionRun.dataset_id == dataset_id,
                or_(
                    IngestionRun.table_id.is_(None),
                    IngestionRun.table_id == "",
                    IngestionRun.table_id.in_(table_ids),
                ),
        ),
        model=IngestionRun,
        order_by=(
            IngestionRun.created_at.desc(),
            IngestionRun.id.desc(),
        ),
    )
    by_id = {table.id: table for table in tables}
    current_flags = resolve_version_group_current_flags(db, runs)
    return {
        "dataset_id": dataset_id,
        "current_version_number": dataset.current_version_number,
        "table_count": len(tables),
        "active_table_count": sum(
            1
            for table in tables
            if str(table.lifecycle_status or "active") != "deleted"
        ),
        "items": [
            {
                "run_id": run.id,
                "dataset_id": dataset_id,
                "table_id": run.table_id or "",
                "table_name": (
                    by_id[run.table_id].display_name
                    if run.table_id in by_id
                    else ""
                ),
                "status": run.status,
                "version_number": run.version_number,
                "dataset_version_number": run.dataset_version_number,
                "is_current": current_flags.get(
                    run.id,
                    bool(run.is_current),
                ),
                "template_code": run.template_code,
                "original_name": run.original_name,
                "inserted_count": run.inserted_count,
                "updated_count": run.updated_count,
                "duplicate_count": run.duplicate_count,
                "deleted_count": run.deleted_count,
                "error_count": run.error_count,
                "operation_type": str(run.operation_type or "ingest"),
                "change_reason": str(run.change_reason or ""),
                "created_at": run.created_at,
                "finished_at": run.finished_at,
            }
            for run in runs
        ],
    }
