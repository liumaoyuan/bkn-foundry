# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import Response
from sqlalchemy import func, inspect, select
from sqlalchemy.orm import Session

from .database import SessionLocal, current_space_id, get_db
from .dataset_table_service import (
    create_dataset_table_record,
    delete_dataset_table,
    normalize_table_display_name,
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
from .instance_mount_service import mark_table_mounts_stale
from .models import (
    Dataset,
    DatasetRecord,
    DatasetRecordRevision,
    DatasetRecordSnapshot,
    DatasetTable,
    DatasetTablePublication,
    IngestionRun,
    new_id,
)
from .record_storage import (
    count_dedicated_records,
    dedicated_record_by_id,
    page_dedicated_records,
    sample_dedicated_records,
)
from .schemas import (
    DatasetOut,
    DatasetSchemaOut,
    DatasetTableCreate,
    DatasetTableMatchPreviewRequest,
    DatasetTableOut,
    DatasetTableUpdate,
    VersionRestoreRequest,
)
from .storage import storage
from .table_record_service import (
    compare_record_sets,
    load_version_snapshot,
)
from .version_service import (
    VersionConflictError,
    restore_preview,
    restore_table_version,
    write_audit_log,
)


router = APIRouter(prefix="/api", tags=["dataset-tables"])


def _actor(request: Request) -> str:
    caller = getattr(request.state, "caller", None)
    subject = str(getattr(caller, "subject", "") or "").strip()
    return subject or "system:data-ingestion"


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


def _table_filter_id(table: DatasetTable) -> str:
    if table.is_default or table.legacy_dataset_id:
        return ""
    return table.id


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
    records = list(
        db.scalars(
            query.order_by(
                DatasetRecord.created_at.desc(),
                DatasetRecord.id.desc(),
            ).limit(sample_size)
        ).all()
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
    records = list(
        db.scalars(
            statement.order_by(
                DatasetRecord.created_at.desc(),
                DatasetRecord.id.desc(),
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
        ).all()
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
            "payload": record.payload or {},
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
    dataset_id: Annotated[str | None, Query()] = None,
    table_id: Annotated[str | None, Query()] = None,
    scope: Annotated[str | None, Query()] = None,
    source_type: Annotated[str | None, Query()] = None,
    started_after: Annotated[str | None, Query()] = None,
    started_before: Annotated[str | None, Query()] = None,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    statement = (
        select(IngestionRun)
        .join(DatasetTable, DatasetTable.id == IngestionRun.table_id)
        .where(IngestionRun.table_id != "")
        .order_by(
            IngestionRun.created_at.desc(),
            IngestionRun.id.desc(),
        )
    )
    if dataset_id:
        statement = statement.where(IngestionRun.dataset_id == dataset_id)
    if table_id:
        statement = statement.where(IngestionRun.table_id == table_id)
    runs = list(db.scalars(statement).all())

    def parse_time(value: str | None) -> datetime | None:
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

    lower = parse_time(started_after)
    upper = parse_time(started_before)

    def source_kind(run: IngestionRun) -> str:
        context = dict(run.source_context or {})
        raw = str(context.get("source_kind") or context.get("kind") or "").casefold()
        if run.template_code == "ocr_standard":
            return "ocr"
        if run.template_code == "structured_standard":
            return "structured"
        if raw in {"auto_scan", "scan"}:
            return "auto_scan"
        if raw in {"database", "api"}:
            return raw
        if raw == "agent" or context.get("agent_session_id"):
            return "agent"
        return "upload"

    normalized_scope = str(scope or "").strip().casefold()
    normalized_source = str(source_type or "").strip().casefold()

    def matches(run: IngestionRun) -> bool:
        if normalized_scope == "current" and not run.is_current:
            return False
        if normalized_scope == "history" and (
            run.is_current or run.status != "success"
        ):
            return False
        if normalized_scope == "failed" and run.status != "failed":
            return False
        if normalized_scope == "duplicate" and int(run.duplicate_count or 0) <= 0:
            return False
        if normalized_source and source_kind(run) != normalized_source:
            return False
        created = run.started_at or run.created_at
        if lower is not None and created is not None and created < lower:
            return False
        if upper is not None and created is not None and created > upper:
            return False
        return True

    filtered = [run for run in runs if matches(run)]
    table_ids = {run.table_id for run in filtered if run.table_id}
    tables = {
        table.id: table
        for table in db.scalars(
            select(DatasetTable).where(DatasetTable.id.in_(table_ids))
        ).all()
    } if table_ids else {}
    dataset_ids = {run.dataset_id for run in filtered if run.dataset_id}
    datasets = {
        dataset.id: dataset
        for dataset in db.scalars(
            select(Dataset).where(Dataset.id.in_(dataset_ids))
        ).all()
    } if dataset_ids else {}
    offset = (page - 1) * page_size
    current_count = sum(1 for run in runs if run.is_current)
    history_count = sum(
        1 for run in runs if not run.is_current and run.status == "success"
    )
    duplicate_skips = sum(int(run.duplicate_count or 0) for run in runs)
    latest = max((run.finished_at or run.created_at for run in runs), default=None)
    return {
        "items": [
            {
                "id": run.id,
                "run_id": run.id,
                "dataset_id": run.dataset_id,
                "dataset_name": datasets.get(run.dataset_id).name
                if run.dataset_id in datasets
                else "",
                "table_id": run.table_id,
                "table_name": tables.get(run.table_id).display_name
                if run.table_id in tables
                else "",
                "batch_id": run.batch_id,
                "status": run.status,
                "version_number": run.version_number,
                "is_current": run.is_current,
                "resource_key": run.resource_key,
                "member_key": run.member_key,
                "template_code": run.template_code,
                "pipeline_signature": run.pipeline_signature,
                "original_name": run.original_name,
                "source_object": run.source_object,
                "source_type": source_kind(run),
                "inserted_count": run.inserted_count,
                "updated_count": run.updated_count,
                "duplicate_count": run.duplicate_count,
                "error_count": run.error_count,
                "restored_from_run_id": run.restored_from_run_id,
                "restore_mode": run.restore_mode,
                "raw_snapshot_path": run.raw_snapshot_path,
                "raw_snapshot_status": run.raw_snapshot_status,
                "created_at": run.created_at,
                "started_at": run.started_at,
                "finished_at": run.finished_at,
                "error_message": run.error_message,
            }
            for run in filtered[offset : offset + page_size]
        ],
        "total": len(filtered),
        "page": page,
        "page_size": page_size,
        "stats": {
            "datasets_with_versions": len(
                {run.dataset_id for run in runs if run.version_number}
            ),
            "current_versions": current_count,
            "history_versions": history_count,
            "duplicate_skips": duplicate_skips,
            "latest_updated_at": latest,
        },
    }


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
    dataset_row = db.get(Dataset, table.dataset_id)
    deleted_dataset_id = table.dataset_id
    deleted_table_id = table.id
    paths = delete_dataset_table(db, table)
    if dataset_row is not None:
        dataset_row.record_count = int(
            db.scalar(
                select(func.coalesce(func.sum(DatasetTable.record_count), 0))
                .where(DatasetTable.dataset_id == dataset_row.id)
            )
            or 0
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
            "display_name": table.display_name,
            "physical_table": table.physical_table,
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
    latest_run = db.scalar(
        select(IngestionRun)
        .where(IngestionRun.table_id == table.id)
        .order_by(IngestionRun.created_at.desc())
        .limit(1)
    )
    quality = build_quality_report(
        samples,
        total_records=total,
        primary_key_fields=list(table.upsert_keys or []),
        duplicate_count=latest_run.duplicate_count if latest_run else 0,
        error_count=latest_run.error_count if latest_run else 0,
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
        payload["run"] = {
            "id": run.id,
            "status": run.status,
            "version_number": run.version_number,
            "is_current": run.is_current,
            "restored_from_run_id": run.restored_from_run_id,
            "restore_mode": run.restore_mode,
            "batch_id": run.batch_id,
            "template_code": run.template_code,
            "pipeline_signature": run.pipeline_signature,
            "created_at": run.created_at,
            "finished_at": run.finished_at,
        }
    revisions = list(
        db.scalars(
            select(DatasetRecordRevision)
            .where(
                DatasetRecordRevision.table_id == table.id,
                DatasetRecordRevision.record_id == record_id,
            )
            .order_by(DatasetRecordRevision.created_at.desc())
        ).all()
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


@router.get("/datasets/{dataset_id}/tables/{table_id}/versions")
def dataset_table_versions(
    dataset_id: str,
    table_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table(db, dataset_id, table_id)
    runs = list(
        db.scalars(
            select(IngestionRun)
            .where(IngestionRun.table_id == table.id)
            .order_by(
                IngestionRun.created_at.desc(),
                IngestionRun.id.desc(),
            )
        ).all()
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
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        "current_run_id": table.current_run_id,
        "current_version_number": table.current_version_number,
        "table_revision": table.table_revision,
        "items": [
            {
                "id": run.id,
                "run_id": run.id,
                "dataset_id": run.dataset_id,
                "table_id": table.id,
                "table_name": table.display_name,
                "status": run.status,
                "version_number": run.version_number,
                "is_current": run.is_current,
                "resource_key": run.resource_key,
                "member_key": run.member_key,
                "template_code": run.template_code,
                "original_name": run.original_name,
                "source_object": run.source_object,
                "inserted_count": run.inserted_count,
                "updated_count": run.updated_count,
                "duplicate_count": run.duplicate_count,
                "error_count": run.error_count,
                "snapshot_record_count": int(snapshot_counts.get(run.id, 0)),
                "can_restore": bool(
                    run.status == "success"
                    and (
                        run.is_current
                        or int(snapshot_counts.get(run.id, 0)) > 0
                    )
                ),
                "restored_from_run_id": run.restored_from_run_id,
                "restore_mode": run.restore_mode,
                "created_at": run.created_at,
                "started_at": run.started_at,
                "finished_at": run.finished_at,
                "error_message": run.error_message,
            }
            for run in runs
        ],
    }


@router.get("/datasets/{dataset_id}/tables/{table_id}/versions/compare")
def dataset_table_version_compare(
    dataset_id: str,
    table_id: str,
    left_run_id: Annotated[str, Query(min_length=1)],
    right_run_id: Annotated[str, Query(min_length=1)],
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table = _require_table(db, dataset_id, table_id)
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
    table = _require_table(db, dataset_id, table_id)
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
    table = _require_table(db, dataset_id, table_id)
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
    table = _require_table(db, dataset_id, table_id)
    run = db.get(IngestionRun, run_id)
    if run is None or run.table_id != table.id:
        raise HTTPException(status_code=404, detail="版本不存在或不属于当前表")
    return {
        "id": run.id,
        "run_id": run.id,
        "dataset_id": dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        "status": run.status,
        "version_number": run.version_number,
        "is_current": run.is_current,
        "resource_key": run.resource_key,
        "member_key": run.member_key,
        "template_code": run.template_code,
        "pipeline_signature": run.pipeline_signature,
        "original_name": run.original_name,
        "source_object": run.source_object,
        "inserted_count": run.inserted_count,
        "updated_count": run.updated_count,
        "duplicate_count": run.duplicate_count,
        "error_count": run.error_count,
        "restored_from_run_id": run.restored_from_run_id,
        "restore_mode": run.restore_mode,
        "raw_snapshot_path": run.raw_snapshot_path,
        "raw_snapshot_status": run.raw_snapshot_status,
        "created_at": run.created_at,
        "started_at": run.started_at,
        "finished_at": run.finished_at,
        "error_message": run.error_message,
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
    table = _require_table(db, dataset_id, table_id)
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
        snapshots = list(
            db.scalars(
                snapshot_query.order_by(
                    DatasetRecordSnapshot.created_at.desc(),
                    DatasetRecordSnapshot.id.desc(),
                )
                .offset((page - 1) * page_size)
                .limit(page_size)
            ).all()
        )
        return {
            "total": snapshot_total,
            "page": page,
            "page_size": page_size,
            "source": "snapshot",
            "table_id": table.id,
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
                    "payload": item.payload or {},
                    "raw_locator": item.raw_locator or {},
                    "source_id": item.source_id,
                    "source_object": item.source_object,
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
    return payload


@router.get("/datasets/{dataset_id}/versions")
def dataset_versions_summary(
    dataset_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _require_dataset(db, dataset_id)
    tables = tables_for_dataset(db, dataset_id)
    table_ids = [table.id for table in tables]
    runs = (
        list(
            db.scalars(
                select(IngestionRun)
                .where(IngestionRun.table_id.in_(table_ids))
                .order_by(
                    IngestionRun.created_at.desc(),
                    IngestionRun.id.desc(),
                )
            ).all()
        )
        if table_ids
        else []
    )
    by_id = {table.id: table for table in tables}
    return {
        "dataset_id": dataset_id,
        "table_count": len(tables),
        "items": [
            {
                "run_id": run.id,
                "dataset_id": dataset_id,
                "table_id": run.table_id,
                "table_name": (
                    by_id[run.table_id].display_name
                    if run.table_id in by_id
                    else ""
                ),
                "status": run.status,
                "version_number": run.version_number,
                "is_current": run.is_current,
                "template_code": run.template_code,
                "original_name": run.original_name,
                "inserted_count": run.inserted_count,
                "updated_count": run.updated_count,
                "duplicate_count": run.duplicate_count,
                "error_count": run.error_count,
                "created_at": run.created_at,
                "finished_at": run.finished_at,
            }
            for run in runs
        ],
    }
