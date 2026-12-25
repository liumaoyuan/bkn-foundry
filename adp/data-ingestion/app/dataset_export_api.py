# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request
from fastapi.responses import FileResponse
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .database import current_space_id, get_db
from .bulk_batch_service import (
    append_bulk_items,
    create_bulk_batch,
    refresh_batch_state,
)
from .dataset_table_service import resolve_dataset_table, tables_for_dataset
from .dataset_export_service import (
    cleanup_expired_dataset_exports,
    run_dataset_export_task,
    serialize_dataset_export,
)
from .models import BulkBatch, BulkBatchItem, Dataset, DatasetExportTask, utc_now
from .query_safety import ordered_models
from .schemas import DatasetExportCreate
from .version_service import write_audit_log


router = APIRouter(prefix="/api", tags=["dataset-exports"])


def _actor(request: Request) -> str:
    caller = getattr(request.state, "caller", None)
    return str(getattr(caller, "subject", "") or "").strip() or "system:data-ingestion"


def _require_dataset(db: Session, dataset_id: str) -> Dataset:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise HTTPException(status_code=404, detail="数据集不存在")
    return dataset


def _create_export(
    *,
    dataset_id: str,
    payload: DatasetExportCreate,
    request: Request,
    background_tasks: BackgroundTasks,
    db: Session,
) -> DatasetExportTask:
    dataset = _require_dataset(db, dataset_id)
    table_ids = list(dict.fromkeys(item.strip() for item in payload.table_ids if item.strip()))
    if table_ids:
        existing = {
            table.id
            for table in tables_for_dataset(
                db,
                dataset.id,
                create_default=False,
            )
        }
        invalid = [item for item in table_ids if item not in existing]
        if invalid:
            raise HTTPException(
                status_code=404,
                detail="导出范围包含不属于当前数据集的表",
            )
    task = DatasetExportTask(
        dataset_id=dataset.id,
        table_ids=table_ids,
        export_format=payload.export_format,
        profile=payload.profile,
        provenance_fields=list(dict.fromkeys(payload.provenance_fields)),
        include_history=bool(
            payload.include_history or payload.profile == "archive"
        ),
        include_raw=bool(
            payload.profile == "archive"
            or (
                payload.profile in {"legacy"}
                and payload.include_raw
            )
        ),
        filters=dict(payload.filters or {}),
        created_by=_actor(request),
    )
    db.add(task)
    db.flush()
    batch = create_bulk_batch(
        db,
        batch_type="dataset_export",
        space_id=current_space_id(request),
        created_by=_actor(request),
        source_type="dataset",
        source_id=dataset.id,
        target_type="dataset_export",
        target_id=task.id,
        config={
            "item_kind": "dataset_export",
            "profile": payload.profile,
        },
    )
    append_bulk_items(
        db,
        batch,
        [
            {
                "kind": "dataset_export",
                "idempotency_key": f"export:{task.id}",
                "position": 1,
                "source_kind": "dataset",
                "source_id": dataset.id,
                "source_object": task.id,
                "filename": "",
                "target_dataset_id": dataset.id,
                "status": "queued",
                "upload_complete": True,
                "approval_state": "not_required",
                "item_metadata": {
                    "export_task_id": task.id,
                },
            }
        ],
    )
    item = db.scalar(
        select(BulkBatchItem).where(
            BulkBatchItem.batch_id == batch.id,
            BulkBatchItem.idempotency_key == f"export:{task.id}",
        )
    )
    if item is not None:
        item.export_task_id = task.id
    write_audit_log(
        db,
        dataset_id=dataset.id,
        table_id=table_ids[0] if len(table_ids) == 1 else "",
        action="dataset_export_create",
        actor=_actor(request),
        object_type="dataset_export",
        object_id=task.id,
        details={
            "format": task.export_format,
            "profile": task.profile,
            "include_history": task.include_history,
            "include_raw": task.include_raw,
            "table_ids": table_ids,
        },
    )
    db.commit()
    db.refresh(task)
    return task


@router.post("/datasets/{dataset_id}/exports", status_code=202)
def create_dataset_export(
    dataset_id: str,
    payload: DatasetExportCreate,
    request: Request,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    cleanup_expired_dataset_exports(db)
    task = _create_export(
        dataset_id=dataset_id,
        payload=payload,
        request=request,
        background_tasks=background_tasks,
        db=db,
    )
    return serialize_dataset_export(task)


@router.post(
    "/datasets/{dataset_id}/tables/{table_id}/exports",
    status_code=202,
)
def create_table_export(
    dataset_id: str,
    table_id: str,
    payload: DatasetExportCreate,
    request: Request,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    table, _tables, _error = resolve_dataset_table(
        db,
        dataset_id=dataset_id,
        table_id=table_id,
        create_default=False,
    )
    if table is None:
        raise HTTPException(status_code=404, detail="目标表不存在或不属于当前数据集")
    cleanup_expired_dataset_exports(db)
    task = _create_export(
        dataset_id=dataset_id,
        payload=payload.model_copy(update={"table_ids": [table_id]}),
        request=request,
        background_tasks=background_tasks,
        db=db,
    )
    return serialize_dataset_export(task)


@router.get("/exports")
def list_exports(
    dataset_id: Annotated[str | None, Query()] = None,
    status: Annotated[str | None, Query()] = None,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    cleanup_expired_dataset_exports(db)
    filters = []
    if dataset_id:
        filters.append(DatasetExportTask.dataset_id == dataset_id)
    if status:
        filters.append(DatasetExportTask.status == status)
    statement = select(DatasetExportTask).where(*filters)
    count_statement = select(func.count(DatasetExportTask.id)).where(*filters)
    rows = ordered_models(
        db,
        statement,
        model=DatasetExportTask,
        order_by=(
            DatasetExportTask.created_at.desc(),
            DatasetExportTask.id.desc(),
        ),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    total = int(db.scalar(count_statement) or 0)
    return {
        "items": [serialize_dataset_export(item) for item in rows],
        "total": total,
        "page": page,
        "page_size": page_size,
    }


@router.get("/exports/{export_id}")
def get_export(
    export_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    task = db.get(DatasetExportTask, export_id)
    if task is None:
        raise HTTPException(status_code=404, detail="导出任务不存在")
    return serialize_dataset_export(task)


@router.get("/exports/{export_id}/download")
def download_export(
    export_id: str,
    db: Session = Depends(get_db),
) -> FileResponse:
    task = db.get(DatasetExportTask, export_id)
    if task is None:
        raise HTTPException(status_code=404, detail="导出任务不存在")
    if task.status != "completed" or not task.file_path:
        raise HTTPException(status_code=409, detail="导出任务尚未完成")
    path = Path(task.file_path)
    if not path.is_file() or task.expires_at is None or task.expires_at <= datetime.now(UTC):
        raise HTTPException(status_code=410, detail="导出文件已过期或不存在")
    return FileResponse(
        path,
        filename=task.file_name or path.name,
        media_type="application/octet-stream",
    )


@router.post("/exports/{export_id}/cancel")
def cancel_export(
    export_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    task = db.get(DatasetExportTask, export_id)
    if task is None:
        raise HTTPException(status_code=404, detail="导出任务不存在")
    if task.status in {"completed", "failed", "expired"}:
        raise HTTPException(status_code=409, detail="导出任务已结束，不能取消")
    task.cancel_requested = True
    if task.status == "queued":
        task.status = "cancelled"
        task.error_message = "导出已取消"
        task.finished_at = utc_now()
    bulk_item = db.scalar(
        select(BulkBatchItem)
        .where(BulkBatchItem.export_task_id == task.id)
        .order_by(BulkBatchItem.created_at.desc())
        .limit(1)
    )
    if bulk_item is not None:
        bulk_batch = db.get(BulkBatch, bulk_item.batch_id)
        if bulk_item.status in {"queued", "waiting_capacity"}:
            bulk_item.status = "cancelled"
            bulk_item.error_type = "cancelled"
            bulk_item.error = "导出已取消"
            bulk_item.finished_at = utc_now()
        elif bulk_item.status == "running":
            bulk_item.checkpoint = {
                **(bulk_item.checkpoint or {}),
                "cancel_requested": True,
            }
        if bulk_batch is not None:
            refresh_batch_state(
                db,
                bulk_batch,
                status_reason="用户取消导出",
            )
    write_audit_log(
        db,
        dataset_id=task.dataset_id,
        table_id=task.table_ids[0] if len(task.table_ids or []) == 1 else "",
        action="dataset_export_cancel",
        actor=_actor(request),
        object_type="dataset_export",
        object_id=task.id,
        details={},
    )
    db.commit()
    db.refresh(task)
    return serialize_dataset_export(task)


@router.post("/exports/{export_id}/retry", status_code=202)
def retry_export(
    export_id: str,
    request: Request,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    task = db.get(DatasetExportTask, export_id)
    if task is None:
        raise HTTPException(status_code=404, detail="导出任务不存在")
    if task.status not in {"failed", "cancelled", "expired"}:
        raise HTTPException(status_code=409, detail="仅失败、取消或过期的导出可以重试")
    if task.file_path:
        try:
            Path(task.file_path).unlink(missing_ok=True)
        except OSError:
            pass
    task.status = "queued"
    task.progress = 0
    task.exported_records = 0
    task.error_message = ""
    task.cancel_requested = False
    task.file_path = ""
    task.file_name = ""
    task.file_size = 0
    task.retry_count += 1
    task.started_at = None
    task.finished_at = None
    task.expires_at = None
    write_audit_log(
        db,
        dataset_id=task.dataset_id,
        table_id=task.table_ids[0] if len(task.table_ids or []) == 1 else "",
        action="dataset_export_retry",
        actor=_actor(request),
        object_type="dataset_export",
        object_id=task.id,
        details={"retry_count": task.retry_count},
    )
    db.commit()
    db.refresh(task)
    batch = create_bulk_batch(
        db,
        batch_type="dataset_export",
        space_id=current_space_id(request),
        created_by=_actor(request),
        source_type="dataset",
        source_id=task.dataset_id,
        target_type="dataset_export",
        target_id=task.id,
        config={
            "item_kind": "dataset_export",
            "profile": task.profile,
        },
    )
    append_bulk_items(
        db,
        batch,
        [
            {
                "kind": "dataset_export",
                "idempotency_key": f"export-retry:{task.id}:{task.retry_count}",
                "position": 1,
                "source_kind": "dataset",
                "source_id": task.dataset_id,
                "source_object": task.id,
                "target_dataset_id": task.dataset_id,
                "status": "queued",
                "upload_complete": True,
                "approval_state": "not_required",
            }
        ],
    )
    item = db.scalar(
        select(BulkBatchItem).where(
            BulkBatchItem.batch_id == batch.id,
            BulkBatchItem.idempotency_key
            == f"export-retry:{task.id}:{task.retry_count}",
        )
    )
    if item is not None:
        item.export_task_id = task.id
    refresh_batch_state(db, batch)
    db.commit()
    db.refresh(task)
    return serialize_dataset_export(task)
