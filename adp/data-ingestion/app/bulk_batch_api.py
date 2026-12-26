from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated, Any
from uuid import uuid4

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, Request, UploadFile
from sqlalchemy import select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from .bulk_batch_service import (
    append_bulk_items,
    bulk_config_snapshot,
    cancel_bulk_batch,
    create_bulk_batch,
    finalize_uploaded_item,
    list_bulk_batches,
    page_bulk_events,
    page_bulk_items,
    pause_bulk_batch,
    resume_bulk_batch,
    retry_bulk_items,
    seal_bulk_batch,
    serialize_bulk_batch,
    serialize_bulk_item,
)
from .bulk_upload_service import stage_upload
from .config import BULK_BATCH_REQUEST_FILES
from .database import current_space_id, get_db
from .models import BulkBatch, BulkBatchItem
from .schemas import (
    BulkBatchCreate,
    BulkBatchManifestAppend,
    BulkBatchRetryRequest,
)

router = APIRouter(prefix="/api/bulk-batches", tags=["bulk-batches"])


def _actor(request: Request) -> str:
    caller = getattr(request.state, "caller", None)
    return str(getattr(caller, "subject", "") or "").strip() or "system:data-ingestion"


def _batch_or_404(
    db: Session,
    *,
    batch_id: str,
    space_id: str,
) -> BulkBatch:
    batch = db.get(BulkBatch, batch_id)
    if batch is None or batch.space_id != space_id:
        raise HTTPException(status_code=404, detail="批次不存在")
    return batch


def _parse_upload_assignments(value: str, count: int) -> list[dict[str, Any]]:
    if not value.strip():
        return [{} for _ in range(count)]
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError as error:
        raise HTTPException(status_code=400, detail="item_assignments 不是合法 JSON") from error
    if isinstance(parsed, dict):
        return [dict(parsed.get(str(index)) or {}) for index in range(1, count + 1)]
    if isinstance(parsed, list):
        if len(parsed) != count:
            raise HTTPException(
                status_code=400,
                detail="item_assignments 数量必须与当前请求文件数量一致",
            )
        return [dict(item or {}) for item in parsed]
    raise HTTPException(status_code=400, detail="item_assignments 必须是数组或对象")


def _next_upload_item_position(batch: BulkBatch) -> int:
    """Uploads append one item at a time, so each refresh advances the total."""
    return int(batch.total_items or 0) + 1


@router.get("/config")
def bulk_config() -> dict[str, Any]:
    """Return the single configuration consumed by both Studio and workers."""

    return bulk_config_snapshot()


@router.post("", status_code=201)
def create_batch(
    payload: BulkBatchCreate,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    batch = create_bulk_batch(
        db,
        batch_type=payload.type,
        space_id=current_space_id(request),
        created_by=_actor(request),
        source_type=payload.source_type,
        source_id=payload.source_id,
        target_type=payload.target_type,
        target_id=payload.target_id,
        config=payload.config,
        summary=payload.summary,
    )
    db.commit()
    db.refresh(batch)
    return serialize_bulk_batch(batch)


@router.post("/{batch_id}/items", status_code=202)
async def append_uploaded_items(
    batch_id: str,
    request: Request,
    files: Annotated[list[UploadFile], File()],
    item_assignments: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    if not files:
        raise HTTPException(status_code=400, detail="请选择至少一个文件")
    if len(files) > BULK_BATCH_REQUEST_FILES:
        raise HTTPException(
            status_code=400,
            detail=(
                f"单次请求最多 {BULK_BATCH_REQUEST_FILES} 个文件；"
                "批次总数不受此限制，请使用同一 idempotency key 连续追加"
            ),
        )
    space_id = current_space_id(request)
    batch = _batch_or_404(db, batch_id=batch_id, space_id=space_id)
    assignments = _parse_upload_assignments(item_assignments, len(files))
    request_key = (
        request.headers.get("idempotency-key", "").strip()
        or request.headers.get("x-idempotency-key", "").strip()
        or uuid4().hex
    )
    created_items: list[BulkBatchItem] = []
    for index, upload in enumerate(files, start=1):
        assignment = assignments[index - 1]
        filename = upload.filename or f"upload-{index}.bin"
        item_key = str(
            assignment.get("idempotency_key")
            or f"{request_key}:{index}:{filename}"
        )[:128]
        existing = db.scalar(
            select(BulkBatchItem).where(
                BulkBatchItem.batch_id == batch.id,
                BulkBatchItem.idempotency_key == item_key,
            )
        )
        if existing is not None and existing.upload_complete:
            created_items.append(existing)
            await upload.close()
            continue
        item = existing
        if item is None:
            assignment_metadata = dict(assignment.get("metadata") or {})
            caller = getattr(request.state, "caller", None)
            assignment_metadata.setdefault(
                "owner_subject",
                str(getattr(caller, "subject", "") or ""),
            )
            assignment_metadata.setdefault(
                "owner_is_admin",
                bool(getattr(caller, "is_admin", False)),
            )
            assignment_metadata.setdefault(
                "viewer",
                {
                    "subject": str(getattr(caller, "subject", "") or ""),
                    "is_admin": bool(
                        getattr(caller, "is_admin", False)
                    ),
                    "roles": sorted(
                        str(value).lower()
                        for value in (getattr(caller, "roles", None) or [])
                    ),
                    "permissions": sorted(
                        str(value).lower()
                        for value in (
                            getattr(caller, "permissions", None) or []
                        )
                    ),
                },
            )
            item = append_bulk_items(
                db,
                batch,
                [
                    {
                        "kind": assignment.get("kind")
                        or str((batch.config or {}).get("item_kind") or "file_ingestion"),
                        "idempotency_key": item_key,
                        "position": int(
                            assignment.get("position")
                            or _next_upload_item_position(batch)
                        ),
                        "source_kind": assignment.get("source_kind") or "upload",
                        "source_id": assignment.get("source_id")
                        or batch.source_id,
                        "source_object": assignment.get("source_object") or filename,
                        "filename": filename,
                        "target_dataset_id": assignment.get("target_dataset_id")
                        or batch.target_id,
                        "target_table_id": assignment.get("target_table_id"),
                        "target_graph_id": assignment.get("target_graph_id"),
                        "template_code": assignment.get("template_code")
                        or str((batch.config or {}).get("template_code") or ""),
                        "rule_profile_id": assignment.get("rule_profile_id") or "",
                        "structured_profile_id": assignment.get(
                            "structured_profile_id"
                        )
                        or "",
                        "structured_profile_version": int(
                            assignment.get("structured_profile_version") or 0
                        ),
                        "schema_snapshot": dict(
                            assignment.get("schema_snapshot")
                            or assignment_metadata.get("schema_snapshot")
                            or {}
                        ),
                        "table_type": assignment.get("table_type") or "",
                        "target_report_id": assignment.get("target_report_id") or "",
                        "status": "pending_upload",
                        "upload_complete": False,
                        "approval_state": assignment.get("approval_state")
                        or str((batch.config or {}).get("approval_state") or "not_required"),
                        "max_retries": int(
                            assignment.get("max_retries")
                            if assignment.get("max_retries") is not None
                            else (batch.config or {}).get("max_retries", 3)
                        ),
                        "item_metadata": assignment_metadata,
                    }
                ],
            )[0]
            item_id = item.id
            db.commit()
            db.refresh(item)
        else:
            item_id = item.id
            # Do not keep an upload request's read transaction open while
            # streaming file bytes outside the database.
            db.rollback()
        staged_path = ""
        try:
            path, size, digest = await stage_upload(
                upload,
                space_id=space_id,
                batch_id=batch_id,
                item_id=item_id,
                filename=filename,
            )
            staged_path = path
            item = db.get(BulkBatchItem, item_id)
            if item is None:
                raise HTTPException(status_code=404, detail="批次项不存在")
            finalize_uploaded_item(
                db,
                item,
                file_path=path,
                staging_path=path,
                file_size=size,
                file_sha256=digest,
            )
            db.commit()
            db.refresh(item)
            created_items.append(item)
        except Exception as error:
            try:
                db.rollback()
                if staged_path:
                    Path(staged_path).unlink(missing_ok=True)
                interrupted = db.get(BulkBatchItem, item_id)
                if interrupted is not None and not interrupted.upload_complete:
                    db.delete(interrupted)
                    current_batch = db.get(BulkBatch, batch_id)
                    if current_batch is not None:
                        from .bulk_batch_service import refresh_batch_state

                        refresh_batch_state(db, current_batch)
                    db.commit()
            except Exception:
                db.rollback()
            if isinstance(error, HTTPException):
                raise
            if isinstance(error, OperationalError):
                raise HTTPException(
                    status_code=503,
                    detail=f"{filename}: 数据库暂时不可用，请稍后重试",
                ) from error
            raise HTTPException(
                status_code=422,
                detail=f"{filename}: {type(error).__name__}: {error}",
            ) from error
        finally:
            await upload.close()
    batch = _batch_or_404(db, batch_id=batch_id, space_id=space_id)
    return {
        "batch": serialize_bulk_batch(batch),
        "items": [serialize_bulk_item(item) for item in created_items],
        "request_file_limit": BULK_BATCH_REQUEST_FILES,
    }


@router.post("/{batch_id}/items/manifest", status_code=202)
def append_manifest_items(
    batch_id: str,
    payload: BulkBatchManifestAppend,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    batch = _batch_or_404(
        db,
        batch_id=batch_id,
        space_id=current_space_id(request),
    )
    items = append_bulk_items(
        db,
        batch,
        [
            {
                "kind": item.kind,
                "idempotency_key": item.idempotency_key,
                "parent_item_id": item.parent_item_id,
                "position": item.position,
                "source_kind": item.source_kind,
                "source_id": item.source_id,
                "source_object": item.source_object,
                "filename": item.filename,
                "file_path": item.file_path,
                "staging_path": item.staging_path,
                "file_size": item.file_size,
                "file_sha256": item.file_sha256,
                "target_dataset_id": item.target_dataset_id,
                "target_table_id": item.target_table_id,
                "target_graph_id": item.target_graph_id,
                "template_code": item.template_code,
                "rule_profile_id": item.rule_profile_id,
                "structured_profile_id": item.structured_profile_id,
                "structured_profile_version": item.structured_profile_version,
                "schema_snapshot": item.schema_snapshot,
                "table_type": item.table_type,
                "target_report_id": item.target_report_id,
                "status": item.status,
                "upload_complete": item.upload_complete,
                "approval_state": item.approval_state,
                "max_retries": item.max_retries,
                "checkpoint": item.checkpoint,
                "item_metadata": item.metadata,
            }
            for item in payload.items
        ],
    )
    db.commit()
    return {
        "batch": serialize_bulk_batch(batch),
        "items": [serialize_bulk_item(item) for item in items],
    }


@router.get("")
def list_batches(
    request: Request,
    type: Annotated[str, Query()] = "",
    status: Annotated[str, Query()] = "",
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return list_bulk_batches(
        db,
        space_id=current_space_id(request),
        batch_type=type,
        status=status,
        page=page,
        page_size=page_size,
    )


@router.get("/{batch_id}")
def get_batch(
    batch_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    batch = _batch_or_404(
        db,
        batch_id=batch_id,
        space_id=current_space_id(request),
    )
    return serialize_bulk_batch(batch)


@router.get("/{batch_id}/items")
def get_batch_items(
    batch_id: str,
    request: Request,
    status: Annotated[str, Query()] = "",
    parent_item_id: Annotated[str, Query()] = "",
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=500)] = 50,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _batch_or_404(
        db,
        batch_id=batch_id,
        space_id=current_space_id(request),
    )
    return page_bulk_items(
        db,
        batch_id=batch_id,
        status=status,
        parent_item_id=parent_item_id,
        page=page,
        page_size=page_size,
    )


@router.get("/{batch_id}/events")
def get_batch_events(
    batch_id: str,
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=500)] = 100,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    _batch_or_404(
        db,
        batch_id=batch_id,
        space_id=current_space_id(request),
    )
    return page_bulk_events(
        db,
        batch_id=batch_id,
        page=page,
        page_size=page_size,
    )


@router.post("/{batch_id}/pause")
def pause(
    batch_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    batch = _batch_or_404(
        db,
        batch_id=batch_id,
        space_id=current_space_id(request),
    )
    try:
        pause_bulk_batch(db, batch)
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    db.commit()
    return serialize_bulk_batch(batch)


@router.post("/{batch_id}/resume")
def resume(
    batch_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    batch = _batch_or_404(
        db,
        batch_id=batch_id,
        space_id=current_space_id(request),
    )
    try:
        resume_bulk_batch(db, batch)
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    db.commit()
    try:
        from .agent_batch_service import resume_agent_plans_for_bulk
        from .publication_context import publication_context_from_request

        resume_agent_plans_for_bulk(
            db,
            batch,
            publish_context=publication_context_from_request(request),
        )
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    db.refresh(batch)
    return serialize_bulk_batch(batch)


@router.post("/{batch_id}/seal")
def seal(
    batch_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    batch = _batch_or_404(
        db,
        batch_id=batch_id,
        space_id=current_space_id(request),
    )
    try:
        seal_bulk_batch(db, batch)
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    db.commit()
    return serialize_bulk_batch(batch)


@router.post("/{batch_id}/cancel")
def cancel(
    batch_id: str,
    request: Request,
    reason: Annotated[str, Query(max_length=1000)] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    batch = _batch_or_404(
        db,
        batch_id=batch_id,
        space_id=current_space_id(request),
    )
    try:
        cancel_bulk_batch(db, batch, reason=reason)
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    db.commit()
    return serialize_bulk_batch(batch)


@router.post("/{batch_id}/retry", status_code=202)
def retry(
    batch_id: str,
    payload: BulkBatchRetryRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    batch = _batch_or_404(
        db,
        batch_id=batch_id,
        space_id=current_space_id(request),
    )
    try:
        retry_bulk_items(db, batch, item_ids=payload.item_ids)
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    db.commit()
    try:
        from .agent_batch_service import retry_agent_plans_for_bulk
        from .publication_context import publication_context_from_request

        retry_agent_plans_for_bulk(
            db,
            batch,
            publish_context=publication_context_from_request(request),
        )
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    db.refresh(batch)
    return serialize_bulk_batch(batch)
