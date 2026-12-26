from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from typing import Any, Iterable
from uuid import uuid4

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from .config import (
    BULK_BATCH_LEASE_SECONDS,
    BULK_BATCH_MAX_RUNNING_GLOBAL,
    BULK_BATCH_MAX_RUNNING_PER_BATCH,
    BULK_BATCH_MAX_RUNNING_PER_DATASET,
    BULK_BATCH_MAX_RUNNING_PER_SOURCE,
    BULK_BATCH_MAX_RUNNING_PER_SPACE,
    BULK_BATCH_RETRY_BASE_SECONDS,
    BULK_BATCH_RETRY_MAX_SECONDS,
    BULK_BATCH_REQUEST_FILES,
    BULK_BATCH_HEARTBEAT_SECONDS,
    BULK_BATCH_POLL_SECONDS,
    BULK_BATCH_STAGING_GLOBAL_BYTES,
    BULK_BATCH_STAGING_MAX_BYTES,
    BULK_BATCH_STAGING_RETENTION_HOURS,
    DB_PRESSURE_CONNECTIONS,
    DB_PRESSURE_RECOVERY_COOLDOWN_SECONDS,
    DB_PRESSURE_RESUME_CONNECTIONS,
    DB_PRESSURE_RESUME_THREADS_RUNNING,
    DB_PRESSURE_THREADS_RUNNING,
    BULK_LARGE_FILE_CONCURRENCY,
    BULK_LARGE_FILE_THRESHOLD_BYTES,
)
from .models import (
    BulkBatch,
    BulkBatchEvent,
    BulkBatchItem,
    DatasetExportTask,
    IngestionRun,
    utc_now,
)
from .runtime_metrics import increment, pressure_active, set_gauge

ACTIVE_BATCH_STATUSES = {
    "queued",
    "running",
    "waiting_capacity",
    "waiting_approval",
    "paused",
}
TERMINAL_BATCH_STATUSES = {
    "completed",
    "completed_with_errors",
    "cancelled",
}
ACTIVE_ITEM_STATUSES = {
    "pending_upload",
    "awaiting_approval",
    "queued",
    "waiting_capacity",
    "running",
}
TERMINAL_ITEM_STATUSES = {
    "succeeded",
    "failed",
    "skipped",
    "cancelled",
}
CLAIMABLE_ITEM_STATUSES = {"queued", "waiting_capacity"}
RETRYABLE_ERROR_TYPES = {"transient", "capacity"}
PERMANENT_ERROR_TYPES = {"permanent", "validation", "cancelled"}


def new_claim_token() -> str:
    return uuid4().hex


def lock_bulk_batch_row(
    db: Session,
    batch_id: str,
    *,
    skip_locked: bool = False,
) -> bool:
    """Acquire the parent row before any child state or event change.

    Every batch mutation writes a parent aggregate and may insert events with
    foreign keys to that parent. Locking the parent first gives all writers one
    consistent lock order and avoids InnoDB deadlocks during concurrent claims,
    completions, uploads and control operations.
    """

    statement = (
        select(BulkBatch.id)
        .where(BulkBatch.id == batch_id)
    )
    dialect_name = db.bind.dialect.name if db.bind is not None else ""
    if dialect_name in {"mysql", "mariadb", "postgresql"}:
        statement = statement.with_for_update(skip_locked=skip_locked)
    with db.no_autoflush:
        return db.scalar(statement) is not None


def get_locked_bulk_batch(
    db: Session,
    batch_id: str,
    *,
    skip_locked: bool = False,
) -> BulkBatch | None:
    if not lock_bulk_batch_row(
        db,
        batch_id,
        skip_locked=skip_locked,
    ):
        return None
    with db.no_autoflush:
        return db.get(BulkBatch, batch_id)


def mark_batch_event(
    db: Session,
    batch: BulkBatch,
    *,
    event_type: str,
    item: BulkBatchItem | None = None,
    from_status: str = "",
    to_status: str = "",
    worker_id: str = "",
    message: str = "",
    details: dict[str, Any] | None = None,
) -> BulkBatchEvent:
    lock_bulk_batch_row(db, batch.id)
    event = BulkBatchEvent(
        batch_id=batch.id,
        item_id=item.id if item is not None else None,
        event_type=event_type,
        from_status=from_status,
        to_status=to_status,
        worker_id=worker_id,
        message=message,
        details=details or {},
    )
    db.add(event)
    return event


def create_bulk_batch(
    db: Session,
    *,
    batch_type: str,
    space_id: str,
    created_by: str = "",
    source_type: str = "",
    source_id: str = "",
    target_type: str = "",
    target_id: str = "",
    config: dict[str, Any] | None = None,
    summary: dict[str, Any] | None = None,
) -> BulkBatch:
    batch = BulkBatch(
        batch_type=batch_type,
        space_id=space_id,
        source_type=source_type,
        source_id=source_id,
        target_type=target_type,
        target_id=target_id,
        status="queued",
        config=config or {},
        summary=summary or {},
        created_by=created_by,
    )
    db.add(batch)
    db.flush()
    mark_batch_event(
        db,
        batch,
        event_type="created",
        to_status=batch.status,
        message="已创建持久化批次",
    )
    return batch


def _append_item(
    db: Session,
    batch: BulkBatch,
    *,
    item_kind: str,
    idempotency_key: str,
    position: int = 0,
    parent_item_id: str | None = None,
    source_kind: str = "",
    source_id: str = "",
    source_object: str = "",
    filename: str = "",
    file_path: str = "",
    staging_path: str = "",
    file_size: int = 0,
    file_sha256: str = "",
    target_dataset_id: str | None = None,
    target_table_id: str | None = None,
    target_graph_id: str | None = None,
    template_code: str = "",
    rule_profile_id: str = "",
    structured_profile_id: str = "",
    structured_profile_version: int = 0,
    schema_snapshot: dict[str, Any] | None = None,
    table_type: str = "",
    target_report_id: str = "",
    status: str = "pending_upload",
    upload_complete: bool = False,
    approval_state: str = "not_required",
    max_retries: int = 3,
    checkpoint: dict[str, Any] | None = None,
    item_metadata: dict[str, Any] | None = None,
    next_attempt_at=None,
) -> BulkBatchItem:
    lock_bulk_batch_row(db, batch.id)
    if batch.status in TERMINAL_BATCH_STATUSES:
        raise ValueError("已完成或已取消的批次不能继续追加")
    existing = db.scalar(
        select(BulkBatchItem).where(
            BulkBatchItem.batch_id == batch.id,
            BulkBatchItem.idempotency_key == idempotency_key,
        )
    )
    if existing is not None:
        return existing
    item = BulkBatchItem(
        batch_id=batch.id,
        space_id=batch.space_id,
        parent_item_id=parent_item_id,
        position=position,
        item_kind=item_kind,
        source_kind=source_kind,
        source_id=source_id,
        source_object=source_object,
        filename=filename[:255],
        file_path=file_path,
        staging_path=staging_path,
        file_size=max(0, int(file_size or 0)),
        file_sha256=file_sha256,
        target_dataset_id=target_dataset_id,
        target_table_id=target_table_id,
        target_graph_id=target_graph_id,
        template_code=template_code,
        rule_profile_id=rule_profile_id,
        structured_profile_id=structured_profile_id,
        structured_profile_version=int(structured_profile_version or 0),
        schema_snapshot=dict(schema_snapshot or {}),
        table_type=table_type,
        target_report_id=target_report_id,
        idempotency_key=idempotency_key[:128],
        status=status,
        upload_complete=upload_complete,
        approval_state=approval_state,
        max_retries=max(0, int(max_retries)),
        checkpoint=checkpoint or {},
        item_metadata=item_metadata or {},
        next_attempt_at=next_attempt_at,
    )
    try:
        with db.begin_nested():
            db.add(item)
            db.flush()
    except IntegrityError:
        existing = db.scalar(
            select(BulkBatchItem).where(
                BulkBatchItem.batch_id == batch.id,
                BulkBatchItem.idempotency_key == idempotency_key,
            )
        )
        if existing is not None:
            return existing
        raise
    mark_batch_event(
        db,
        batch,
        item=item,
        event_type="item_added",
        to_status=item.status,
        message="已追加批次子项",
    )
    return item


def append_bulk_items(
    db: Session,
    batch: BulkBatch,
    items: Iterable[dict[str, Any]],
) -> list[BulkBatchItem]:
    result: list[BulkBatchItem] = []
    for index, entry in enumerate(items, start=1):
        values = {
            key: value
            for key, value in entry.items()
            if key not in {"position"}
        }
        if "kind" in values and "item_kind" not in values:
            values["item_kind"] = values.pop("kind")
        if "metadata" in values and "item_metadata" not in values:
            values["item_metadata"] = values.pop("metadata")
        result.append(
            _append_item(
                db,
                batch,
                position=int(entry.get("position") or index),
                **values,
            )
        )
    refresh_batch_state(db, batch)
    db.flush()
    return result


def finalize_uploaded_item(
    db: Session,
    item: BulkBatchItem,
    *,
    file_path: str,
    staging_path: str,
    file_size: int,
    file_sha256: str,
) -> BulkBatchItem:
    if item.status not in {"pending_upload", "awaiting_approval"}:
        raise ValueError("当前批次项状态不可完成上传")
    item.file_path = file_path
    item.staging_path = staging_path
    item.file_size = max(0, int(file_size))
    item.file_sha256 = file_sha256
    item.upload_complete = True
    if item.approval_state == "pending":
        item.status = "awaiting_approval"
    else:
        item.status = "queued"
    item.next_attempt_at = utc_now()
    batch = db.get(BulkBatch, item.batch_id)
    if batch is None:
        raise LookupError("批次不存在")
    mark_batch_event(
        db,
        batch,
        item=item,
        event_type="upload_completed",
        from_status="pending_upload",
        to_status=item.status,
        message="上传已完成并通过摘要校验",
        details={"size": item.file_size, "sha256": item.file_sha256},
    )
    refresh_batch_state(db, batch)
    return item


def _item_counts(db: Session, batch_id: str) -> dict[str, int]:
    rows = db.execute(
        select(BulkBatchItem.status, func.count(BulkBatchItem.id))
        .where(BulkBatchItem.batch_id == batch_id)
        .group_by(BulkBatchItem.status)
    ).all()
    return {str(status): int(count or 0) for status, count in rows}


def _finalize_expanded_parents(db: Session, batch_id: str) -> None:
    parents = list(
        db.scalars(
            select(BulkBatchItem).where(
                BulkBatchItem.batch_id == batch_id,
                BulkBatchItem.status == "waiting_capacity",
            )
        ).all()
    )
    for parent in parents:
        if not (parent.checkpoint or {}).get("expanded"):
            continue
        child_statuses = list(
            db.scalars(
                select(BulkBatchItem.status).where(
                    BulkBatchItem.parent_item_id == parent.id
                )
            ).all()
        )
        if not child_statuses or any(
            status in ACTIVE_ITEM_STATUSES for status in child_statuses
        ):
            continue
        failed = sum(status in {"failed", "cancelled"} for status in child_statuses)
        parent.status = "failed" if failed else "succeeded"
        parent.error_type = "transient" if failed else ""
        parent.error = (
            f"{failed} 个动态展开子项失败" if failed else ""
        )
        parent.finished_at = utc_now()
        parent.claim_token = ""
        parent.worker_id = ""
        parent.lease_expires_at = None
        if parent.status == "succeeded":
            for candidate in {parent.file_path, parent.staging_path}:
                normalized = str(candidate or "").removeprefix("file://")
                if "bulk-staging" not in normalized.replace("\\", "/"):
                    continue
                try:
                    Path(normalized).unlink(missing_ok=True)
                except OSError:
                    pass


def refresh_batch_state(
    db: Session,
    batch: BulkBatch,
    *,
    status_reason: str = "",
) -> BulkBatch:
    lock_bulk_batch_row(db, batch.id)
    db.flush()
    _finalize_expanded_parents(db, batch.id)
    # Sessions for space databases use autoflush=False. Persist the parent
    # transition before counting, otherwise the final child completion leaves
    # the parent aggregate one item behind and the batch waits forever.
    db.flush()
    counts = _item_counts(db, batch.id)
    batch.total_items = sum(counts.values())
    batch.pending_count = counts.get("pending_upload", 0)
    batch.waiting_count = (
        counts.get("awaiting_approval", 0)
        + counts.get("queued", 0)
        + counts.get("waiting_capacity", 0)
    )
    if batch.pause_requested:
        batch.waiting_count = (
            counts.get("queued", 0)
            + counts.get("waiting_capacity", 0)
            + counts.get("awaiting_approval", 0)
        )
    batch.running_count = counts.get("running", 0)
    batch.succeeded_count = counts.get("succeeded", 0)
    batch.failed_count = counts.get("failed", 0)
    batch.skipped_count = counts.get("skipped", 0)
    batch.cancelled_count = counts.get("cancelled", 0)
    active_count = sum(counts.get(status, 0) for status in ACTIVE_ITEM_STATUSES)
    if batch.cancel_requested:
        batch.status = "cancelled" if batch.running_count == 0 else "running"
    elif batch.pause_requested and active_count > batch.running_count:
        batch.status = "paused"
    elif batch.running_count:
        batch.status = "running"
    elif active_count == 0:
        if batch.total_items == 0:
            batch.status = (
                "queued"
                if bool((batch.config or {}).get("append_open"))
                else "completed"
            )
        elif batch.failed_count or batch.cancelled_count:
            batch.status = "completed_with_errors"
        else:
            batch.status = "completed"
        batch.finished_at = batch.finished_at or utc_now()
    elif counts.get("awaiting_approval", 0):
        batch.status = "waiting_approval"
    elif counts.get("waiting_capacity", 0):
        batch.status = "waiting_capacity"
    else:
        batch.status = "queued"
    if (
        batch.status in TERMINAL_BATCH_STATUSES
        and batch.finished_at is None
    ):
        batch.finished_at = utc_now()
    if batch.status == "running" and batch.started_at is None:
        batch.started_at = utc_now()
    summary = dict(batch.summary or {})
    if status_reason:
        summary["status_reason"] = status_reason
    elif batch.status not in {"waiting_capacity", "waiting_approval"}:
        summary.pop("status_reason", None)
    summary["counts"] = counts
    batch.summary = summary
    batch.updated_at = utc_now()
    set_gauge(f"bulk_batch_{batch.batch_type}_active", float(active_count))
    return batch


def pause_bulk_batch(db: Session, batch: BulkBatch) -> BulkBatch:
    if batch.status in TERMINAL_BATCH_STATUSES:
        raise ValueError("批次已经结束")
    batch.pause_requested = True
    mark_batch_event(
        db,
        batch,
        event_type="paused",
        from_status=batch.status,
        to_status="paused",
        message="批次已暂停，安全边界停止领取",
    )
    return refresh_batch_state(db, batch, status_reason="用户暂停")


def resume_bulk_batch(db: Session, batch: BulkBatch) -> BulkBatch:
    if batch.status in TERMINAL_BATCH_STATUSES:
        raise ValueError("批次已经结束")
    batch.pause_requested = False
    for item in db.scalars(
        select(BulkBatchItem).where(
            BulkBatchItem.batch_id == batch.id,
            BulkBatchItem.status == "waiting_capacity",
            BulkBatchItem.parent_item_id.is_(None),
        )
    ).all():
        item.status = "queued"
        item.next_attempt_at = utc_now()
    mark_batch_event(
        db,
        batch,
        event_type="resumed",
        from_status="paused",
        message="批次已恢复",
    )
    return refresh_batch_state(db, batch, status_reason="")


def seal_bulk_batch(db: Session, batch: BulkBatch) -> BulkBatch:
    if batch.status in TERMINAL_BATCH_STATUSES:
        raise ValueError("批次已经结束")
    interrupted_items = list(
        db.scalars(
            select(BulkBatchItem).where(
                BulkBatchItem.batch_id == batch.id,
                BulkBatchItem.status == "pending_upload",
                BulkBatchItem.upload_complete.is_(False),
            )
        ).all()
    )
    for item in interrupted_items:
        for candidate in {item.file_path, item.staging_path}:
            normalized = str(candidate or "").removeprefix("file://")
            if "bulk-staging" not in normalized.replace("\\", "/"):
                continue
            try:
                Path(normalized).unlink(missing_ok=True)
            except OSError:
                pass
        db.delete(item)
    if interrupted_items:
        mark_batch_event(
            db,
            batch,
            event_type="incomplete_uploads_removed",
            message=f"封存时清理 {len(interrupted_items)} 个未完成上传项",
            details={"count": len(interrupted_items)},
        )
    batch.config = {
        **(batch.config or {}),
        "append_open": False,
    }
    mark_batch_event(
        db,
        batch,
        event_type="sealed",
        message="追加清单已封存，后台可以继续领取执行",
    )
    return refresh_batch_state(db, batch)


def cancel_bulk_batch(db: Session, batch: BulkBatch, *, reason: str = "") -> BulkBatch:
    if batch.status in {"completed", "completed_with_errors"}:
        raise ValueError("批次已经完成")
    previous = batch.status
    batch.cancel_requested = True
    mark_batch_event(
        db,
        batch,
        event_type="cancel_requested",
        from_status=previous,
        message=reason or "已请求取消批次",
    )
    for item in db.scalars(
        select(BulkBatchItem).where(
            BulkBatchItem.batch_id == batch.id,
            BulkBatchItem.status.in_(
                {
                    "pending_upload",
                    "awaiting_approval",
                    "queued",
                    "waiting_capacity",
                }
            ),
        )
    ).all():
        old = item.status
        item.status = "cancelled"
        item.error_type = "cancelled"
        item.error = reason or "批次已取消"
        item.finished_at = utc_now()
        mark_batch_event(
            db,
            batch,
            item=item,
            event_type="cancelled",
            from_status=old,
            to_status="cancelled",
            message=item.error,
        )
    for item in db.scalars(
        select(BulkBatchItem).where(
            BulkBatchItem.batch_id == batch.id,
            BulkBatchItem.status == "running",
        )
    ).all():
        checkpoint = dict(item.checkpoint or {})
        checkpoint["cancel_requested"] = True
        item.checkpoint = checkpoint
        if item.ingestion_run_id:
            run = db.get(IngestionRun, item.ingestion_run_id)
        else:
            run = db.scalar(
                select(IngestionRun)
                .where(IngestionRun.bulk_item_id == item.id)
                .order_by(IngestionRun.created_at.desc())
                .limit(1)
            )
        if run is not None:
            if run.status in {"queued", "running"}:
                run.cancel_requested = True
                if run.status == "queued":
                    run.status = "cancelled"
                    run.finished_at = utc_now()
                    run.error_message = reason or "批次已取消"
        extraction_run = None
        if item.extraction_run_id:
            from .report_graph.models import ExtractionRun

            extraction_run = db.get(ExtractionRun, item.extraction_run_id)
        if extraction_run is not None and extraction_run.status in {
            "queued",
            "running",
        }:
            stage_status = dict(extraction_run.stage_status or {})
            stage_status["cancellation"] = {
                "requested": True,
                "requested_at": utc_now().isoformat(),
                "cooperative": True,
                "checkpoint_resume": False,
                "execution_mode": "full_restart",
                "reason": reason or "批次已取消",
            }
            extraction_run.stage_status = stage_status
            if extraction_run.status == "queued":
                extraction_run.status = "cancelled"
                extraction_run.error_message = reason or "批次已取消"
                extraction_run.finished_at = utc_now()
            else:
                extraction_run.status = "cancelling"
        if item.export_task_id:
            export_task = db.get(DatasetExportTask, item.export_task_id)
            if export_task is not None and export_task.status in {
                "queued",
                "running",
            }:
                export_task.cancel_requested = True
                if export_task.status == "queued":
                    export_task.status = "cancelled"
                    export_task.finished_at = utc_now()
                    export_task.error_message = reason or "批次已取消"
    if batch.batch_type == "agent_file_ingestion":
        from .agent_batch_service import cancel_agent_plans_for_bulk

        cancel_agent_plans_for_bulk(db, batch)
    return refresh_batch_state(db, batch, status_reason=reason or "用户取消")


def retry_bulk_items(
    db: Session,
    batch: BulkBatch,
    *,
    item_ids: list[str] | None = None,
) -> list[BulkBatchItem]:
    if batch.status == "cancelled" and not batch.cancel_requested:
        raise ValueError("批次已取消")
    statement = select(BulkBatchItem).where(
        BulkBatchItem.batch_id == batch.id,
        BulkBatchItem.status.in_({"failed", "cancelled"}),
    )
    if item_ids:
        statement = statement.where(BulkBatchItem.id.in_(item_ids))
    items = list(db.scalars(statement).all())
    seen_ids = {item.id for item in items}
    if item_ids:
        requested_parent_ids = {
            item.parent_item_id
            for item in items
            if item.parent_item_id
        }
        if requested_parent_ids:
            for parent in db.scalars(
                select(BulkBatchItem).where(
                    BulkBatchItem.id.in_(requested_parent_ids),
                    BulkBatchItem.status.in_({"failed", "cancelled"}),
                )
            ).all():
                if parent.id not in seen_ids:
                    items.append(parent)
                    seen_ids.add(parent.id)
        expanded_parent_ids = {
            item.id
            for item in items
            if (item.checkpoint or {}).get("expanded")
        }
        if expanded_parent_ids:
            for child in db.scalars(
                select(BulkBatchItem).where(
                    BulkBatchItem.parent_item_id.in_(
                        expanded_parent_ids
                    ),
                    BulkBatchItem.status.in_({"failed", "cancelled"}),
                )
            ).all():
                if child.id not in seen_ids:
                    items.append(child)
                    seen_ids.add(child.id)
    for item in items:
        old = item.status
        if (item.checkpoint or {}).get("expanded"):
            item.status = "waiting_capacity"
        else:
            item.status = (
                "awaiting_approval"
                if item.approval_state == "pending"
                else "queued"
            )
        item.error_type = ""
        item.error = ""
        item.finished_at = None
        item.next_attempt_at = utc_now()
        item.retry_count = 0
        item.claim_token = ""
        item.worker_id = ""
        item.lease_expires_at = None
        checkpoint = dict(item.checkpoint or {})
        checkpoint.pop("cancel_requested", None)
        checkpoint["manual_retry"] = True
        item.checkpoint = checkpoint
        if item.ingestion_run_id:
            run = db.get(IngestionRun, item.ingestion_run_id)
            if run is not None and run.status in {"failed", "cancelled"}:
                run.status = "queued"
                run.cancel_requested = False
                run.started_at = None
                run.finished_at = None
                run.error_message = ""
        if item.extraction_run_id:
            from .report_graph.models import ExtractionRun

            extraction_run = db.get(
                ExtractionRun,
                item.extraction_run_id,
            )
            if extraction_run is not None and extraction_run.status in {
                "failed",
                "cancelled",
            }:
                extraction_run.status = "queued"
                extraction_run.current_stage = "queued"
                extraction_run.started_at = None
                extraction_run.finished_at = None
                extraction_run.error_message = ""
                stage_status = dict(extraction_run.stage_status or {})
                stage_status.pop("cancellation", None)
                extraction_run.stage_status = stage_status
        if item.export_task_id:
            export_task = db.get(
                DatasetExportTask,
                item.export_task_id,
            )
            if export_task is not None:
                if export_task.file_path:
                    try:
                        Path(export_task.file_path).unlink(
                            missing_ok=True
                        )
                    except OSError:
                        pass
                export_task.status = "queued"
                export_task.progress = 0
                export_task.exported_records = 0
                export_task.error_message = ""
                export_task.cancel_requested = False
                export_task.file_path = ""
                export_task.file_name = ""
                export_task.file_size = 0
                export_task.retry_count += 1
                export_task.started_at = None
                export_task.finished_at = None
                export_task.expires_at = None
        mark_batch_event(
            db,
            batch,
            item=item,
            event_type="manual_retry",
            from_status=old,
            to_status=item.status,
            message="用户请求整批或失败项重试",
        )
    batch.cancel_requested = False
    batch.pause_requested = False
    batch.finished_at = None
    refresh_batch_state(db, batch, status_reason="等待重试")
    return items


def recover_expired_claims(
    db: Session,
    *,
    space_id: str | None = None,
) -> int:
    now = utc_now()
    filters = [
        BulkBatchItem.status == "running",
        BulkBatchItem.claim_token != "",
        or_(
            BulkBatchItem.lease_expires_at.is_(None),
            BulkBatchItem.lease_expires_at <= now,
        ),
    ]
    if space_id:
        filters.append(BulkBatchItem.space_id == space_id)
    items = list(db.scalars(select(BulkBatchItem).where(*filters)).all())
    recovered = 0
    for item in items:
        batch = get_locked_bulk_batch(db, item.batch_id)
        if batch is None:
            continue
        statement = select(BulkBatchItem).where(
            BulkBatchItem.id == item.id,
            BulkBatchItem.status == "running",
            BulkBatchItem.claim_token != "",
            or_(
                BulkBatchItem.lease_expires_at.is_(None),
                BulkBatchItem.lease_expires_at <= now,
            ),
        )
        if db.bind is not None and db.bind.dialect.name in {
            "mysql",
            "mariadb",
            "postgresql",
        }:
            statement = statement.with_for_update()
        item = db.scalar(
            statement.execution_options(populate_existing=True)
        )
        if item is None:
            continue
        old_token = item.claim_token
        if item.ingestion_run_id:
            ingestion_run = db.get(IngestionRun, item.ingestion_run_id)
            if (
                ingestion_run is not None
                and ingestion_run.status == "running"
            ):
                ingestion_run.status = "queued"
                ingestion_run.started_at = None
        if item.extraction_run_id:
            from .report_graph.models import ExtractionRun

            extraction_run = db.get(ExtractionRun, item.extraction_run_id)
            if (
                extraction_run is not None
                and extraction_run.status in {"running", "cancelling"}
            ):
                extraction_run.status = "queued"
                extraction_run.started_at = None
                extraction_run.current_stage = "queued"
        if item.export_task_id:
            export_task = db.get(DatasetExportTask, item.export_task_id)
            if export_task is not None and export_task.status == "running":
                export_task.status = "queued"
                export_task.started_at = None
        if batch.cancel_requested or (item.checkpoint or {}).get("cancel_requested"):
            item.status = "cancelled"
            item.error_type = "cancelled"
            item.error = "租约回收时批次已取消"
            item.finished_at = now
        elif item.retry_count < item.max_retries:
            item.status = "queued"
            item.retry_count += 1
            item.next_attempt_at = now
            item.error_type = "transient"
            item.error = "worker 租约过期，已重新排队"
        else:
            item.status = "failed"
            item.error_type = "transient"
            item.error = "worker 租约多次过期，已达到重试上限"
            item.finished_at = now
        item.claim_token = ""
        item.worker_id = ""
        item.lease_expires_at = None
        mark_batch_event(
            db,
            batch,
            item=item,
            event_type="lease_recovered",
            from_status="running",
            to_status=item.status,
            message=item.error,
            details={"expired_claim_token": old_token},
        )
        refresh_batch_state(db, batch, status_reason=item.error)
        recovered += 1
    if recovered:
        increment("bulk_batch_leases_recovered", recovered)
        db.flush()
    return recovered


def recover_interrupted_bulk_batches(db: Session, *, space_id: str) -> int:
    return recover_expired_claims(db, space_id=space_id)


def _running_counts(
    db: Session,
    batch: BulkBatch,
    item: BulkBatchItem,
) -> dict[str, int]:
    base = select(func.count(BulkBatchItem.id)).where(
        BulkBatchItem.status == "running",
    )
    return {
        "global": int(db.scalar(select(func.count(BulkBatchItem.id)).where(
            BulkBatchItem.status == "running"
        )) or 0),
        "space": int(db.scalar(base.where(BulkBatchItem.space_id == batch.space_id)) or 0),
        "batch": int(db.scalar(base.where(BulkBatchItem.batch_id == batch.id)) or 0),
        "dataset": int(db.scalar(base.where(
            BulkBatchItem.target_dataset_id == item.target_dataset_id
        )) or 0),
        "source": int(db.scalar(base.where(
            BulkBatchItem.source_id == item.source_id
        )) or 0) if item.source_id else 0,
        "graph": int(db.scalar(base.where(
            BulkBatchItem.target_graph_id == item.target_graph_id
        )) or 0) if item.target_graph_id else 0,
        "large": int(db.scalar(base.where(
            BulkBatchItem.file_size >= BULK_LARGE_FILE_THRESHOLD_BYTES
        )) or 0),
    }


def _capacity_reason(db: Session, batch: BulkBatch, item: BulkBatchItem) -> str:
    counts = _running_counts(db, batch, item)
    if pressure_active():
        return "database_pressure"
    if counts["global"] >= BULK_BATCH_MAX_RUNNING_GLOBAL:
        return "global_concurrency"
    if counts["space"] >= BULK_BATCH_MAX_RUNNING_PER_SPACE:
        return "space_concurrency"
    if counts["batch"] >= BULK_BATCH_MAX_RUNNING_PER_BATCH:
        return "batch_concurrency"
    if (
        item.target_dataset_id
        and counts["dataset"] >= BULK_BATCH_MAX_RUNNING_PER_DATASET
    ):
        return "dataset_concurrency"
    if (
        item.item_kind == "file_ingestion"
        and item.file_size >= BULK_LARGE_FILE_THRESHOLD_BYTES
        and counts["large"] >= BULK_LARGE_FILE_CONCURRENCY
    ):
        return "large_file_concurrency"
    if item.source_id and counts["source"] >= BULK_BATCH_MAX_RUNNING_PER_SOURCE:
        return "source_concurrency"
    if (
        item.target_graph_id
        and counts["graph"] >= BULK_BATCH_MAX_RUNNING_PER_SOURCE
    ):
        return "graph_concurrency"
    return ""


def claim_ready_item(
    db: Session,
    *,
    space_id: str,
    worker_id: str,
    allowed_kinds: set[str] | None = None,
) -> BulkBatchItem | None:
    recover_expired_claims(db, space_id=space_id)
    now = utc_now()
    active_batches = list(
        db.scalars(
            select(BulkBatch)
            .where(
                BulkBatch.space_id == space_id,
                BulkBatch.status.in_(
                    ("queued", "running", "waiting_capacity")
                ),
                BulkBatch.pause_requested.is_(False),
                BulkBatch.cancel_requested.is_(False),
            )
            .order_by(
                BulkBatch.created_at.asc(),
                BulkBatch.id.asc(),
            )
        ).all()
    )
    claimable_batches = [
        batch
        for batch in active_batches
        if not bool((batch.config or {}).get("append_open"))
    ]
    if not claimable_batches:
        set_gauge("bulk_batch_claimable", 0)
        return None
    chosen: BulkBatchItem | None = None
    chosen_batch: BulkBatch | None = None
    reason = ""
    scanned = 0
    global_blocked = False
    for candidate_batch in claimable_batches:
        candidate_statement = (
            select(BulkBatchItem)
            .where(
                BulkBatchItem.space_id == space_id,
                BulkBatchItem.batch_id == candidate_batch.id,
                BulkBatchItem.status.in_(CLAIMABLE_ITEM_STATUSES),
                BulkBatchItem.upload_complete.is_(True),
                BulkBatchItem.approval_state.in_(("not_required", "approved")),
                or_(
                    BulkBatchItem.next_attempt_at.is_(None),
                    BulkBatchItem.next_attempt_at <= now,
                ),
            )
            .order_by(
                BulkBatchItem.position.asc(),
                BulkBatchItem.created_at.asc(),
            )
            .limit(50)
        )
        if allowed_kinds:
            candidate_statement = candidate_statement.where(
                BulkBatchItem.item_kind.in_(allowed_kinds)
            )
        batch_candidates = list(db.scalars(candidate_statement).all())
        if not batch_candidates:
            continue
        scanned += len(batch_candidates)
        batch = get_locked_bulk_batch(db, candidate_batch.id, skip_locked=True)
        if batch is None:
            continue
        if batch.status not in {"queued", "running", "waiting_capacity"}:
            continue
        for candidate in batch_candidates:
            item_statement = select(BulkBatchItem).where(
                BulkBatchItem.id == candidate.id,
                BulkBatchItem.status.in_(CLAIMABLE_ITEM_STATUSES),
                BulkBatchItem.upload_complete.is_(True),
                BulkBatchItem.approval_state.in_(("not_required", "approved")),
                or_(
                    BulkBatchItem.next_attempt_at.is_(None),
                    BulkBatchItem.next_attempt_at <= now,
                ),
            )
            if db.bind is not None and db.bind.dialect.name in {
                "mysql",
                "mariadb",
                "postgresql",
            }:
                item_statement = item_statement.with_for_update(skip_locked=True)
            item = db.scalar(
                item_statement.execution_options(populate_existing=True)
            )
            if item is None or (item.checkpoint or {}).get("expanded"):
                continue
            if batch.pause_requested or batch.cancel_requested:
                break
            capacity_reason = _capacity_reason(db, batch, item)
            if capacity_reason:
                if item.status != "waiting_capacity":
                    old = item.status
                    item.status = "waiting_capacity"
                    item.checkpoint = {
                        **(item.checkpoint or {}),
                        "capacity_reason": capacity_reason,
                    }
                    mark_batch_event(
                        db,
                        batch,
                        item=item,
                        event_type="waiting_capacity",
                        from_status=old,
                        to_status="waiting_capacity",
                        message=f"等待容量：{capacity_reason}",
                    )
                    refresh_batch_state(db, batch, status_reason=capacity_reason)
                reason = capacity_reason
                if capacity_reason in {
                    "database_pressure",
                    "global_concurrency",
                    "space_concurrency",
                }:
                    global_blocked = True
                    break
                if capacity_reason == "batch_concurrency":
                    break
                continue
            chosen = item
            chosen_batch = batch
            break
        if global_blocked or chosen is not None:
            break
    if chosen is None or chosen_batch is None:
        if scanned and reason:
            db.flush()
        set_gauge("bulk_batch_claimable", 0)
        return None
    token = new_claim_token()
    old_status = chosen.status
    chosen.status = "running"
    chosen.claim_token = token
    chosen.worker_id = worker_id
    chosen.started_at = chosen.started_at or now
    chosen.heartbeat_at = now
    chosen.lease_expires_at = now + timedelta(seconds=BULK_BATCH_LEASE_SECONDS)
    chosen.next_attempt_at = None
    chosen.error = ""
    chosen.error_type = ""
    checkpoint = dict(chosen.checkpoint or {})
    checkpoint.pop("capacity_reason", None)
    chosen.checkpoint = checkpoint
    if chosen_batch.started_at is None:
        chosen_batch.started_at = now
    mark_batch_event(
        db,
        chosen_batch,
        item=chosen,
        event_type="claimed",
        from_status=old_status,
        to_status="running",
        worker_id=worker_id,
        message="已原子领取并预占容量",
    )
    refresh_batch_state(db, chosen_batch, status_reason="")
    increment("bulk_batch_items_claimed")
    db.flush()
    return chosen


def renew_bulk_lease(
    db: Session,
    *,
    item_id: str,
    claim_token: str,
    worker_id: str,
) -> bool:
    now = utc_now()
    result = db.execute(
        update(BulkBatchItem)
        .where(
            BulkBatchItem.id == item_id,
            BulkBatchItem.status == "running",
            BulkBatchItem.claim_token == claim_token,
        )
        .values(
            heartbeat_at=now,
            lease_expires_at=now + timedelta(seconds=BULK_BATCH_LEASE_SECONDS),
            worker_id=worker_id,
        )
    )
    db.flush()
    return bool(result.rowcount)


def _owned_item(
    db: Session,
    *,
    item_id: str,
    claim_token: str,
) -> BulkBatchItem | None:
    return db.scalar(
        select(BulkBatchItem).where(
            BulkBatchItem.id == item_id,
            BulkBatchItem.status == "running",
            BulkBatchItem.claim_token == claim_token,
        )
    )


def complete_bulk_item(
    db: Session,
    *,
    item_id: str,
    claim_token: str,
    batch_id: str = "",
    message: str = "",
    checkpoint: dict[str, Any] | None = None,
    result: dict[str, Any] | None = None,
) -> bool:
    batch = (
        get_locked_bulk_batch(db, batch_id)
        if batch_id
        else None
    )
    item = _owned_item(db, item_id=item_id, claim_token=claim_token)
    if item is None:
        increment("bulk_batch_stale_completions_rejected")
        return False
    if batch is None:
        batch = get_locked_bulk_batch(db, item.batch_id)
    if batch is None:
        return False
    old = item.status
    item.status = "succeeded"
    item.finished_at = utc_now()
    item.claim_token = ""
    item.worker_id = ""
    item.lease_expires_at = None
    if checkpoint:
        item.checkpoint = {**(item.checkpoint or {}), **checkpoint}
    if result:
        item.item_metadata = {**(item.item_metadata or {}), **result}
        if result.get("ingestion_run_id"):
            item.ingestion_run_id = str(result["ingestion_run_id"])
        if result.get("extraction_run_id"):
            item.extraction_run_id = str(result["extraction_run_id"])
        if result.get("export_task_id"):
            item.export_task_id = str(result["export_task_id"])
    mark_batch_event(
        db,
        batch,
        item=item,
        event_type="succeeded",
        from_status=old,
        to_status="succeeded",
        message=message,
        details=result or {},
    )
    refresh_batch_state(db, batch)
    increment("bulk_batch_items_succeeded")
    return True


def wait_item_for_expansion(
    db: Session,
    *,
    item_id: str,
    claim_token: str,
    batch_id: str = "",
    checkpoint: dict[str, Any],
    message: str,
) -> bool:
    batch = (
        get_locked_bulk_batch(db, batch_id)
        if batch_id
        else None
    )
    item = _owned_item(db, item_id=item_id, claim_token=claim_token)
    if item is None:
        return False
    if batch is None:
        batch = get_locked_bulk_batch(db, item.batch_id)
    if batch is None:
        return False
    old = item.status
    item.status = "waiting_capacity"
    item.checkpoint = {**(item.checkpoint or {}), **checkpoint, "expanded": True}
    item.claim_token = ""
    item.worker_id = ""
    item.lease_expires_at = None
    mark_batch_event(
        db,
        batch,
        item=item,
        event_type="expanded",
        from_status=old,
        to_status="waiting_capacity",
        message=message,
        details=checkpoint,
    )
    refresh_batch_state(db, batch, status_reason="等待动态展开子项完成")
    return True


def fail_bulk_item(
    db: Session,
    *,
    item_id: str,
    claim_token: str,
    batch_id: str = "",
    error: str,
    error_type: str = "permanent",
    retryable: bool | None = None,
) -> bool:
    batch = (
        get_locked_bulk_batch(db, batch_id)
        if batch_id
        else None
    )
    item = _owned_item(db, item_id=item_id, claim_token=claim_token)
    if item is None:
        increment("bulk_batch_stale_failures_rejected")
        return False
    if batch is None:
        batch = get_locked_bulk_batch(db, item.batch_id)
    if batch is None:
        return False
    if retryable is None:
        retryable = error_type in RETRYABLE_ERROR_TYPES
    old = item.status
    item.claim_token = ""
    item.worker_id = ""
    item.lease_expires_at = None
    item.error_type = error_type
    item.error = str(error)[:4000]
    if (
        retryable
        and not batch.cancel_requested
        and item.retry_count < item.max_retries
    ):
        item.retry_count += 1
        delay = min(
            BULK_BATCH_RETRY_MAX_SECONDS,
            BULK_BATCH_RETRY_BASE_SECONDS * (2 ** max(0, item.retry_count - 1)),
        )
        item.status = "queued"
        item.next_attempt_at = utc_now() + timedelta(seconds=delay)
        event_type = "retry_scheduled"
    else:
        item.status = "cancelled" if error_type == "cancelled" else "failed"
        item.finished_at = utc_now()
        event_type = "cancelled" if item.status == "cancelled" else "failed"
    mark_batch_event(
        db,
        batch,
        item=item,
        event_type=event_type,
        from_status=old,
        to_status=item.status,
        message=item.error,
        details={
            "retry_count": item.retry_count,
            "next_attempt_at": (
                item.next_attempt_at.isoformat() if item.next_attempt_at else None
            ),
        },
    )
    refresh_batch_state(db, batch, status_reason=item.error)
    increment(f"bulk_batch_items_{event_type}")
    return True


def serialize_bulk_item(item: BulkBatchItem) -> dict[str, Any]:
    return {
        "id": item.id,
        "batch_id": item.batch_id,
        "parent_item_id": item.parent_item_id,
        "position": item.position,
        "kind": item.item_kind,
        "source_kind": item.source_kind,
        "source_id": item.source_id,
        "source_object": item.source_object,
        "filename": item.filename,
        "file_size": item.file_size,
        "file_sha256": item.file_sha256,
        "target_dataset_id": item.target_dataset_id,
        "target_table_id": item.target_table_id,
        "target_graph_id": item.target_graph_id,
        "template_code": item.template_code,
        "rule_profile_id": item.rule_profile_id,
        "structured_profile_id": item.structured_profile_id,
        "structured_profile_version": item.structured_profile_version,
        "schema_snapshot": item.schema_snapshot or {},
        "table_type": item.table_type,
        "target_report_id": item.target_report_id,
        "idempotency_key": item.idempotency_key,
        "status": item.status,
        "upload_complete": item.upload_complete,
        "approval_state": item.approval_state,
        "retry_count": item.retry_count,
        "max_retries": item.max_retries,
        "checkpoint": item.checkpoint or {},
        "metadata": item.item_metadata or {},
        "error_type": item.error_type,
        "error": item.error,
        "ingestion_run_id": item.ingestion_run_id,
        "extraction_run_id": item.extraction_run_id,
        "export_task_id": item.export_task_id,
        "created_at": item.created_at.isoformat() if item.created_at else None,
        "started_at": item.started_at.isoformat() if item.started_at else None,
        "finished_at": item.finished_at.isoformat() if item.finished_at else None,
        "updated_at": item.updated_at.isoformat() if item.updated_at else None,
    }


def serialize_bulk_batch(batch: BulkBatch) -> dict[str, Any]:
    return {
        "id": batch.id,
        "type": batch.batch_type,
        "space_id": batch.space_id,
        "source_type": batch.source_type,
        "source_id": batch.source_id,
        "target_type": batch.target_type,
        "target_id": batch.target_id,
        "status": batch.status,
        "total": batch.total_items,
        "pending": batch.pending_count,
        "waiting": batch.waiting_count,
        "running": batch.running_count,
        "succeeded": batch.succeeded_count,
        "failed": batch.failed_count,
        "skipped": batch.skipped_count,
        "cancelled": batch.cancelled_count,
        "remaining": max(
            0,
            batch.total_items
            - batch.succeeded_count
            - batch.failed_count
            - batch.skipped_count
            - batch.cancelled_count,
        ),
        "pause_requested": batch.pause_requested,
        "cancel_requested": batch.cancel_requested,
        "config": batch.config or {},
        "summary": batch.summary or {},
        "created_by": batch.created_by,
        "created_at": batch.created_at.isoformat() if batch.created_at else None,
        "started_at": batch.started_at.isoformat() if batch.started_at else None,
        "finished_at": batch.finished_at.isoformat() if batch.finished_at else None,
        "updated_at": batch.updated_at.isoformat() if batch.updated_at else None,
    }


def list_bulk_batches(
    db: Session,
    *,
    space_id: str,
    batch_type: str = "",
    status: str = "",
    page: int = 1,
    page_size: int = 20,
) -> dict[str, Any]:
    filters = [BulkBatch.space_id == space_id]
    if batch_type:
        filters.append(BulkBatch.batch_type == batch_type)
    if status:
        filters.append(BulkBatch.status == status)
    total = int(db.scalar(select(func.count(BulkBatch.id)).where(*filters)) or 0)
    rows = list(
        db.scalars(
            select(BulkBatch)
            .where(*filters)
            .order_by(BulkBatch.created_at.desc(), BulkBatch.id.desc())
            .offset(max(0, page - 1) * page_size)
            .limit(page_size)
        ).all()
    )
    return {
        "items": [serialize_bulk_batch(batch) for batch in rows],
        "total": total,
        "page": page,
        "page_size": page_size,
    }


def page_bulk_items(
    db: Session,
    *,
    batch_id: str,
    status: str = "",
    parent_item_id: str = "",
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    filters = [BulkBatchItem.batch_id == batch_id]
    if status:
        filters.append(BulkBatchItem.status == status)
    if parent_item_id:
        filters.append(BulkBatchItem.parent_item_id == parent_item_id)
    total = int(
        db.scalar(select(func.count(BulkBatchItem.id)).where(*filters)) or 0
    )
    rows = list(
        db.scalars(
            select(BulkBatchItem)
            .where(*filters)
            .order_by(BulkBatchItem.position.asc(), BulkBatchItem.created_at.asc())
            .offset(max(0, page - 1) * page_size)
            .limit(page_size)
        ).all()
    )
    return {
        "items": [serialize_bulk_item(item) for item in rows],
        "total": total,
        "page": page,
        "page_size": page_size,
    }


def page_bulk_events(
    db: Session,
    *,
    batch_id: str,
    page: int = 1,
    page_size: int = 100,
) -> dict[str, Any]:
    total = int(
        db.scalar(
            select(func.count(BulkBatchEvent.id)).where(
                BulkBatchEvent.batch_id == batch_id
            )
        )
        or 0
    )
    rows = list(
        db.scalars(
            select(BulkBatchEvent)
            .where(BulkBatchEvent.batch_id == batch_id)
            .order_by(BulkBatchEvent.created_at.asc(), BulkBatchEvent.id.asc())
            .offset(max(0, page - 1) * page_size)
            .limit(page_size)
        ).all()
    )
    return {
        "items": [
            {
                "id": event.id,
                "batch_id": event.batch_id,
                "item_id": event.item_id,
                "event_type": event.event_type,
                "from_status": event.from_status,
                "to_status": event.to_status,
                "worker_id": event.worker_id,
                "message": event.message,
                "details": event.details or {},
                "created_at": (
                    event.created_at.isoformat() if event.created_at else None
                ),
            }
            for event in rows
        ],
        "total": total,
        "page": page,
        "page_size": page_size,
    }


def bulk_config_snapshot() -> dict[str, Any]:
    return {
        "workers": BULK_BATCH_MAX_RUNNING_GLOBAL,
        "request_file_limit": BULK_BATCH_REQUEST_FILES,
        "max_running_global": BULK_BATCH_MAX_RUNNING_GLOBAL,
        "max_running_per_space": BULK_BATCH_MAX_RUNNING_PER_SPACE,
        "max_running_per_batch": BULK_BATCH_MAX_RUNNING_PER_BATCH,
        "max_running_per_dataset": BULK_BATCH_MAX_RUNNING_PER_DATASET,
        "max_running_per_source": BULK_BATCH_MAX_RUNNING_PER_SOURCE,
        "large_file_threshold_bytes": BULK_LARGE_FILE_THRESHOLD_BYTES,
        "large_file_concurrency": BULK_LARGE_FILE_CONCURRENCY,
        "lease_seconds": BULK_BATCH_LEASE_SECONDS,
        "heartbeat_seconds": BULK_BATCH_HEARTBEAT_SECONDS,
        "poll_seconds": BULK_BATCH_POLL_SECONDS,
        "retry_base_seconds": BULK_BATCH_RETRY_BASE_SECONDS,
        "retry_max_seconds": BULK_BATCH_RETRY_MAX_SECONDS,
        "staging_global_bytes": BULK_BATCH_STAGING_GLOBAL_BYTES,
        "staging_batch_bytes": BULK_BATCH_STAGING_MAX_BYTES,
        "staging_retention_hours": BULK_BATCH_STAGING_RETENTION_HOURS,
        "database_pressure": {
            "pause_threads_running": DB_PRESSURE_THREADS_RUNNING,
            "pause_connections": DB_PRESSURE_CONNECTIONS,
            "resume_threads_running": DB_PRESSURE_RESUME_THREADS_RUNNING,
            "resume_connections": DB_PRESSURE_RESUME_CONNECTIONS,
            "recovery_cooldown_seconds": (
                DB_PRESSURE_RECOVERY_COOLDOWN_SECONDS
            ),
        },
        "total_item_limit": None,
    }


def enqueue_existing_ingestion_run(
    db: Session,
    run: IngestionRun,
    *,
    space_id: str,
    created_by: str = "",
    operation_batch_id: str = "",
    bulk_batch_id: str = "",
    owner_metadata: dict[str, Any] | None = None,
) -> tuple[BulkBatch, BulkBatchItem]:
    """Attach an already-persisted legacy ingestion run to the durable queue."""

    operation_key = operation_batch_id or str(run.batch_id or "")
    batch = None
    if bulk_batch_id:
        batch = db.get(BulkBatch, bulk_batch_id)
        if (
            batch is None
            or batch.space_id != space_id
            or batch.batch_type != "file_ingestion"
        ):
            raise ValueError("目标批量任务不存在")
        if batch.status in TERMINAL_BATCH_STATUSES:
            raise ValueError("已经结束的批次不能继续追加")
    if batch is None and operation_key:
        batch = db.scalar(
            select(BulkBatch).where(
                BulkBatch.space_id == space_id,
                BulkBatch.batch_type == "file_ingestion",
                BulkBatch.source_type == "upload_operation",
                BulkBatch.source_id == operation_key,
                BulkBatch.status.in_(
                    (
                        "queued",
                        "running",
                        "waiting_capacity",
                        "waiting_approval",
                        "paused",
                    )
                ),
            )
        )
    if batch is None:
        batch = create_bulk_batch(
            db,
            batch_type="file_ingestion",
            space_id=space_id,
            created_by=created_by,
            source_type="upload_operation" if operation_key else "upload",
            source_id=operation_key,
            target_type="dataset",
            target_id=run.dataset_id,
            config={
                "item_kind": "file_ingestion",
                "template_code": run.template_code,
                "request_file_limit": BULK_BATCH_REQUEST_FILES,
            },
        )
    item = _append_item(
        db,
        batch,
        item_kind="file_ingestion",
        idempotency_key=f"run:{run.id}",
        position=int(batch.total_items or 0) + 1,
        source_kind="upload",
        source_id=run.source_id or "",
        source_object=run.source_object or run.original_name,
        filename=run.original_name,
        file_path=run.source_path,
        staging_path=run.source_path,
        file_size=run.file_size,
        file_sha256=run.fingerprint,
        target_dataset_id=run.dataset_id,
        target_table_id=run.table_id,
        template_code=run.template_code,
        structured_profile_id=run.structured_profile_id,
        structured_profile_version=run.structured_profile_version,
        schema_snapshot=run.schema_snapshot,
        status="queued",
        upload_complete=True,
        approval_state="not_required",
        checkpoint={"legacy_run": True},
        item_metadata={
            **(owner_metadata or {}),
            "source_kind": "upload",
            "filename": run.original_name,
            **(
                {
                    "structured_profile": run.source_context.get(
                        "structured_profile"
                    )
                }
                if isinstance(run.source_context, dict)
                and isinstance(
                    run.source_context.get("structured_profile"),
                    dict,
                )
                else {}
            ),
        },
    )
    item.ingestion_run_id = run.id
    run.bulk_batch_id = batch.id
    run.bulk_item_id = item.id
    refresh_batch_state(db, batch)
    db.flush()
    return batch, item


def enqueue_existing_extraction_run(
    db: Session,
    *,
    batch: BulkBatch,
    run,
    filename: str,
    viewer_metadata: dict[str, Any],
    rule_snapshot: dict[str, Any],
    target_graph_id: str = "",
    table_type: str = "",
    file_path: str = "",
    file_size: int = 0,
    file_sha256: str = "",
    item_kind: str = "report_extraction",
    item_metadata: dict[str, Any] | None = None,
) -> BulkBatchItem:
    """Persist the report context before a no-Agent run enters the queue."""

    item = _append_item(
        db,
        batch,
        item_kind=item_kind,
        idempotency_key=f"extraction-run:{run.id}",
        position=int(batch.total_items or 0) + 1,
        source_kind="upload",
        source_id=batch.source_id,
        source_object=filename,
        filename=filename,
        file_path=file_path,
        staging_path=file_path,
        file_size=file_size,
        file_sha256=file_sha256,
        target_graph_id=target_graph_id or batch.target_id,
        rule_profile_id=str(rule_snapshot.get("profile_id") or ""),
        table_type=table_type,
        status=(
            "succeeded"
            if str(getattr(run, "status", "queued"))
            in {"success", "success_with_warnings"}
            else "queued"
        ),
        upload_complete=True,
        approval_state="not_required",
        checkpoint={
            "rule_snapshot": rule_snapshot,
            "timezone": str(getattr(run, "timezone", "Asia/Shanghai")),
        },
        item_metadata={
            "viewer": viewer_metadata,
            "rule_snapshot": rule_snapshot,
            **(item_metadata or {}),
        },
    )
    if item.status == "succeeded":
        item.finished_at = utc_now()
    item.extraction_run_id = run.id
    run.bulk_batch_id = batch.id
    run.bulk_item_id = item.id
    refresh_batch_state(db, batch)
    db.flush()
    return item


def sync_extraction_run_bulk_item(db: Session, run) -> BulkBatchItem | None:
    """Mirror externally scheduled extraction status into its durable batch item."""

    item = db.scalar(
        select(BulkBatchItem)
        .where(BulkBatchItem.extraction_run_id == run.id)
        .order_by(BulkBatchItem.created_at.desc())
        .limit(1)
    )
    if item is None:
        return None
    status_map = {
        "queued": "queued",
        "running": "running",
        "cancelling": "running",
        "success": "succeeded",
        "success_with_warnings": "succeeded",
        "failed": "failed",
        "cancelled": "cancelled",
    }
    worker_managed = item.status == "running" and bool(item.claim_token)
    if not worker_managed:
        item.status = status_map.get(str(run.status or ""), item.status)
    if item.status == "running":
        item.started_at = item.started_at or utc_now()
        item.heartbeat_at = utc_now()
    if not worker_managed and item.status in TERMINAL_ITEM_STATUSES:
        item.finished_at = run.finished_at or utc_now()
    if run.error_message and not worker_managed:
        item.error = str(run.error_message)[:4000]
        item.error_type = "transient"
    item.checkpoint = {
        **(item.checkpoint or {}),
        "extraction_status": run.status,
        "counts": run.counts or {},
    }
    batch = db.get(BulkBatch, item.batch_id)
    if batch is not None:
        refresh_batch_state(db, batch)
    return item
