# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from typing import Any

from sqlalchemy import func, select

from .ingestion_service import activate_dataset_version
from .models import (
    Dataset,
    DatasetAuditLog,
    DatasetRecordSnapshot,
    DatasetTable,
    IngestionBatch,
    IngestionRun,
    utc_now,
)
from .table_record_service import (
    compare_record_sets,
    create_version_snapshot,
    current_table_records,
    load_version_snapshot,
    replace_current_records,
)


class VersionConflictError(RuntimeError):
    pass


def write_audit_log(
    db,
    *,
    dataset_id: str,
    table_id: str = "",
    action: str,
    actor: str,
    object_type: str,
    object_id: str,
    details: dict[str, Any] | None = None,
) -> None:
    db.add(
        DatasetAuditLog(
            dataset_id=dataset_id,
            table_id=table_id,
            action=action,
            actor=actor,
            object_type=object_type,
            object_id=object_id,
            details=details or {},
        )
    )


def restore_preview(
    db,
    *,
    table: DatasetTable,
    target_run: IngestionRun,
) -> dict[str, Any]:
    reason = ""
    can_restore = True
    if target_run.status != "success":
        can_restore = False
        reason = "只有成功完成的历史版本可以恢复"
    snapshot_count = int(
        db.scalar(
            select(func.count(DatasetRecordSnapshot.id)).where(
                DatasetRecordSnapshot.table_id == table.id,
                DatasetRecordSnapshot.run_id == target_run.id,
            )
        )
        or 0
    )
    if can_restore and target_run.id != table.current_run_id and snapshot_count == 0:
        can_restore = False
        reason = "该历史版本没有可恢复的完整数据快照"
    current_records = current_table_records(db, table)
    target_records = load_version_snapshot(db, table, target_run.id)
    comparison = compare_record_sets(current_records, target_records)
    no_change = (
        comparison["added_count"] == 0
        and comparison["modified_count"] == 0
        and comparison["deleted_count"] == 0
    )
    return {
        "dataset_id": table.dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        "target_run_id": target_run.id,
        "target_version_number": target_run.version_number,
        "current_run_id": table.current_run_id,
        "current_version_number": table.current_version_number,
        "can_restore": can_restore,
        "reason": reason,
        "no_change": no_change,
        "summary": {
            "added_count": comparison["added_count"],
            "modified_count": comparison["modified_count"],
            "deleted_count": comparison["deleted_count"],
            "unchanged_count": comparison["unchanged_count"],
        },
        "changes": comparison,
    }


def restore_table_version(
    db,
    *,
    table: DatasetTable,
    target_run: IngestionRun,
    expected_current_run_id: str,
    reason: str,
    confirm: bool,
    actor: str,
) -> dict[str, Any]:
    if not confirm:
        raise ValueError("恢复历史版本需要明确确认")
    if not reason.strip():
        raise ValueError("恢复历史版本必须填写恢复原因")
    locked_table = db.scalar(
        select(DatasetTable)
        .where(DatasetTable.id == table.id)
        .with_for_update()
    )
    if locked_table is None:
        raise ValueError("目标表不存在")
    if (
        locked_table.current_run_id
        and expected_current_run_id
        and locked_table.current_run_id != expected_current_run_id
    ):
        raise VersionConflictError(
            "当前版本在预览后已发生变化，请重新预览并确认"
        )
    if target_run.table_id != locked_table.id or target_run.status != "success":
        raise ValueError("目标历史版本不可恢复")
    snapshot_count = int(
        db.scalar(
            select(func.count(DatasetRecordSnapshot.id)).where(
                DatasetRecordSnapshot.table_id == locked_table.id,
                DatasetRecordSnapshot.run_id == target_run.id,
            )
        )
        or 0
    )
    if target_run.id != locked_table.current_run_id and snapshot_count == 0:
        raise ValueError("目标历史版本缺少完整数据快照，不能恢复")
    current_records = current_table_records(db, locked_table)
    target_records = load_version_snapshot(db, locked_table, target_run.id)
    comparison = compare_record_sets(current_records, target_records)
    if (
        comparison["added_count"] == 0
        and comparison["modified_count"] == 0
        and comparison["deleted_count"] == 0
    ):
        return {
            "no_change": True,
            "message": "目标版本内容与当前版本一致，未生成新版本",
            "current_run_id": locked_table.current_run_id,
            "current_version_number": locked_table.current_version_number,
        }

    now = utc_now()
    batch = IngestionBatch(
        dataset_id=locked_table.dataset_id,
        original_name=target_run.original_name,
        file_sha256=target_run.fingerprint,
        file_size=target_run.file_size,
        source="restore",
        resource_key=target_run.resource_key,
        member_key=target_run.member_key,
        raw_snapshot_path=target_run.raw_snapshot_path or target_run.source_path,
        raw_snapshot_sha256=target_run.raw_snapshot_sha256 or target_run.fingerprint,
        raw_snapshot_format=target_run.file_type,
        status="running",
        created_at=now,
    )
    db.add(batch)
    db.flush()
    restore_run = IngestionRun(
        dataset_id=locked_table.dataset_id,
        table_id=locked_table.id,
        batch_id=batch.id,
        source_id=target_run.source_id,
        template_code=target_run.template_code,
        pipeline_signature=target_run.pipeline_signature or target_run.template_code,
        status="running",
        original_name=target_run.original_name,
        file_type=target_run.file_type,
        media_type=target_run.media_type,
        source_object=target_run.source_object,
        source_context={
            **(target_run.source_context or {}),
            "restore_mode": "restore",
            "restored_from_run_id": target_run.id,
        },
        file_size=target_run.file_size,
        fingerprint=target_run.fingerprint,
        dedupe_fingerprint=target_run.dedupe_fingerprint,
        resource_key=target_run.resource_key,
        member_key=target_run.member_key,
        source_path=target_run.source_path,
        artifact_path=target_run.artifact_path,
        raw_snapshot_path=target_run.raw_snapshot_path,
        raw_snapshot_sha256=target_run.raw_snapshot_sha256,
        raw_row_count=target_run.raw_row_count,
        raw_snapshot_status=target_run.raw_snapshot_status,
        restored_from_run_id=target_run.id,
        restore_mode="restore",
        started_at=now,
        created_at=now,
    )
    db.add(restore_run)
    db.flush()
    outcomes: list[dict[str, Any]] = [
        {
            "change_type": "added",
            "after": item,
        }
        for item in comparison["added"]
    ]
    outcomes.extend(
        {
            "change_type": "modified",
            "before": item["before"],
            "after": item["after"],
        }
        for item in comparison["modified"]
    )
    outcomes.extend(
        {
            "change_type": "deleted",
            "before": item,
        }
        for item in comparison["deleted"]
    )
    outcomes.extend(
        {
            "change_type": "unchanged",
            "after": item,
        }
        for item in target_records
        if item
    )
    inserted, modified, deleted = replace_current_records(
        db,
        table=locked_table,
        run=restore_run,
        target_records=target_records,
        outcomes=outcomes,
    )
    restore_run.fetched_count = len(target_records)
    restore_run.inserted_count = inserted
    restore_run.updated_count = modified
    restore_run.duplicate_count = comparison["unchanged_count"]
    restore_run.error_count = 0
    restore_run.status = "success"
    restore_run.finished_at = utc_now()
    restore_run.quality_metadata = {
        "restore": {
            "restored_from_run_id": target_run.id,
            "restored_from_version": target_run.version_number,
            "reason": reason.strip(),
            "actor": actor,
            "summary": comparison,
        }
    }
    activate_dataset_version(db, restore_run)
    # activate_dataset_version refreshes and may re-read the table row, so set
    # the restored count after activation and before the final commit.
    locked_table.record_count = len(target_records)
    create_version_snapshot(
        db,
        table=locked_table,
        run=restore_run,
        outcomes=outcomes,
    )
    dataset = db.get(Dataset, locked_table.dataset_id)
    if dataset is not None:
        db.flush()
        dataset.record_count = int(
            db.scalar(
                select(func.coalesce(func.sum(DatasetTable.record_count), 0))
                .where(DatasetTable.dataset_id == dataset.id)
            )
            or 0
        )
        dataset.last_ingested_at = restore_run.finished_at
    batch.status = "success"
    batch.completed_at = restore_run.finished_at
    write_audit_log(
        db,
        dataset_id=locked_table.dataset_id,
        table_id=locked_table.id,
        action="version_restore",
        actor=actor,
        object_type="dataset_table_version",
        object_id=restore_run.id,
        details={
            "restored_from_run_id": target_run.id,
            "restored_from_version": target_run.version_number,
            "new_version": restore_run.version_number,
            "reason": reason.strip(),
            "added": comparison["added_count"],
            "modified": comparison["modified_count"],
            "deleted": comparison["deleted_count"],
        },
    )
    db.commit()
    db.refresh(restore_run)
    db.refresh(locked_table)
    return {
        "no_change": False,
        "run_id": restore_run.id,
        "new_version_number": restore_run.version_number,
        "restored_from_run_id": target_run.id,
        "restored_from_version_number": target_run.version_number,
        "restore_mode": "restore",
        "summary": {
            "added_count": comparison["added_count"],
            "modified_count": comparison["modified_count"],
            "deleted_count": comparison["deleted_count"],
            "unchanged_count": comparison["unchanged_count"],
        },
    }
