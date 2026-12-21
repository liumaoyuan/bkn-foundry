# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from typing import Any

from sqlalchemy import and_, func, or_, select

from .dataset_table_service import (
    stable_record_id_for_table,
    recalculate_dataset_record_count,
)
from .ingestion_service import activate_dataset_version
from .models import (
    AgentBatchItem,
    AgentBatchPlan,
    DataAsset,
    DatasetRecord,
    DatasetRecordDedupe,
    DatasetRecordRevision,
    DatasetRecordSnapshot,
    Dataset,
    DatasetAuditLog,
    DatasetTable,
    DatasetTablePublication,
    IngestionBatch,
    IngestionRun,
    utc_now,
)
from .record_storage import business_record_key
from .storage import storage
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


def _mark_manual_override(table: DatasetTable) -> None:
    table.source_metadata = {
        **dict(table.source_metadata or {}),
        "manual_override": True,
    }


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
        operation_type="restore",
        change_reason=reason.strip(),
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
        recalculate_dataset_record_count(
            db,
            dataset,
            create_default=False,
        )
        dataset.last_ingested_at = restore_run.finished_at
    _mark_manual_override(locked_table)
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


def _manual_payload_fingerprint(
    data_type: str,
    payload: dict[str, Any],
) -> str:
    canonical = json.dumps(
        {
            "data_type": data_type,
            "payload": payload,
            "source_object": "",
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _lock_version_table(
    db,
    table: DatasetTable,
    *,
    expected_current_run_id: str,
) -> DatasetTable:
    locked = db.scalar(
        select(DatasetTable)
        .where(DatasetTable.id == table.id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if locked is None or str(locked.lifecycle_status or "active") == "deleted":
        raise ValueError("目标表不存在或已删除")
    active = db.scalar(
        select(IngestionRun.id)
        .where(
            IngestionRun.table_id == locked.id,
            IngestionRun.status.in_(["queued", "running"]),
        )
        .limit(1)
    )
    if active:
        raise VersionConflictError("表仍有运行中的入库任务，请稍后再操作")
    active_batch = db.scalar(
        select(AgentBatchItem.id)
        .join(
            AgentBatchPlan,
            AgentBatchPlan.id == AgentBatchItem.plan_id,
        )
        .where(
            AgentBatchItem.status.in_(["queued", "running"]),
            AgentBatchPlan.status.in_(["approved", "running"]),
            or_(
                AgentBatchItem.target_table_id == locked.id,
                and_(
                    or_(
                        AgentBatchItem.target_table_id.is_(None),
                        AgentBatchItem.target_table_id == "",
                    ),
                    AgentBatchItem.target_dataset_id == locked.dataset_id,
                ),
            ),
        )
        .limit(1)
    )
    if active_batch:
        raise VersionConflictError(
            "表仍被待执行或运行中的入库批次引用，请稍后再操作"
        )
    if (
        expected_current_run_id
        and str(locked.current_run_id or "") != expected_current_run_id
    ):
        raise VersionConflictError("当前版本已变化，请刷新后重新确认")
    return locked


def _find_current_record(
    table: DatasetTable,
    records: list[dict[str, Any]],
    identifier: str,
) -> dict[str, Any] | None:
    requested = str(identifier or "").strip()
    if not requested:
        return None
    direct = next(
        (item for item in records if str(item.get("id") or "") == requested),
        None,
    )
    if direct is not None:
        return direct
    return next(
        (
            item
            for item in records
            if stable_record_id_for_table(
                dataset_id=table.dataset_id,
                table=table,
                fingerprint=str(item.get("fingerprint") or ""),
                record_key=str(item.get("record_key") or ""),
            )
            == requested
        ),
        None,
    )


def _create_manual_version_run(
    db,
    *,
    table: DatasetTable,
    action: str,
    reason: str,
    actor: str,
    deleted_count: int = 0,
) -> tuple[IngestionBatch, IngestionRun]:
    previous = (
        db.get(IngestionRun, table.current_run_id)
        if table.current_run_id
        else None
    )
    now = utc_now()
    fingerprint = hashlib.sha256(
        f"{action}\0{table.id}\0{reason}\0{actor}\0{now.isoformat()}".encode(
            "utf-8"
        )
    ).hexdigest()
    batch = IngestionBatch(
        dataset_id=table.dataset_id,
        original_name=f"{action}: {table.display_name}"[:255],
        file_sha256=fingerprint,
        file_size=0,
        source="version_management",
        resource_key=(
            previous.resource_key if previous is not None else f"table:{table.id}"
        ),
        member_key=(
            previous.member_key if previous is not None else "manual"
        ),
        raw_snapshot_format="version_operation",
        status="running",
        created_at=now,
    )
    db.add(batch)
    db.flush()
    run = IngestionRun(
        dataset_id=table.dataset_id,
        table_id=table.id,
        batch_id=batch.id,
        source_id=previous.source_id if previous is not None else None,
        template_code=(
            previous.template_code
            if previous is not None
            else str((table.source_metadata or {}).get("pipeline_code") or "tabular_standard")
        ),
        pipeline_signature=(
            previous.pipeline_signature
            if previous is not None
            else str((table.source_metadata or {}).get("pipeline_code") or "version_management")
        ),
        status="running",
        original_name=f"{action}: {table.display_name}"[:255],
        file_type=previous.file_type if previous is not None else "unknown",
        media_type=previous.media_type if previous is not None else "",
        source_object=(
            previous.source_object if previous is not None else table.display_name
        ),
        source_context={
            "kind": "version_management",
            "action": action,
            "reason": reason,
            "actor": actor,
        },
        fingerprint=fingerprint,
        dedupe_fingerprint="",
        resource_key=(
            previous.resource_key if previous is not None else f"table:{table.id}"
        ),
        member_key=(
            previous.member_key if previous is not None else "manual"
        ),
        deleted_count=deleted_count,
        operation_type=action,
        change_reason=reason,
        started_at=now,
        created_at=now,
    )
    db.add(run)
    db.flush()
    return batch, run


def _finish_manual_version_run(
    db,
    *,
    table: DatasetTable,
    batch: IngestionBatch,
    run: IngestionRun,
    records: list[dict[str, Any]],
    outcomes: list[dict[str, Any]],
    action: str,
    reason: str,
    actor: str,
) -> None:
    now = utc_now()
    inserted, modified, deleted = replace_current_records(
        db,
        table=table,
        run=run,
        target_records=records,
        outcomes=outcomes,
    )
    run.inserted_count = inserted
    run.updated_count = modified
    run.deleted_count = max(int(run.deleted_count or 0), deleted)
    run.duplicate_count = 0
    run.error_count = 0
    run.fetched_count = len(records)
    run.status = "success"
    run.finished_at = now
    activate_dataset_version(db, run, content_changed=True)
    table.record_count = len(records)
    create_version_snapshot(
        db,
        table=table,
        run=run,
        outcomes=outcomes,
    )
    dataset = db.get(Dataset, table.dataset_id)
    if dataset is not None:
        recalculate_dataset_record_count(
            db,
            dataset,
            create_default=False,
        )
        dataset.last_ingested_at = now
    batch.status = "success"
    batch.completed_at = now
    write_audit_log(
        db,
        dataset_id=table.dataset_id,
        table_id=table.id,
        action=f"version_{action}",
        actor=actor,
        object_type="dataset_table",
        object_id=table.id,
        details={
            "reason": reason,
            "inserted": inserted,
            "modified": modified,
            "deleted": run.deleted_count,
            "version_number": run.version_number,
            "dataset_version_number": run.dataset_version_number,
        },
    )


def update_table_records(
    db,
    *,
    table: DatasetTable,
    updates: list[dict[str, Any]],
    expected_current_run_id: str,
    reason: str,
    actor: str,
    confirm: bool,
    replace_payload: bool = False,
    action: str = "edit",
) -> dict[str, Any]:
    if not confirm:
        raise ValueError("修改数据需要明确确认")
    if not reason.strip():
        raise ValueError("修改数据必须填写原因")
    if not updates:
        raise ValueError("没有需要修改的记录")
    locked = _lock_version_table(
        db,
        table,
        expected_current_run_id=expected_current_run_id,
    )
    _mark_manual_override(locked)
    current_records = current_table_records(db, locked)
    next_records = [deepcopy(item) for item in current_records]
    outcomes: list[dict[str, Any]] = []
    changed = 0
    for update in updates:
        identifier = str(
            update.get("record_id")
            or update.get("stable_record_id")
            or ""
        ).strip()
        target = _find_current_record(locked, next_records, identifier)
        if target is None:
            raise ValueError(f"记录不存在或不属于当前表：{identifier or '<empty>'}")
        patch = update.get("payload") or update.get("patch") or {}
        if not isinstance(patch, dict):
            raise ValueError("记录修改内容必须是 JSON 对象")
        before = deepcopy(target)
        after_payload = (
            deepcopy(patch)
            if bool(update.get("replace_payload", replace_payload))
            else {**deepcopy(target.get("payload") or {}), **deepcopy(patch)}
        )
        if after_payload == (target.get("payload") or {}):
            continue
        data_type = str(target.get("data_type") or "row")
        fingerprint = _manual_payload_fingerprint(data_type, after_payload)
        collision = next(
            (
                item
                for item in next_records
                if item is not target
                and (
                    str(item.get("fingerprint") or "") == fingerprint
                    or (
                        str(item.get("data_type") or "row") == data_type
                        and (item.get("payload") or {}) == after_payload
                    )
                )
            ),
            None,
        )
        if collision is not None:
            raise ValueError("修改后的内容与当前表中其他记录重复")
        before_fingerprint = str(target.get("fingerprint") or "")
        before_key = str(target.get("record_key") or "")
        if locked.upsert_keys:
            next_business_key = business_record_key(
                list(locked.upsert_keys or []),
                after_payload,
            )
            if not next_business_key:
                raise ValueError(
                    "修改后的业务主键为空："
                    + ", ".join(locked.upsert_keys or [])
                )
            previous_business_key = business_record_key(
                list(locked.upsert_keys or []),
                target.get("payload") or {},
            )
            if next_business_key != previous_business_key:
                record_key = next_business_key
            else:
                record_key = before_key or before_fingerprint
        else:
            record_key = before_key or before_fingerprint
        target.update(
            {
                "fingerprint": fingerprint,
                "record_key": record_key,
                "payload": after_payload,
                "data_type": data_type,
            }
        )
        if update.get("asset_path") is not None:
            target["asset_path"] = str(update.get("asset_path") or "")
        outcomes.append(
            {
                "change_type": "modified",
                "before": before,
                "after": deepcopy(target),
            }
        )
        changed += 1
    if not changed:
        return {
            "no_change": True,
            "message": "修改内容与当前版本一致，未生成新版本",
            "current_version_number": locked.current_version_number,
            "current_run_id": locked.current_run_id,
        }
    batch, run = _create_manual_version_run(
        db,
        table=locked,
        action=action,
        reason=reason,
        actor=actor,
    )
    _finish_manual_version_run(
        db,
        table=locked,
        batch=batch,
        run=run,
        records=next_records,
        outcomes=outcomes,
        action=action,
        reason=reason,
        actor=actor,
    )
    db.commit()
    db.refresh(run)
    db.refresh(locked)
    return {
        "no_change": False,
        "run_id": run.id,
        "new_version_number": run.version_number,
        "dataset_version_number": run.dataset_version_number,
        "updated_count": changed,
    }


def delete_table_records(
    db,
    *,
    table: DatasetTable,
    identifiers: list[str],
    expected_current_run_id: str,
    reason: str,
    actor: str,
    confirm: bool,
    permanent: bool = False,
) -> dict[str, Any]:
    if not confirm:
        raise ValueError("删除数据需要明确确认")
    if not reason.strip():
        raise ValueError("删除数据必须填写原因")
    if not identifiers:
        raise ValueError("请选择需要删除的记录")
    locked = _lock_version_table(
        db,
        table,
        expected_current_run_id=expected_current_run_id,
    )
    _mark_manual_override(locked)
    current_records = current_table_records(db, locked)
    targets: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for identifier in identifiers:
        target = _find_current_record(locked, current_records, identifier)
        if target is None:
            raise ValueError(f"记录不存在或不属于当前表：{identifier}")
        record_id = str(target.get("id") or "")
        if record_id in seen_ids:
            continue
        seen_ids.add(record_id)
        targets.append(target)
    target_ids = {str(item.get("id") or "") for item in targets}
    target_fingerprints = {
        str(item.get("fingerprint") or "") for item in targets
    }
    outcomes = [
        {
            "change_type": "deleted",
            "before": deepcopy(item),
            "after": {},
        }
        for item in targets
    ]
    remaining = [
        deepcopy(item)
        for item in current_records
        if str(item.get("id") or "") not in target_ids
    ]
    asset_paths: set[str] = set()
    for target in targets:
        if target.get("asset_path"):
            asset_paths.add(str(target["asset_path"]))
        payload = target.get("payload") or {}
        for key in (
            "sourceUri",
            "source_uri",
            "artifact_path",
            "thumbnailPath",
            "thumbnail_path",
            "previewPath",
            "preview_path",
        ):
            value = str(payload.get(key) or "").strip()
            if value:
                asset_paths.add(value)
    affected_run_ids = {
        str(item.get("run_id") or "")
        for item in targets
        if item.get("run_id")
    }
    for run_id in affected_run_ids:
        dedupe_run = db.get(IngestionRun, run_id)
        if dedupe_run is not None:
            # A deleted current record must not block re-uploading the same
            # source and restoring it as a new version.
            dedupe_run.dedupe_fingerprint = ""
    if permanent:
        db.query(DatasetRecordSnapshot).filter(
            DatasetRecordSnapshot.table_id == locked.id,
            (
                DatasetRecordSnapshot.record_id.in_(target_ids)
                | DatasetRecordSnapshot.fingerprint.in_(target_fingerprints)
            ),
        ).delete(synchronize_session=False)
        db.query(DatasetRecordRevision).filter(
            DatasetRecordRevision.table_id == locked.id,
            DatasetRecordRevision.record_id.in_(target_ids),
        ).delete(synchronize_session=False)
    batch, run = _create_manual_version_run(
        db,
        table=locked,
        action="permanent_delete" if permanent else "delete",
        reason=reason,
        actor=actor,
        deleted_count=len(targets),
    )
    _finish_manual_version_run(
        db,
        table=locked,
        batch=batch,
        run=run,
        records=remaining,
        outcomes=outcomes,
        action="permanent_delete" if permanent else "delete",
        reason=reason,
        actor=actor,
    )
    if permanent:
        for run_id in affected_run_ids:
            remaining_snapshots = int(
                db.scalar(
                    select(func.count(DatasetRecordSnapshot.id)).where(
                        DatasetRecordSnapshot.run_id == run_id
                    )
                )
                or 0
            )
            if remaining_snapshots:
                continue
            source_run = db.get(IngestionRun, run_id)
            if source_run is not None:
                source_run.source_path = ""
                source_run.artifact_path = ""
            assets = list(
                db.scalars(
                    select(DataAsset).where(DataAsset.run_id == run_id)
                ).all()
            )
            for asset in assets:
                asset_paths.update(
                    path
                    for path in (
                        asset.stored_path,
                        asset.thumbnail_path,
                        asset.preview_path,
                    )
                    if path
                )
                db.delete(asset)
    db.commit()
    if permanent and asset_paths:
        referenced_paths = set(
            db.scalars(
                select(DatasetRecordSnapshot.asset_path).where(
                    DatasetRecordSnapshot.asset_path != ""
                )
            ).all()
        )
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
                path
                for path in (stored_path, thumbnail_path, preview_path)
                if path
            )
        for path in asset_paths - referenced_paths:
            try:
                storage.delete(path)
            except Exception:
                pass
    db.refresh(run)
    db.refresh(locked)
    return {
        "no_change": False,
        "run_id": run.id,
        "new_version_number": run.version_number,
        "dataset_version_number": run.dataset_version_number,
        "deleted_count": len(targets),
        "permanent": permanent,
    }


def logical_delete_dataset_table(
    db,
    *,
    table: DatasetTable,
    reason: str,
    actor: str,
    confirm: bool,
    expected_current_run_id: str = "",
) -> dict[str, Any]:
    if not confirm:
        raise ValueError("删除整表需要明确确认")
    if not reason.strip():
        raise ValueError("删除整表必须填写原因")
    locked = _lock_version_table(
        db,
        table,
        expected_current_run_id=(
            expected_current_run_id or table.current_run_id
        ),
    )
    _mark_manual_override(locked)
    records = current_table_records(db, locked)
    batch, run = _create_manual_version_run(
        db,
        table=locked,
        action="delete_table",
        reason=reason,
        actor=actor,
        deleted_count=len(records),
    )
    now = utc_now()
    run.fetched_count = len(records)
    run.deleted_count = len(records)
    run.status = "success"
    run.finished_at = now
    activate_dataset_version(db, run, content_changed=True)
    create_version_snapshot(
        db,
        table=locked,
        run=run,
        outcomes=[],
    )
    locked.lifecycle_status = "deleted"
    locked.deleted_at = now
    dataset = db.get(Dataset, locked.dataset_id)
    if dataset is not None:
        recalculate_dataset_record_count(
            db,
            dataset,
            create_default=False,
        )
        dataset.last_ingested_at = now
    batch.status = "success"
    batch.completed_at = now
    db.query(DatasetTablePublication).filter(
        DatasetTablePublication.table_id == locked.id
    ).update(
        {
            DatasetTablePublication.status: "stale",
            DatasetTablePublication.last_error: "表已从当前版本删除",
        },
        synchronize_session=False,
    )
    write_audit_log(
        db,
        dataset_id=locked.dataset_id,
        table_id=locked.id,
        action="table_delete_current_version",
        actor=actor,
        object_type="dataset_table",
        object_id=locked.id,
        details={
            "reason": reason,
            "deleted_count": len(records),
            "version_number": run.version_number,
            "dataset_version_number": run.dataset_version_number,
        },
    )
    db.commit()
    return {
        "run_id": run.id,
        "dataset_version_number": run.dataset_version_number,
        "deleted_count": len(records),
    }


def restore_deleted_dataset_table(
    db,
    *,
    table: DatasetTable,
    reason: str,
    actor: str,
    confirm: bool,
) -> dict[str, Any]:
    if not confirm or not reason.strip():
        raise ValueError("恢复表需要确认并填写原因")
    locked = db.scalar(
        select(DatasetTable)
        .where(DatasetTable.id == table.id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if locked is None or str(locked.lifecycle_status or "active") != "deleted":
        raise ValueError("表不存在或不在已删除状态")
    locked.lifecycle_status = "active"
    locked.deleted_at = None
    _mark_manual_override(locked)
    records = current_table_records(db, locked)
    batch, run = _create_manual_version_run(
        db,
        table=locked,
        action="restore_table",
        reason=reason,
        actor=actor,
    )
    now = utc_now()
    run.fetched_count = len(records)
    run.status = "success"
    run.finished_at = now
    activate_dataset_version(db, run, content_changed=True)
    create_version_snapshot(
        db,
        table=locked,
        run=run,
        outcomes=[],
    )
    batch.status = "success"
    batch.completed_at = now
    dataset = db.get(Dataset, locked.dataset_id)
    if dataset is not None:
        recalculate_dataset_record_count(
            db,
            dataset,
            create_default=False,
        )
    write_audit_log(
        db,
        dataset_id=locked.dataset_id,
        table_id=locked.id,
        action="table_restore",
        actor=actor,
        object_type="dataset_table",
        object_id=locked.id,
        details={"reason": reason, "run_id": run.id},
    )
    db.commit()
    return {
        "run_id": run.id,
        "dataset_version_number": run.dataset_version_number,
        "record_count": len(records),
    }


def mark_dataset_deleted(
    db,
    *,
    dataset: Dataset,
    reason: str,
    actor: str,
    deleted: bool,
) -> dict[str, Any]:
    now = utc_now()
    dataset.lifecycle_status = "deleted" if deleted else "active"
    dataset.current_version_number = int(dataset.current_version_number or 0) + 1
    db.query(IngestionRun).filter(
        IngestionRun.dataset_id == dataset.id,
        IngestionRun.table_id.is_(None),
        IngestionRun.is_current.is_(True),
    ).update(
        {IngestionRun.is_current: False},
        synchronize_session=False,
    )
    action = "delete_dataset" if deleted else "restore_dataset"
    fingerprint = hashlib.sha256(
        f"{action}\0{dataset.id}\0{now.isoformat()}\0{reason}".encode("utf-8")
    ).hexdigest()
    batch = IngestionBatch(
        dataset_id=dataset.id,
        original_name=f"{action}: {dataset.name}"[:255],
        file_sha256=fingerprint,
        file_size=0,
        source="version_management",
        raw_snapshot_format="dataset_operation",
        status="success",
        created_at=now,
        completed_at=now,
    )
    db.add(batch)
    db.flush()
    db.add(
        IngestionRun(
            dataset_id=dataset.id,
            table_id=None,
            batch_id=batch.id,
            template_code="dataset",
            pipeline_signature="version_management",
            status="success",
            original_name=dataset.name,
            file_type="dataset",
            media_type="",
            source_object=dataset.name,
            source_context={
                "kind": "version_management",
                "action": action,
                "reason": reason,
            },
            fingerprint=fingerprint,
            dedupe_fingerprint="",
            version_number=0,
            dataset_version_number=dataset.current_version_number,
            is_current=True,
            activated_at=now,
            operation_type=action,
            change_reason=reason,
            started_at=now,
            finished_at=now,
            created_at=now,
        )
    )
    if deleted:
        publication = dataset.publication
        if publication is not None:
            publication.status = "stale"
            publication.last_error = "数据集已删除"
    write_audit_log(
        db,
        dataset_id=dataset.id,
        action=action,
        actor=actor,
        object_type="dataset",
        object_id=dataset.id,
        details={"reason": reason},
    )
    db.commit()
    return {
        "dataset_id": dataset.id,
        "lifecycle_status": dataset.lifecycle_status,
        "dataset_version_number": dataset.current_version_number,
        "created_at": now,
    }
