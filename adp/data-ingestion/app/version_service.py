# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from typing import Any

from sqlalchemy import and_, func, or_, select

from .config import MAX_DOCUMENT_TEXT_CHARS, TEXT_PREVIEW_MAX_CHARS
from .dataset_table_service import (
    stable_record_id_for_table,
    recalculate_dataset_record_count,
    table_schema_signature,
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
from .record_contract import (
    RecordValidationError,
    apply_table_contract,
    field_schema_diff,
    resolve_field_contract,
    validate_business_key_uniqueness,
    validate_table_record_payload,
)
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


_TABLE_SYSTEM_FIELDS = frozenset({"__sheet_name", "__sheet_index"})


def _is_table_system_field(key: str) -> bool:
    return key.startswith("__") or key in _TABLE_SYSTEM_FIELDS


def _summary_names(values: list[str], limit: int = 8) -> str:
    names = list(dict.fromkeys(item for item in values if item))
    if len(names) <= limit:
        return "、".join(names)
    return "、".join([*names[:limit], f"等 {len(names)} 项"])


def _auto_edit_reason(
    *,
    requested_reason: str,
    pipeline_code: str,
    outcomes: list[dict[str, Any]],
    changed_count: int,
    contract_changed: bool,
    previous_schema: list[dict[str, Any]],
    effective_schema: list[dict[str, Any]],
    field_mappings: dict[str, str],
) -> str:
    explicit = requested_reason.strip()
    if explicit:
        return explicit[:1000]
    if contract_changed:
        parts: list[str] = []
        if field_mappings:
            parts.append(
                "字段改名 "
                + _summary_names(
                    [
                        f"{old}→{new}"
                        for old, new in field_mappings.items()
                    ]
                )
            )
        diff = field_schema_diff(previous_schema, effective_schema)
        mapping_sources = set(field_mappings)
        mapping_targets = set(field_mappings.values())
        added = [
            name
            for name in diff.get("added", [])
            if name not in mapping_targets
        ]
        removed = [
            name
            for name in diff.get("removed", [])
            if name not in mapping_sources
        ]
        if added:
            parts.append("新增字段 " + _summary_names(added))
        if removed:
            parts.append("删除字段 " + _summary_names(removed))
        type_changes = [
            f"{item.get('name')}: {item.get('previous_type')}→{item.get('current_type')}"
            for item in diff.get("type_changed", [])
            if isinstance(item, dict) and item.get("name")
        ]
        if type_changes:
            parts.append("类型变化 " + _summary_names(type_changes))
        if not parts:
            parts.append("字段约束调整")
        reason = "人工调整字段契约：" + "；".join(parts)
        if changed_count:
            reason += f"；同步修改 {changed_count} 条记录"
        return reason[:1000]

    changed_fields: list[str] = []
    for outcome in outcomes:
        before = (outcome.get("before") or {}).get("payload") or {}
        after = (outcome.get("after") or {}).get("payload") or {}
        for key in set(before) | set(after):
            if _is_table_system_field(str(key)):
                continue
            if before.get(key) != after.get(key):
                changed_fields.append(str(key))
    count = max(changed_count, len(outcomes))
    if pipeline_code == "document_standard":
        base = "人工编辑文档内容"
    elif pipeline_code == "ocr_standard":
        base = "人工编辑 OCR 识别文字"
    else:
        base = "人工编辑"
    field_note = (
        f"，字段 {_summary_names(changed_fields)}"
        if changed_fields
        else ""
    )
    return f"{base}：修改 {count} 条记录{field_note}"[:1000]


def _auto_delete_reason(
    *,
    requested_reason: str,
    pipeline_code: str,
    count: int,
    permanent: bool,
) -> str:
    explicit = requested_reason.strip()
    if explicit:
        return explicit[:1000]
    action = "永久删除" if permanent else "人工删除"
    if pipeline_code == "document_standard":
        return f"{action}整篇文档：删除 {count} 条记录"[:1000]
    if pipeline_code == "ocr_standard":
        return f"{action}整份 OCR：删除 {count} 条记录"[:1000]
    return f"{action}数据：删除 {count} 条记录"[:1000]


def _auto_restore_reason(
    *,
    requested_reason: str,
    target_run: IngestionRun,
) -> str:
    explicit = requested_reason.strip()
    if explicit:
        return explicit[:1000]
    version = (
        f"v{target_run.version_number}"
        if int(target_run.version_number or 0) > 0
        else target_run.id[:8]
    )
    return f"恢复版本：恢复至 {version}"


def _table_pipeline_code(db, table: DatasetTable) -> str:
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


def _record_edit_mode(pipeline_code: str, target: dict[str, Any]) -> str:
    payload = target.get("payload") or {}
    data_type = str(target.get("data_type") or "").strip().lower()
    record_type = str(payload.get("record_type") or "").strip().lower()
    if (
        pipeline_code == "media_standard"
        or record_type == "media"
        or data_type in {"image", "video"}
    ):
        return "media"
    if (
        pipeline_code == "document_standard"
        or record_type == "document_chunk"
        or data_type == "document"
    ):
        return "document"
    if pipeline_code == "ocr_standard" or data_type == "ocr_page":
        return "ocr"
    return "table"


def _logical_document_group_key(
    mode: str,
    target: dict[str, Any],
) -> str:
    if mode not in {"document", "ocr"}:
        return ""
    payload = target.get("payload") or {}
    return str(
        payload.get("documentId")
        or payload.get("document_id")
        or ""
    ).strip()


def _validate_document_delete_groups(
    *,
    pipeline_code: str,
    current_records: list[dict[str, Any]],
    targets: list[dict[str, Any]],
    target_ids: set[str],
) -> None:
    groups: dict[tuple[str, str], set[str]] = {}
    for record in current_records:
        mode = _record_edit_mode(pipeline_code, record)
        document_id = _logical_document_group_key(mode, record)
        record_id = str(record.get("id") or "")
        if document_id and record_id:
            groups.setdefault((mode, document_id), set()).add(record_id)
    for target in targets:
        mode = _record_edit_mode(pipeline_code, target)
        document_id = _logical_document_group_key(mode, target)
        if not document_id:
            continue
        record_id = str(target.get("id") or "")
        group_ids = groups.get((mode, document_id), {record_id})
        if not record_id or (target_ids & group_ids) == group_ids:
            continue
        if mode == "ocr":
            raise ValueError(
                f"该 OCR 文档包含 {len(group_ids)} 个页面，"
                "不能只删除部分记录，请删除整份识别文档"
            )
        raise ValueError(
            f"该文档包含 {len(group_ids)} 个分块，"
            "不能只删除部分记录，请删除整篇文档"
        )


def _updated_record_payload(
    *,
    pipeline_code: str,
    target: dict[str, Any],
    patch: dict[str, Any],
    replace_payload: bool,
    replace_editable_payload: bool,
) -> dict[str, Any]:
    current = deepcopy(target.get("payload") or {})
    mode = _record_edit_mode(pipeline_code, target)
    if mode == "media":
        raise ValueError("图片和视频记录不支持直接修改内容，请使用替换文件")

    if mode in {"document", "ocr"}:
        allowed = (
            {"content", "recognized_text"}
            if mode == "document"
            else {"recognized_text", "text"}
        )
        forbidden = sorted(key for key in patch if key not in allowed)
        if forbidden:
            raise ValueError(
                "只能修改识别文字，不能修改系统生成字段："
                + "、".join(forbidden)
            )
        if not patch:
            return current
        if mode == "document":
            primary_key, alias_key = "content", "recognized_text"
        else:
            primary_key, alias_key = "recognized_text", "text"
        primary = patch[primary_key] if primary_key in patch else None
        alias = patch[alias_key] if alias_key in patch else None
        if primary is not None and alias is not None and primary != alias:
            raise ValueError("同一识别文字的多个字段值不一致")
        text_value = primary if primary is not None else alias
        if not isinstance(text_value, str):
            raise ValueError("识别文字必须是字符串")
        current[primary_key] = text_value
        current[alias_key] = text_value
        current["text_preview"] = text_value[:TEXT_PREVIEW_MAX_CHARS]
        current["text_length"] = len(text_value)
        current["text_truncated"] = len(text_value) > MAX_DOCUMENT_TEXT_CHARS
        return current

    forbidden = sorted(key for key in patch if _is_table_system_field(key))
    if forbidden:
        raise ValueError(
            "不能修改表结构等系统生成字段：" + "、".join(forbidden)
        )
    if replace_payload or replace_editable_payload:
        preserved = {
            key: value
            for key, value in current.items()
            if _is_table_system_field(key)
        }
        return {**preserved, **deepcopy(patch)}
    return {**current, **deepcopy(patch)}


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
    effective_reason = _auto_restore_reason(
        requested_reason=reason,
        target_run=target_run,
    )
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
        change_reason=effective_reason,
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
            "reason": effective_reason,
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
            "reason": effective_reason,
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
    replace_editable_payload: bool = False,
    action: str = "edit",
    field_schema: list[dict[str, Any]] | None = None,
    field_mappings: dict[str, str] | None = None,
) -> dict[str, Any]:
    if not confirm:
        raise ValueError("修改数据需要明确确认")
    if not updates:
        raise ValueError("没有需要修改的记录")
    locked = _lock_version_table(
        db,
        table,
        expected_current_run_id=expected_current_run_id,
    )
    current_records = current_table_records(db, locked)
    original_by_id = {
        str(item.get("id") or ""): deepcopy(item)
        for item in current_records
        if str(item.get("id") or "")
    }
    pipeline_code = _table_pipeline_code(db, locked)
    updates_by_record_id: dict[str, dict[str, Any]] = {}
    for update in updates:
        record_id = str(update.get("record_id") or "").strip()
        stable_record_id = str(update.get("stable_record_id") or "").strip()
        identifier = record_id or stable_record_id
        target = _find_current_record(locked, current_records, identifier)
        if target is None:
            raise RecordValidationError(
                {
                    "field": "record_id",
                    "value": identifier,
                    "expected_type": "record_id",
                    "message": f"记录不存在或不属于当前表：{identifier or '<empty>'}",
                    "code": "record_not_found",
                }
            )
        actual_record_id = str(target.get("id") or "")
        actual_stable_id = str(
            target.get("stable_record_id")
            or stable_record_id_for_table(
                dataset_id=locked.dataset_id,
                table=locked,
                fingerprint=str(target.get("fingerprint") or ""),
                record_key=str(target.get("record_key") or ""),
            )
        )
        identity_errors: list[dict[str, Any]] = []
        if record_id and record_id != actual_record_id:
            identity_errors.append(
                {
                    "field": "record_id",
                    "value": record_id,
                    "expected_type": "server_record_id",
                    "message": "record_id 是只读系统字段，不能篡改",
                    "code": "system_field_readonly",
                }
            )
        if stable_record_id and stable_record_id != actual_stable_id:
            identity_errors.append(
                {
                    "field": "stable_record_id",
                    "value": stable_record_id,
                    "expected_type": "server_stable_record_id",
                    "message": "stable_record_id 是只读系统字段，不能篡改",
                    "code": "system_field_readonly",
                }
            )
        if not record_id and not stable_record_id:
            identity_errors.append(
                {
                    "field": "record_id",
                    "value": "",
                    "expected_type": "record_id",
                    "message": "必须提供服务端记录 ID",
                    "code": "record_id_required",
                }
            )
        if (
            update.get("asset_path") is not None
            and str(update.get("asset_path") or "")
            != str(target.get("asset_path") or "")
        ):
            identity_errors.append(
                {
                    "field": "asset_path",
                    "value": update.get("asset_path"),
                    "expected_type": "server_asset_path",
                    "message": "文件路径等系统字段不可修改",
                    "code": "system_field_readonly",
                }
            )
        if identity_errors:
            raise RecordValidationError(identity_errors)
        if actual_record_id in updates_by_record_id:
            raise RecordValidationError(
                {
                    "field": "record_id",
                    "value": actual_record_id,
                    "expected_type": "unique_update",
                    "message": f"同一条记录被重复提交：{actual_record_id}",
                    "code": "record_update_duplicate",
                }
            )
        updates_by_record_id[actual_record_id] = update

    previous_schema = list(locked.field_schema or [])
    effective_schema, contract_changed, primary_keys, contract_mappings = (
        resolve_field_contract(
            current_schema=previous_schema,
            requested_schema=field_schema,
            field_mappings=field_mappings,
            current_primary_keys=list(locked.upsert_keys or []),
        )
    )
    if contract_changed:
        working_records = apply_table_contract(
            current_records,
            previous_schema=list(locked.field_schema or []),
            schema=effective_schema,
            field_mappings=contract_mappings,
            contract_changed=True,
        )
    else:
        working_records = [deepcopy(item) for item in current_records]
    working_by_id = {
        str(item.get("id") or ""): item
        for item in working_records
        if str(item.get("id") or "")
    }

    for record_id, update in updates_by_record_id.items():
        target = working_by_id.get(record_id)
        if target is None:
            raise RecordValidationError(
                {
                    "field": "record_id",
                    "value": record_id,
                    "expected_type": "record_id",
                    "message": f"记录不存在或不属于当前表：{record_id}",
                    "code": "record_not_found",
                }
            )
        patch = update.get("payload") or update.get("patch") or {}
        if not isinstance(patch, dict):
            raise ValueError("记录修改内容必须是 JSON 对象")
        after_payload = _updated_record_payload(
            pipeline_code=pipeline_code,
            target=target,
            patch=patch,
            replace_payload=bool(
                update.get("replace_payload", replace_payload)
            ),
            replace_editable_payload=bool(
                update.get(
                    "replace_editable_payload",
                    replace_editable_payload,
                )
            ),
        )
        if _record_edit_mode(pipeline_code, target) == "table":
            validated_payload = validate_table_record_payload(
                after_payload,
                effective_schema,
            )
            if not (
                replace_payload
                or replace_editable_payload
                or bool(
                    update.get("replace_payload", replace_payload)
                )
                or bool(
                    update.get(
                        "replace_editable_payload",
                        replace_editable_payload,
                    )
                )
                or contract_changed
            ):
                preserved = deepcopy(validated_payload)
                prior_payload = target.get("payload") or {}
                for key, value in prior_payload.items():
                    if key not in patch:
                        preserved[key] = value
                after_payload = preserved
            else:
                after_payload = validated_payload
        target["payload"] = after_payload

    outcomes: list[dict[str, Any]] = []
    changed_record_ids: set[str] = set()
    for item in working_records:
        record_id = str(item.get("id") or "")
        before = original_by_id.get(record_id, {})
        payload = item.get("payload") if isinstance(item.get("payload"), dict) else {}
        data_type = str(item.get("data_type") or before.get("data_type") or "row")
        before_payload = before.get("payload") if isinstance(before.get("payload"), dict) else {}
        payload_changed = payload != before_payload
        fingerprint = (
            _manual_payload_fingerprint(data_type, payload)
            if payload_changed
            else str(before.get("fingerprint") or "")
            or _manual_payload_fingerprint(data_type, payload)
        )
        mode = _record_edit_mode(pipeline_code, item)
        if mode == "table" and primary_keys:
            next_business_key = business_record_key(primary_keys, payload)
            if not next_business_key:
                raise RecordValidationError(
                    {
                        "field": primary_keys[0],
                        "value": None,
                        "expected_type": "primary_key",
                        "message": "修改后的业务主键为空：" + ", ".join(primary_keys),
                        "code": "primary_key_empty",
                    }
                )
            previous_business_key = business_record_key(
                primary_keys,
                before_payload,
            )
            record_key = (
                next_business_key
                if next_business_key != previous_business_key
                else str(
                    item.get("record_key")
                    or before.get("record_key")
                    or before.get("fingerprint")
                    or fingerprint
                )
            )
        else:
            record_key = str(item.get("record_key") or before.get("record_key") or fingerprint)
        item.update(
            {
                "fingerprint": fingerprint,
                "record_key": record_key,
                "payload": payload,
                "data_type": data_type,
            }
        )
        if payload_changed:
            changed_record_ids.add(record_id)
            outcomes.append(
                {
                    "change_type": "modified",
                    "before": deepcopy(before),
                    "after": deepcopy(item),
                }
            )

    if changed_record_ids:
        for record_id in changed_record_ids:
            item = working_by_id[record_id]
            data_type = str(item.get("data_type") or "row")
            fingerprint = str(item.get("fingerprint") or "")
            payload = item.get("payload") or {}
            collision = next(
                (
                    other
                    for other in working_records
                    if str(other.get("id") or "") != record_id
                    and (
                        str(other.get("fingerprint") or "") == fingerprint
                        or (
                            str(other.get("data_type") or "row") == data_type
                            and (other.get("payload") or {}) == payload
                        )
                    )
                ),
                None,
            )
            if collision is not None:
                raise RecordValidationError(
                    {
                        "field": "payload",
                        "value": payload,
                        "expected_type": "unique_record",
                        "message": "修改后的内容与当前表中其他记录重复",
                        "code": "record_duplicate",
                    }
                )
    if _record_edit_mode(pipeline_code, {"payload": {}, "data_type": "row"}) == "table":
        validate_business_key_uniqueness(
            working_records,
            primary_keys,
            business_key=business_record_key,
        )

    if contract_changed:
        locked.field_schema = effective_schema
        metadata = dict(locked.source_metadata or {})
        locked.schema_signature = table_schema_signature(
            effective_schema,
            table_type=str(locked.table_type or "tabular"),
            media_kind=str(metadata.get("media_kind") or ""),
        )
        locked.upsert_keys = list(primary_keys)
        _mark_manual_override(locked)

    if not changed_record_ids and not contract_changed:
        return {
            "no_change": True,
            "message": "修改内容与当前版本一致，未生成新版本",
            "current_version_number": locked.current_version_number,
            "current_run_id": locked.current_run_id,
        }
    effective_reason = _auto_edit_reason(
        requested_reason=reason,
        pipeline_code=pipeline_code,
        outcomes=outcomes,
        changed_count=len(changed_record_ids),
        contract_changed=contract_changed,
        previous_schema=previous_schema,
        effective_schema=effective_schema,
        field_mappings=contract_mappings,
    )
    batch, run = _create_manual_version_run(
        db,
        table=locked,
        action=action,
        reason=effective_reason,
        actor=actor,
    )
    _finish_manual_version_run(
        db,
        table=locked,
        batch=batch,
        run=run,
        records=working_records,
        outcomes=outcomes,
        action=action,
        reason=effective_reason,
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
        "updated_count": len(changed_record_ids),
        "contract_changed": contract_changed,
        "field_schema": list(locked.field_schema or []),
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
    pipeline_code = _table_pipeline_code(db, locked)
    _validate_document_delete_groups(
        pipeline_code=pipeline_code,
        current_records=current_records,
        targets=targets,
        target_ids=target_ids,
    )
    effective_reason = _auto_delete_reason(
        requested_reason=reason,
        pipeline_code=pipeline_code,
        count=len(targets),
        permanent=permanent,
    )
    _mark_manual_override(locked)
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
        reason=effective_reason,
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
        reason=effective_reason,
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
