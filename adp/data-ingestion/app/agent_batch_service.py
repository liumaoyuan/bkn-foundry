from __future__ import annotations

from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import threading
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.orm import Session, selectinload

from .config import AGENT_BATCH_CONCURRENCY, APP_ENV
from .data_source_service import public_source_config
from .dataset_naming import (
    dataset_storage_values,
    data_type_for_group,
    data_type_group_for_dataset,
    data_type_group_for_file,
    normalize_dataset_name,
)
from .dataset_service import (
    create_dataset_record,
    prepare_excel_sheet_runs,
    resolve_dataset_reference,
)
from .dataset_table_service import (
    match_or_create_dataset_table,
    preview_dataset_table_match,
    tables_for_dataset,
)
from .file_inspector import inspect_file, inspect_file_path
from .structured_ingestion import structured_format
from .structured_profile_service import (
    profile_snapshot_payload,
    resolve_structured_profile,
)
from .ingestion_service import (
    content_fingerprint,
    create_ingestion_run,
    find_duplicate_ingestion_run,
    ingestion_dedupe_fingerprint,
)
from .database import load_pipeline_template
from .models import (
    AgentBatchGroup,
    AgentBatchItem,
    AgentBatchPlan,
    AgentBatchRun,
    AgentMessage,
    AgentSession,
    BulkBatch,
    BulkBatchItem,
    DataSource,
    Dataset,
    DatasetTable,
    IngestionBatch,
    IngestionRun,
    new_id,
    utc_now,
)
from .pipeline import run_pipeline
from .publication_context import PublicationContext
from .query_safety import ordered_models
from .record_storage import lock_dataset_for_write


EXPECTED_PIPELINE = {
    "tabular_group": "tabular_standard",
    "document_group": "document_standard",
    "media_group": "media_standard",
}
DATASET_ACTIONS = {
    "use_existing",
    "create_dataset",
    "derive_excel_sheet_datasets",
    "skip",
}

ACTIVE_ITEM_STATUSES = {"queued", "running"}


def _iso(value) -> str | None:
    return value.isoformat() if value else None


def _attachment_catalog(
    db: Session,
    *,
    session: AgentSession,
    attachment_ids: list[str] | None = None,
) -> dict[str, dict[str, Any]]:
    requested = set(attachment_ids or [])
    result: dict[str, dict[str, Any]] = {}
    messages = ordered_models(
        db,
        select(AgentMessage).where(AgentMessage.session_id == session.id),
        model=AgentMessage,
        order_by=(AgentMessage.created_at.asc(),),
    )
    for message in messages:
        for attachment in message.attachments or []:
            attachment_id = str(attachment.get("id") or "")
            if not attachment_id:
                continue
            if requested and attachment_id not in requested:
                continue
            result[attachment_id] = dict(attachment)
    return result


def _normalize_dataset_create_spec(
    data_type_group: str,
    value: dict[str, Any] | None,
) -> dict[str, Any]:
    spec = dict(value or {})
    requested_type = str(spec.get("data_type") or "").strip().lower()
    requested_type = requested_type or data_type_for_group(data_type_group)
    requested_group = data_type_group_for_dataset(requested_type)
    ocr_dataset = requested_type == "ocr" and data_type_group in {
        "document_group",
        "media_group",
    }
    if requested_group not in {"mixed_group", data_type_group} and not ocr_dataset:
        raise ValueError(
            f"{data_type_group} 不能创建类型为 {requested_type} 的数据集"
        )
    spec["allow_mixed_data_types"] = (
        requested_type == "mixed"
        and bool(spec.get("allow_mixed_data_types", True))
    )
    if requested_type == "mixed" and not spec["allow_mixed_data_types"]:
        raise ValueError("当前数据集不允许混合数据类型")
    spec["data_type"] = requested_type
    spec["storage_mode"] = "dedicated"
    if not isinstance(spec.get("upsert_keys"), list):
        spec["upsert_keys"] = []
    name = str(spec.get("name") or "").strip()
    if name:
        storage = dataset_storage_values(name)
        spec.setdefault(
            "planned_physical_table",
            storage["physical_table"],
        )
        spec.setdefault("planned_target_table", storage["target_table"])
    return spec


def _dataset_confirmation(dataset: Dataset) -> dict[str, Any]:
    metadata = dict(dataset.source_metadata or {})
    return {
        "name": dataset.name,
        "data_type": dataset.data_type,
        "storage_mode": dataset.storage_mode or "dedicated",
        "allow_mixed_data_types": bool(
            metadata.get(
                "allow_mixed_data_types",
                dataset.data_type == "mixed",
            )
        ),
        "physical_table": dataset.physical_table,
        "target_table": dataset.target_table,
    }


def _dataset_accepts_group(
    *,
    data_type_group: str,
    data_type: str,
    allow_mixed_data_types: bool,
) -> bool:
    if data_type == "ocr":
        return data_type_group in {"document_group", "media_group"}
    dataset_group = data_type_group_for_dataset(data_type)
    if dataset_group in {"mixed_group", data_type_group}:
        return (
            dataset_group == "mixed_group"
            and allow_mixed_data_types
        ) or dataset_group == data_type_group
    return False


def _validate_mixed_target_group(
    db: Session,
    *,
    target: dict[str, Any],
    data_type_group: str,
    previous_group: str,
) -> None:
    if not previous_group or previous_group == data_type_group:
        return
    dataset_id = str(target.get("target_dataset_id") or "")
    spec = dict(target.get("dataset_create_spec") or {})
    dataset = db.get(Dataset, dataset_id) if dataset_id else None
    if dataset is not None:
        confirmation = _dataset_confirmation(dataset)
    else:
        data_type = str(
            spec.get("data_type")
            or data_type_for_group(data_type_group)
        )
        allow_mixed = bool(spec.get("allow_mixed_data_types", True))
        confirmation = {
            "data_type": data_type,
            "allow_mixed_data_types": allow_mixed,
            "name": str(spec.get("name") or ""),
        }
    if not _dataset_accepts_group(
        data_type_group=data_type_group,
        data_type=str(confirmation["data_type"]),
        allow_mixed_data_types=bool(
            confirmation["allow_mixed_data_types"]
        ),
    ):
        raise ValueError(
            f"{previous_group} 与 {data_type_group} 指向同一数据集"
            f"{confirmation['name']}，但该数据集的数据类型为 "
            f"{confirmation['data_type']}，且未允许混合数据类型"
        )


def inspect_attachments(
    db: Session,
    *,
    session: AgentSession,
    attachment_ids: list[str],
) -> dict[str, Any]:
    catalog = _attachment_catalog(
        db,
        session=session,
        attachment_ids=attachment_ids,
    )
    missing = [item for item in attachment_ids if item not in catalog]
    if missing:
        raise ValueError("附件不存在或不属于当前会话：" + "、".join(missing))
    items: list[dict[str, Any]] = []
    warnings: list[str] = []
    seen_fingerprints: Counter[str] = Counter()
    for attachment_id in attachment_ids:
        attachment = catalog[attachment_id]
        path = Path(str(attachment.get("file_path") or "")).expanduser()
        if not path.is_file():
            warnings.append(f"{attachment.get('filename') or attachment_id} 已不在安全存储目录")
            continue
        content = path.read_bytes()
        try:
            inspection = inspect_file(
                str(attachment.get("filename") or path.name),
                content,
            )
        except Exception as error:
            warnings.append(
                f"{path.name} 预览失败：{type(error).__name__}: {error}"
            )
            continue
        fingerprint = content_fingerprint(content)
        seen_fingerprints[fingerprint] += 1
        duplicate = bool(
            db.scalar(
                select(IngestionRun.id)
                .where(IngestionRun.fingerprint == fingerprint)
                .limit(1)
            )
        )
        if seen_fingerprints[fingerprint] > 1:
            duplicate = True
            warnings.append(f"{path.name} 与批次内其他文件内容相同")
        file_type = str(inspection.get("file_type") or "unknown")
        group = data_type_group_for_file(file_type)
        if group == "unknown":
            warnings.append(f"{path.name} 是未知类型，不会进入执行计划")
        items.append(
            {
                "attachment_id": attachment_id,
                "filename": path.name,
                "file_type": file_type,
                "media_type": inspection.get("media_type") or "",
                "size": len(content),
                "recommended_pipeline": inspection.get("recommended_pipeline") or "",
                "data_type_group": group,
                "fingerprint": fingerprint,
                "duplicate": duplicate,
                "preview": {
                    "type": inspection.get("preview_type") or "",
                    "columns": inspection.get("columns") or [],
                    "rows": inspection.get("rows") or [],
                    "metadata": inspection.get("metadata") or {},
                    "sheets": [
                        {
                            "name": sheet.get("name"),
                            "index": sheet.get("index"),
                            "state": sheet.get("state"),
                            "metadata": sheet.get("metadata") or {},
                            "warnings": sheet.get("warnings") or [],
                        }
                        for sheet in inspection.get("sheets") or []
                        if isinstance(sheet, dict)
                    ],
                },
                "warnings": list(inspection.get("warnings") or []),
                "status": "ready",
            }
        )
    return {
        "items": items,
        "missing_attachment_ids": missing,
        "warnings": list(dict.fromkeys(warnings)),
    }


def _visible_sheet_names(inspection: dict[str, Any]) -> list[str]:
    return [
        str(sheet.get("name") or "")
        for sheet in inspection.get("sheets") or []
        if (
            isinstance(sheet, dict)
            and str(sheet.get("name") or "").strip()
            and str(sheet.get("state") or "visible") == "visible"
        )
    ]


def _resolve_target(
    db: Session,
    *,
    data_type_group: str,
    dataset_ref: str,
    target_dataset_id: str,
    target_dataset_name: str,
    target_table_id: str = "",
    dataset_action: str,
    dataset_create_spec: dict[str, Any] | None,
) -> dict[str, Any]:
    if dataset_action not in DATASET_ACTIONS:
        raise ValueError(f"不支持的数据集动作：{dataset_action}")
    if dataset_action == "skip":
        return {
            "target_dataset_id": target_dataset_id,
            "target_dataset_name": target_dataset_name,
            "target_table_id": target_table_id,
            "target_table_name": "",
            "dataset_action": "skip",
            "dataset_create_spec": {},
            "target_source": "skipped",
        }
    reference = dataset_ref.strip() or target_dataset_id.strip()
    if reference:
        resolved = resolve_dataset_reference(
            db,
            reference,
            targetable_only=True,
        )
        if resolved["status"] == "resolved":
            dataset = resolved["dataset"]
            resolved_table_id = ""
            resolved_table_name = ""
            if target_table_id:
                table = next(
                    (
                        item
                        for item in tables_for_dataset(
                            db,
                            dataset.id,
                            create_default=False,
                        )
                        if item.id == target_table_id
                    ),
                    None,
                )
                if table is None:
                    raise ValueError("目标表不存在或不属于目标数据集")
                resolved_table_id = table.id
                resolved_table_name = table.display_name
            return {
                "target_dataset_id": dataset.id,
                "target_dataset_name": dataset.name,
                "target_table_id": resolved_table_id,
                "target_table_name": resolved_table_name,
                "dataset_action": (
                    "derive_excel_sheet_datasets"
                    if dataset_action == "derive_excel_sheet_datasets"
                    else "use_existing"
                ),
                "dataset_create_spec": _dataset_confirmation(dataset),
                "target_source": "existing",
            }
        if resolved["status"] == "invalid":
            raise ValueError(
                str(
                    resolved.get("reason")
                    or "该 Excel Sheet 子数据集不能作为入库目标"
                )
            )
        if resolved["status"] == "ambiguous":
            names = "、".join(item.name for item in resolved["candidates"])
            raise ValueError(f"数据集名称匹配到多个候选，请明确选择：{names}")
        if dataset_action != "create_dataset" and dataset_action != "derive_excel_sheet_datasets":
            create_name = target_dataset_name.strip() or dataset_ref.strip()
            spec = _normalize_dataset_create_spec(
                data_type_group,
                dataset_create_spec,
            )
            if not str(spec.get("name") or "").strip():
                spec["name"] = create_name
            if not spec["name"]:
                raise ValueError("目标数据集不存在，且未提供创建建议名称")
            spec = _normalize_dataset_create_spec(
                data_type_group,
                spec,
            )
            return {
                "target_dataset_id": "",
                "target_dataset_name": str(spec["name"]),
                "target_table_id": "",
                "target_table_name": "",
                "dataset_action": "create_dataset",
                "dataset_create_spec": spec,
                "target_source": "create",
            }
    spec = _normalize_dataset_create_spec(
        data_type_group,
        dataset_create_spec,
    )
    if dataset_action in {"create_dataset", "derive_excel_sheet_datasets"}:
        if not str(spec.get("name") or "").strip():
            spec["name"] = target_dataset_name.strip() or reference
        if not spec["name"]:
            raise ValueError("新建数据集必须明确提供名称")
        spec = _normalize_dataset_create_spec(
            data_type_group,
            spec,
        )
        return {
            "target_dataset_id": "",
            "target_dataset_name": str(spec["name"]),
            "target_table_id": "",
            "target_table_name": "",
            "dataset_action": dataset_action,
            "dataset_create_spec": spec,
            "target_source": "create",
        }
    raise ValueError("每个数据类型分组都必须由用户明确指定目标数据集")


def _dataset_type_warning(
    db: Session,
    *,
    data_type_group: str,
    target_dataset_id: str,
) -> str:
    if not target_dataset_id:
        return ""
    dataset = db.get(Dataset, target_dataset_id)
    if dataset is None:
        return ""
    if dataset.data_type == "ocr" and data_type_group in {
        "document_group",
        "media_group",
    }:
        return ""
    dataset_group = data_type_group_for_dataset(dataset.data_type)
    if dataset_group in {"mixed_group", data_type_group}:
        return ""
    labels = {
        "tabular_group": "表格",
        "document_group": "文档",
        "media_group": "媒体",
        "mixed_group": "混合",
    }
    return (
        f"{data_type_group} 的目标数据集“{dataset.name}”"
        f"实际类型为{labels.get(dataset_group, dataset.data_type)}，"
        f"与{labels.get(data_type_group, data_type_group)}文件可能不兼容，"
        "请确认目标数据集。"
    )


def create_batch_plan(
    db: Session,
    *,
    session: AgentSession,
    space_id: str,
    payload: Any,
) -> AgentBatchPlan:
    if payload.data_space_id and payload.data_space_id != space_id:
        raise ValueError("批次计划的数据空间与当前会话不一致")
    attachment_ids = list(dict.fromkeys(payload.attachment_ids))
    catalog = _attachment_catalog(
        db,
        session=session,
        attachment_ids=attachment_ids,
    )
    missing = [item for item in attachment_ids if item not in catalog]
    if missing:
        raise ValueError("附件不存在或不属于当前会话：" + "、".join(missing))
    planned_ids: list[str] = []
    for group in payload.groups:
        planned_ids.extend(group.attachment_ids)
    planned_set = set(planned_ids)
    if len(planned_ids) != len(planned_set):
        raise ValueError("同一附件不能被放入多个批次分组")
    unplanned = [item for item in attachment_ids if item not in planned_set]
    unknown = [item for item in planned_set if item not in attachment_ids]
    if unplanned:
        raise ValueError("以下附件尚未指定数据类型分组：" + "、".join(unplanned))
    if unknown:
        raise ValueError("批次分组引用了未提交的附件：" + "、".join(unknown))

    warnings: list[str] = []
    seen_fingerprints: Counter[str] = Counter()
    group_payloads: list[dict[str, Any]] = []
    target_groups: dict[str, str] = {}
    inspections_by_id: dict[str, dict[str, Any]] = {}
    for group in payload.groups:
        if group.data_type_group not in EXPECTED_PIPELINE:
            raise ValueError(f"不支持的数据类型分组：{group.data_type_group}")
        if not group.attachment_ids:
            continue
        requested_template = group.template_code.strip()
        structured_group = any(
            structured_format(str(catalog[attachment_id].get("filename") or ""))
            for attachment_id in group.attachment_ids
        )
        structured_snapshot: dict[str, Any] = {}
        effective_structured_profile: dict[str, Any] | None = None
        if (
            structured_group
            or group.structured_profile_id
            or group.structured_profile
            or requested_template == "structured_standard"
        ):
            (
                resolved_profile_id,
                resolved_profile_version,
                checksum,
                profile_spec,
            ) = resolve_structured_profile(
                db,
                profile_id=group.structured_profile_id,
                version=group.structured_profile_version,
                inline_profile=group.structured_profile,
            )
            effective_structured_profile = profile_spec.to_dict()
            structured_snapshot = profile_snapshot_payload(
                profile_id=resolved_profile_id,
                profile_version=resolved_profile_version,
                checksum=checksum,
                spec=profile_spec,
            )
        file_types: list[str] = []
        sheet_names_by_id: dict[str, list[str]] = {}
        for attachment_id in group.attachment_ids:
            attachment = catalog[attachment_id]
            path = Path(str(attachment.get("file_path") or ""))
            if not path.is_file():
                raise ValueError(f"附件文件已缺失：{attachment.get('filename') or attachment_id}")
            try:
                content = path.read_bytes()
                inspection = inspect_file(
                    path.name,
                    content,
                    structured_profile=effective_structured_profile,
                )
            except Exception as error:
                raise ValueError(
                    f"{path.name} 预览失败：{type(error).__name__}: {error}"
                ) from error
            actual_group = data_type_group_for_file(inspection["file_type"])
            if actual_group != group.data_type_group:
                raise ValueError(
                    f"{path.name} 的类型 {inspection['file_type']} 不属于 "
                    f"{group.data_type_group}"
                )
            file_types.append(str(inspection["file_type"]))
            inspections_by_id[attachment_id] = {
                **inspection,
                "_filename": path.name,
            }
            fingerprint = content_fingerprint(content)
            if fingerprint:
                seen_fingerprints[fingerprint] += 1
                if seen_fingerprints[fingerprint] > 1:
                    warnings.append(f"{path.name} 与批次内其他文件内容相同")
                elif db.scalar(
                    select(IngestionRun.id)
                    .where(IngestionRun.fingerprint == fingerprint)
                    .limit(1)
                ):
                    warnings.append(f"{path.name} 已存在相同指纹的历史入库任务")
            sheet_names_by_id[attachment_id] = _visible_sheet_names(inspection)
        resolved_template = requested_template
        if not resolved_template or resolved_template == "auto":
            if (
                group.data_type_group == "tabular_group"
                and "structured" in file_types
            ):
                if any(item in {"csv", "excel"} for item in file_types):
                    raise ValueError(
                        "同一分组不能同时包含 CSV/Excel 与结构化文件，"
                        "请分别使用 tabular_standard 和 structured_standard 分组"
                    )
                resolved_template = "structured_standard"
            else:
                resolved_template = EXPECTED_PIPELINE[group.data_type_group]
        if resolved_template != EXPECTED_PIPELINE[group.data_type_group]:
            warnings.append(
                f"{group.data_type_group} 使用了非默认管线 {resolved_template}，"
                "请确认文件类型兼容。"
            )
        if structured_group and structured_snapshot:
            first_inspection = inspections_by_id.get(
                group.attachment_ids[0],
                {},
            )
            first_metadata = (
                first_inspection.get("metadata")
                if isinstance(first_inspection.get("metadata"), dict)
                else {}
            )
            structured_snapshot["schema_snapshot"] = {
                "field_schema": list(
                    first_metadata.get("field_schema") or []
                ),
                "schema_version": str(
                    first_metadata.get("schema_version") or ""
                ),
                "source": "full_scan",
            }
        if resolved_template != EXPECTED_PIPELINE[group.data_type_group]:
            template = load_pipeline_template(
                resolved_template,
                enabled_only=True,
            )
            incompatible = [
                item
                for item in file_types
                if item not in set(template.supported_types)
            ] if template else file_types
            if template is None or incompatible:
                raise ValueError(
                    f"管线 {resolved_template} 不存在或与文件类型不兼容"
                )
        target = _resolve_target(
            db,
            data_type_group=group.data_type_group,
            dataset_ref=group.dataset_ref,
            target_dataset_id=group.target_dataset_id,
            target_dataset_name=group.target_dataset_name,
            target_table_id=group.target_table_id,
            dataset_action=group.dataset_action,
            dataset_create_spec=group.dataset_create_spec,
        )
        compatibility_warning = _dataset_type_warning(
            db,
            data_type_group=group.data_type_group,
            target_dataset_id=target["target_dataset_id"],
        )
        if compatibility_warning:
            warnings.append(compatibility_warning)
        target_dataset = (
            db.get(Dataset, target["target_dataset_id"])
            if target["target_dataset_id"]
            else None
        )
        table_intents_by_id: dict[str, dict[str, Any]] = {}
        for attachment_id in group.attachment_ids:
            inspection = inspections_by_id.get(attachment_id, {})
            filename = str(inspection.get("_filename") or "")
            if target_dataset is None:
                intent = {
                    "table_id": "",
                    "display_name": "",
                    "table_action": "create",
                    "reason": "数据集创建后按字段结构自动新建表",
                }
            else:
                intent = preview_dataset_table_match(
                    db,
                    dataset=target_dataset,
                    inspection=inspection,
                    filename=filename,
                    template_code=resolved_template,
                    source_object=filename,
                    source_kind_override="file",
                    explicit_table_id=(
                        target.get("target_table_id") or None
                    ),
                )
            table_intents_by_id[attachment_id] = intent
        reused_ids = {
            str(intent.get("table_id") or "")
            for intent in table_intents_by_id.values()
            if intent.get("table_id")
        }
        group_table_id = str(target.get("target_table_id") or "")
        group_table_name = str(target.get("target_table_name") or "")
        if (
            not group_table_id
            and table_intents_by_id
            and len(reused_ids) == 1
            and all(
                intent.get("table_id")
                for intent in table_intents_by_id.values()
            )
        ):
            group_table_id = next(iter(reused_ids))
            group_table_name = str(
                next(iter(table_intents_by_id.values())).get(
                    "display_name"
                )
                or ""
            )
        if target["dataset_action"] != "skip":
            target_key = (
                target["target_dataset_id"]
                or "create:"
                + normalize_dataset_name(
                    str(target["dataset_create_spec"].get("name") or "")
                )
            )
            previous_group = target_groups.get(target_key)
            if previous_group and previous_group != group.data_type_group:
                _validate_mixed_target_group(
                    db,
                    target=target,
                    data_type_group=group.data_type_group,
                    previous_group=previous_group,
                )
                warnings.append(
                    f"{previous_group} 与 {group.data_type_group} 指向同一数据集，"
                    "该数据集已允许混合数据类型，请确认是否符合预期。"
                )
            target_groups[target_key] = group.data_type_group
        group_payloads.append(
            {
                "data_type_group": group.data_type_group,
                "file_types": list(dict.fromkeys(file_types)),
                "attachment_ids": list(dict.fromkeys(group.attachment_ids)),
                "template_code": resolved_template,
                "structured_profile": structured_snapshot,
                "sheet_names_by_id": sheet_names_by_id,
                **target,
                "table_intents_by_id": table_intents_by_id,
                "target_table_id": group_table_id,
                "target_table_name": group_table_name,
            }
        )

    plan = AgentBatchPlan(
        id=new_id(),
        session_id=session.id,
        data_space_id=space_id,
        status="draft",
        created_by=session.owner_id,
        warnings=list(dict.fromkeys(warnings)),
    )
    db.add(plan)
    db.flush()
    for group_payload in group_payloads:
        group = AgentBatchGroup(
            id=new_id(),
            plan_id=plan.id,
            data_type_group=group_payload["data_type_group"],
            file_types=group_payload["file_types"],
            attachment_ids=group_payload["attachment_ids"],
            template_code=group_payload["template_code"],
            target_dataset_id=group_payload["target_dataset_id"] or None,
            target_dataset_name=group_payload["target_dataset_name"],
            target_table_id=group_payload["target_table_id"] or None,
            target_table_name=group_payload["target_table_name"],
            table_intent={
                "items": group_payload["table_intents_by_id"],
                **(
                    {
                        "structured_profile": group_payload[
                            "structured_profile"
                        ]
                    }
                    if group_payload.get("structured_profile")
                    else {}
                ),
            },
            dataset_action=group_payload["dataset_action"],
            dataset_create_spec=group_payload["dataset_create_spec"],
            status="pending",
        )
        db.add(group)
        db.flush()
        for attachment_id in group_payload["attachment_ids"]:
            attachment = catalog[attachment_id]
            plan_item = AgentBatchItem(
                id=new_id(),
                plan_id=plan.id,
                group_id=group.id,
                attachment_id=attachment_id,
                file_path=str(attachment.get("file_path") or ""),
                filename=str(attachment.get("filename") or ""),
                file_type=str(attachment.get("file_type") or "unknown"),
                template_code=group.template_code,
                target_dataset_id=group.target_dataset_id,
                target_dataset_name=group.target_dataset_name,
                target_table_id=(
                    group_payload["table_intents_by_id"]
                    .get(attachment_id, {})
                    .get("table_id")
                    or group.target_table_id
                ),
                target_table_name=(
                    group_payload["table_intents_by_id"]
                    .get(attachment_id, {})
                    .get("display_name")
                    or group.target_table_name
                ),
                table_intent={
                    **group_payload["table_intents_by_id"].get(
                        attachment_id,
                        {},
                    ),
                    **(
                        {
                            "structured_profile": group_payload[
                                "structured_profile"
                            ]
                        }
                        if group_payload.get("structured_profile")
                        else {}
                    ),
                },
                target_source=group_payload["target_source"],
                dataset_action=group.dataset_action,
                dataset_create_spec=group.dataset_create_spec,
                sheet_names=group_payload["sheet_names_by_id"].get(
                    attachment_id,
                    [],
                ),
                status=(
                    "skipped"
                    if group.dataset_action == "skip"
                    else "queued"
                ),
            )
            db.add(plan_item)
            plan.items.append(plan_item)
            group.items.append(plan_item)
    from .bulk_batch_service import (
        append_bulk_items,
        create_bulk_batch,
        refresh_batch_state,
    )

    bulk_batch = db.scalar(
        select(BulkBatch)
        .where(
            BulkBatch.space_id == space_id,
            BulkBatch.batch_type == "agent_file_ingestion",
            BulkBatch.source_type == "agent_session",
            BulkBatch.source_id == session.id,
            BulkBatch.status.in_(
                ("queued", "running", "waiting_capacity", "waiting_approval", "paused")
            ),
        )
        .order_by(BulkBatch.created_at.desc())
        .limit(1)
    )
    if bulk_batch is None:
        bulk_batch = create_bulk_batch(
            db,
            batch_type="agent_file_ingestion",
            space_id=space_id,
            created_by=session.owner_id,
            source_type="agent_session",
            source_id=session.id,
            target_type="agent_batch",
            target_id=plan.id,
            config={
                "item_kind": "agent_file_ingestion",
                "request_file_limit": 20,
                "approval_required": True,
                "plan_limit": 500,
            },
        )
    plan.bulk_batch_id = bulk_batch.id
    for plan_item in plan.items:
        attachment = catalog.get(plan_item.attachment_id) or {}
        path = Path(plan_item.file_path)
        structured_snapshot = (
            (plan_item.table_intent or {}).get("structured_profile")
            if isinstance(plan_item.table_intent, dict)
            else None
        )
        structured_snapshot = (
            dict(structured_snapshot)
            if isinstance(structured_snapshot, dict)
            else {}
        )
        bulk_item = append_bulk_items(
            db,
            bulk_batch,
            [
                {
                    "kind": "agent_file_ingestion",
                    "idempotency_key": f"agent-item:{plan_item.id}"[:128],
                    "position": int(bulk_batch.total_items or 0) + 1,
                    "source_kind": "agent_session",
                    "source_id": session.id,
                    "source_object": plan_item.filename,
                    "filename": plan_item.filename,
                    "file_path": plan_item.file_path,
                    "staging_path": plan_item.file_path,
                    "file_size": path.stat().st_size if path.is_file() else 0,
                    "file_sha256": str(attachment.get("sha256") or ""),
                    "target_dataset_id": plan_item.target_dataset_id,
                    "target_table_id": plan_item.target_table_id,
                    "template_code": plan_item.template_code,
                    "structured_profile_id": str(
                        structured_snapshot.get("profile_id") or ""
                    ),
                    "structured_profile_version": int(
                        structured_snapshot.get("profile_version") or 0
                    ),
                    "schema_snapshot": dict(
                        structured_snapshot.get("schema_snapshot") or {}
                    ),
                    "status": (
                        "skipped"
                        if plan_item.status == "skipped"
                        else "awaiting_approval"
                    ),
                    "upload_complete": path.is_file(),
                    "approval_state": (
                        "not_required"
                        if plan_item.status == "skipped"
                        else "pending"
                    ),
                    "checkpoint": {
                        "plan_id": plan.id,
                        "plan_item_id": plan_item.id,
                        "attachment_id": plan_item.attachment_id,
                    },
                    "item_metadata": {
                        "plan_id": plan.id,
                        "plan_item_id": plan_item.id,
                        "attachment_id": plan_item.attachment_id,
                        "sheet_names": list(plan_item.sheet_names or []),
                        **(
                            {
                                "structured_profile": structured_snapshot
                            }
                            if structured_snapshot
                            else {}
                        ),
                    },
                }
            ],
        )[0]
        plan_item.bulk_item_id = bulk_item.id
    refresh_batch_state(db, bulk_batch)
    _refresh_plan_summary(plan)
    db.commit()
    return load_batch_plan(db, plan.id)


def load_batch_plan(db: Session, plan_id: str) -> AgentBatchPlan:
    plan = db.scalar(
        select(AgentBatchPlan)
        .where(AgentBatchPlan.id == plan_id)
        .options(
            selectinload(AgentBatchPlan.groups).selectinload(
                AgentBatchGroup.items
            ),
            selectinload(AgentBatchPlan.items).selectinload(
                AgentBatchItem.runs
            ),
        )
        .execution_options(populate_existing=True)
    )
    if plan is None:
        raise LookupError("批次计划不存在")
    return plan


def recover_interrupted_batch_plans(db: Session) -> int:
    """Fail interrupted batches and persist a summary that can be retried."""
    plan_ids = list(
        db.scalars(
            select(AgentBatchPlan.id).where(
                AgentBatchPlan.status == "running"
            )
        ).all()
    )
    if not plan_ids:
        return 0
    db.execute(
        update(AgentBatchItem)
        .where(
            AgentBatchItem.plan_id.in_(plan_ids),
            AgentBatchItem.status.in_(["queued", "running"]),
        )
        .values(
            status="failed",
            error="服务重启导致批次执行中断",
            updated_at=utc_now(),
        )
    )
    db.execute(
        update(AgentBatchPlan)
        .where(AgentBatchPlan.id.in_(plan_ids))
        .values(status="failed", updated_at=utc_now())
    )
    db.commit()
    for plan_id in plan_ids:
        plan = load_batch_plan(db, plan_id)
        _refresh_plan_summary(plan)
        for item in plan.items:
            _sync_agent_bulk_item(db, item)
        db.commit()
    return len(plan_ids)


def update_batch_plan(
    db: Session,
    *,
    plan: AgentBatchPlan,
    payload: Any,
) -> AgentBatchPlan:
    if plan.status not in {"draft"}:
        raise ValueError("只有待确认的批次计划可以调整")
    patches = {item.group_id: item for item in payload.groups}
    for group in plan.groups:
        patch = patches.get(group.id)
        if patch is None:
            continue
        target = _resolve_target(
            db,
            data_type_group=group.data_type_group,
            dataset_ref=patch.dataset_ref,
            target_dataset_id=patch.target_dataset_id,
            target_dataset_name=patch.target_dataset_name,
            target_table_id=patch.target_table_id or group.target_table_id or "",
            dataset_action=patch.dataset_action or group.dataset_action,
            dataset_create_spec=(
                patch.dataset_create_spec
                if patch.dataset_create_spec is not None
                else group.dataset_create_spec
            ),
        )
        compatibility_warning = _dataset_type_warning(
            db,
            data_type_group=group.data_type_group,
            target_dataset_id=target["target_dataset_id"],
        )
        if compatibility_warning:
            plan.warnings = [
                *(plan.warnings or []),
                compatibility_warning,
            ]
        if target["dataset_action"] != "skip":
            target_key = (
                target["target_dataset_id"]
                or "create:"
                + normalize_dataset_name(
                    str(target["dataset_create_spec"].get("name") or "")
                )
            )
            for previous in plan.groups:
                if previous.id == group.id:
                    continue
                previous_target_key = (
                    previous.target_dataset_id
                    or "create:"
                    + normalize_dataset_name(
                        str(
                            (previous.dataset_create_spec or {}).get("name")
                            or ""
                        )
                    )
                )
                if (
                    target_key == previous_target_key
                    and previous.data_type_group != group.data_type_group
                ):
                    _validate_mixed_target_group(
                        db,
                        target=target,
                        data_type_group=group.data_type_group,
                        previous_group=previous.data_type_group,
                    )
        group.target_dataset_id = target["target_dataset_id"] or None
        group.target_dataset_name = target["target_dataset_name"]
        group.target_table_id = target.get("target_table_id") or None
        group.target_table_name = str(
            target.get("target_table_name") or ""
        )
        group.dataset_action = target["dataset_action"]
        group.dataset_create_spec = target["dataset_create_spec"]
        for item in group.items:
            item.target_dataset_id = group.target_dataset_id
            item.target_dataset_name = group.target_dataset_name
            item.target_table_id = group.target_table_id
            item.target_table_name = group.target_table_name
            item.target_source = target["target_source"]
            item.dataset_action = group.dataset_action
            item.dataset_create_spec = group.dataset_create_spec
    plan.warnings = list(dict.fromkeys(plan.warnings or []))
    _refresh_plan_summary(plan)
    db.commit()
    return load_batch_plan(db, plan.id)


def approve_batch_plan(db: Session, plan: AgentBatchPlan) -> AgentBatchPlan:
    if plan.status not in {"draft"}:
        raise ValueError("该批次计划已经确认或正在执行")
    plan.status = "approved"
    plan.approved_at = utc_now()
    for group in plan.groups:
        group.status = "approved"
    for item in plan.items:
        if not item.bulk_item_id:
            continue
        bulk_item = db.get(BulkBatchItem, item.bulk_item_id)
        if bulk_item is None:
            continue
        if bulk_item.status == "awaiting_approval":
            bulk_item.status = "queued"
            bulk_item.approval_state = "approved"
            bulk_item.next_attempt_at = utc_now()
        if plan.bulk_batch_id:
            bulk_batch = db.get(BulkBatch, plan.bulk_batch_id)
            if bulk_batch is not None:
                from .bulk_batch_service import refresh_batch_state

                refresh_batch_state(db, bulk_batch)
    db.commit()
    return load_batch_plan(db, plan.id)


def _ensure_plan_datasets(db: Session, plan: AgentBatchPlan) -> None:
    dataset_cache: dict[str, Dataset] = {}
    for group in plan.groups:
        try:
            dataset: Dataset | None = None
            if group.target_dataset_id:
                dataset = db.get(Dataset, group.target_dataset_id)
            if dataset is None and group.dataset_action == "use_existing":
                raise ValueError(f"目标数据集不存在：{group.target_dataset_name}")
            if group.dataset_action == "skip":
                group.status = "skipped"
                for item in group.items:
                    item.status = "skipped"
                    item.error = "用户明确跳过该分组"
                continue
            if dataset is None and group.dataset_action in {
                "create_dataset",
                "derive_excel_sheet_datasets",
            }:
                spec = dict(group.dataset_create_spec or {})
                name = str(spec.get("name") or group.target_dataset_name).strip()
                cache_key = normalize_dataset_name(name)
                dataset = dataset_cache.get(cache_key)
                if dataset is None:
                    resolved = resolve_dataset_reference(db, name)
                    if resolved["status"] == "resolved":
                        dataset = resolved["dataset"]
                    else:
                        spec = _normalize_dataset_create_spec(
                            group.data_type_group,
                            spec,
                        )
                        dataset = create_dataset_record(
                            db,
                            name=name,
                            description=str(spec.get("description") or ""),
                            data_type=str(
                                spec.get("data_type")
                                or data_type_for_group(group.data_type_group)
                            ),
                            upsert_keys=[
                                str(item)
                                for item in spec.get("upsert_keys") or []
                                if str(item).strip()
                            ],
                            source_metadata={
                                **dict(spec.get("source_metadata") or {}),
                                "batch_plan_id": plan.id,
                                "data_type_group": group.data_type_group,
                                "allow_mixed_data_types": bool(
                                    spec.get(
                                        "allow_mixed_data_types",
                                        True,
                                    )
                                ),
                            },
                            physical_table=str(
                                spec.get("planned_physical_table") or ""
                            ),
                        )
                    dataset_cache[cache_key] = dataset
                verified = db.get(Dataset, dataset.id) if dataset else None
                if verified is None:
                    raise ValueError(f"数据集创建后无法重新读取：{name}")
                dataset = verified
                group.target_dataset_id = dataset.id
                group.target_dataset_name = dataset.name
            if dataset is None:
                raise ValueError(
                    f"分组 {group.data_type_group} 没有可用目标数据集"
                )
            confirmation = _dataset_confirmation(dataset)
            if not _dataset_accepts_group(
                data_type_group=group.data_type_group,
                data_type=str(confirmation["data_type"]),
                allow_mixed_data_types=bool(
                    confirmation["allow_mixed_data_types"]
                ),
            ):
                raise ValueError(
                    f"目标数据集 {dataset.name} 的类型为 "
                    f"{dataset.data_type}，不能接收 "
                    f"{group.data_type_group}：未允许混合数据类型"
                )
            group.dataset_create_spec = {
                **dict(group.dataset_create_spec or {}),
                **confirmation,
            }
            for item in group.items:
                item.target_dataset_id = dataset.id
                item.target_dataset_name = dataset.name
                item.dataset_create_spec = group.dataset_create_spec
        except Exception as error:
            message = (
                f"{group.data_type_group} 数据集准备失败："
                f"{type(error).__name__}: {error}"
            )
            group.status = "failed"
            plan.warnings = [*(plan.warnings or []), message]
            for item in group.items:
                if item.status == "queued":
                    item.status = "failed"
                    item.error = message
    db.commit()


def create_plan_datasets(db: Session, plan: AgentBatchPlan) -> AgentBatchPlan:
    if plan.status == "draft":
        plan.status = "approved"
        plan.approved_at = utc_now()
    if plan.status not in {"approved", "completed", "completed_with_errors"}:
        raise ValueError("批次计划尚未批准")
    _ensure_plan_datasets(db, plan)
    failed_groups = [
        group for group in plan.groups if group.status == "failed"
    ]
    if failed_groups:
        plan.status = "failed"
        _refresh_plan_summary(plan)
        db.commit()
        return load_batch_plan(db, plan.id)
    for group in plan.groups:
        if group.status not in {"failed", "skipped"}:
            group.status = "dataset_ready"
    db.commit()
    return load_batch_plan(db, plan.id)


def _batch_run_status(run: IngestionRun) -> str:
    if run.status == "success":
        return "completed"
    if run.status in {"queued", "running"}:
        return "running"
    return "failed"


def _upsert_batch_run(
    db: Session,
    item: AgentBatchItem,
    run: IngestionRun,
    *,
    sheet_name: str = "",
) -> AgentBatchRun:
    batch_run = db.scalar(
        select(AgentBatchRun).where(
            AgentBatchRun.item_id == item.id,
            AgentBatchRun.run_id == run.id,
        )
    )
    if batch_run is None:
        batch_run = AgentBatchRun(
            item_id=item.id,
            run_id=run.id,
            dataset_id=run.dataset_id,
            sheet_name=sheet_name,
        )
        db.add(batch_run)
    batch_run.dataset_id = run.dataset_id
    batch_run.table_id = run.table_id
    batch_run.table_name = run.table_name
    batch_run.sheet_name = sheet_name
    batch_run.status = _batch_run_status(run)
    batch_run.inserted_count = int(run.inserted_count or 0)
    batch_run.updated_count = int(run.updated_count or 0)
    batch_run.duplicate_count = int(run.duplicate_count or 0)
    batch_run.error = str(run.error_message or "")
    if item.bulk_item_id and run.file_type == "structured":
        bulk_item = db.get(BulkBatchItem, item.bulk_item_id)
        if bulk_item is not None:
            bulk_item.ingestion_run_id = run.id
            run.bulk_batch_id = bulk_item.batch_id
            run.bulk_item_id = bulk_item.id
    return batch_run


def _run_pipeline_with_publication_context(
    run_id: str,
    space_id: str,
    publish_context: PublicationContext | None,
):
    if publish_context is not None:
        return run_pipeline(
            run_id,
            space_id,
            publish_context=publish_context,
        )
    return run_pipeline(run_id, space_id)


def _sync_agent_bulk_item(
    db: Session,
    item: AgentBatchItem,
    *,
    message: str = "",
) -> None:
    if not item.bulk_item_id:
        return
    from .bulk_batch_service import refresh_batch_state

    bulk_item = db.get(BulkBatchItem, item.bulk_item_id)
    if bulk_item is None:
        return
    status_map = {
        "running": "running",
        "completed": "succeeded",
        "duplicate": "succeeded",
        "failed": "failed",
        "cancelled": "cancelled",
        "skipped": "skipped",
        "queued": "queued",
    }
    bulk_item.status = status_map.get(item.status, bulk_item.status)
    if bulk_item.status == "running":
        bulk_item.started_at = bulk_item.started_at or utc_now()
        bulk_item.heartbeat_at = utc_now()
    if bulk_item.status in {"succeeded", "failed", "cancelled", "skipped"}:
        bulk_item.finished_at = utc_now()
    if item.error:
        bulk_item.error = item.error[:4000]
        bulk_item.error_type = "transient"
    elif message:
        bulk_item.error = ""
        bulk_item.item_metadata = {
            **(bulk_item.item_metadata or {}),
            "message": message,
        }
    bulk_batch = db.get(BulkBatch, bulk_item.batch_id)
    if bulk_batch is not None:
        refresh_batch_state(db, bulk_batch)


def _execute_item(
    item_id: str,
    space_id: str,
    publish_context: PublicationContext | None = None,
    batch_id: str = "",
) -> str:
    from .database import session_for_space

    db = session_for_space(space_id)
    try:
        item = db.get(AgentBatchItem, item_id)
        if item is None:
            return "failed"
        plan = db.get(AgentBatchPlan, item.plan_id)
        if plan is None:
            item.status = "failed"
            item.error = "批次计划不存在"
            _sync_agent_bulk_item(db, item)
            db.commit()
            return "failed"
        if plan.status == "cancelled" or item.status == "cancelled":
            item.status = "cancelled"
            _sync_agent_bulk_item(db, item, message="批次计划已取消")
            db.commit()
            return item.status
        if item.status not in {"queued", "failed"}:
            return item.status
        if plan.bulk_batch_id:
            bulk_batch = db.get(BulkBatch, plan.bulk_batch_id)
            if bulk_batch is not None:
                if bulk_batch.cancel_requested:
                    item.status = "cancelled"
                    item.error = "统一批次已取消"
                    _sync_agent_bulk_item(
                        db,
                        item,
                        message=item.error,
                    )
                    db.commit()
                    return item.status
                if bulk_batch.pause_requested:
                    # Leave the item queued so a resume can claim it again.
                    return item.status
        item.status = "running"
        item.error = ""
        _sync_agent_bulk_item(db, item)
        db.commit()
        path = Path(item.file_path)
        if not path.is_file():
            raise FileNotFoundError("附件文件不存在")
        structured_snapshot = (
            (item.table_intent or {}).get("structured_profile")
            if isinstance(item.table_intent, dict)
            else None
        )
        structured_snapshot = (
            dict(structured_snapshot)
            if isinstance(structured_snapshot, dict)
            else {}
        )
        structured_profile_config = (
            structured_snapshot.get("config")
            if isinstance(structured_snapshot.get("config"), dict)
            else None
        )
        structured_file = bool(structured_format(item.filename))
        content = b""
        file_sha256 = ""
        file_size_override = 0
        if structured_file:
            digest = hashlib.sha256()
            file_size_override = 0
            with path.open("rb") as stream:
                while chunk := stream.read(1024 * 1024):
                    file_size_override += len(chunk)
                    digest.update(chunk)
            file_sha256 = digest.hexdigest()
            inspection = inspect_file_path(
                item.filename,
                path,
                structured_profile=structured_profile_config,
            )
        else:
            content = path.read_bytes()
            file_size_override = len(content)
            inspection = inspect_file(
                item.filename,
                content,
                structured_profile=structured_profile_config,
            )
        template_code = (
            inspection["recommended_pipeline"]
            if item.template_code == "auto"
            else item.template_code
        )
        if not item.target_dataset_id:
            raise ValueError("批次项缺少目标数据集")
        if lock_dataset_for_write(db, item.target_dataset_id) is None:
            raise ValueError("目标数据集不存在")
        fingerprint = str(
            next(
                (
                    attachment.get("sha256")
                    for message in db.scalars(
                        select(AgentMessage).where(
                            AgentMessage.session_id == plan.session_id
                        )
                    )
                    for attachment in (message.attachments or [])
                    if attachment.get("id") == item.attachment_id
                ),
                "",
            )
        )
        if structured_file:
            fingerprint = file_sha256
        if not fingerprint:
            from .ingestion_service import content_fingerprint

            fingerprint = content_fingerprint(content)
        target_dataset = db.get(Dataset, item.target_dataset_id)
        if target_dataset is None:
            raise ValueError("目标数据集不存在")
        if structured_snapshot:
            structured_metadata = (
                inspection.get("metadata")
                if isinstance(inspection.get("metadata"), dict)
                else {}
            )
            structured_snapshot = {
                **structured_snapshot,
                "schema_snapshot": {
                    "field_schema": list(
                        structured_metadata.get("field_schema") or []
                    ),
                    "schema_version": str(
                        structured_metadata.get("schema_version") or ""
                    ),
                    "source": "full_scan",
                },
            }
        if inspection["file_type"] != "excel":
            dedupe_fingerprint = ingestion_dedupe_fingerprint(
                content,
                parse_plans=inspection.get("parse_plan"),
                content_sha256=fingerprint,
            )
            duplicate = find_duplicate_ingestion_run(
                db,
                dataset_id=item.target_dataset_id,
                fingerprint=fingerprint,
                template_code=template_code,
                dedupe_fingerprint=dedupe_fingerprint,
            )
            if duplicate is not None:
                duplicate_table = (
                    db.get(DatasetTable, duplicate.table_id)
                    if duplicate.table_id
                    else None
                )
                if duplicate_table is not None:
                    item.target_table_id = duplicate_table.id
                    item.target_table_name = duplicate_table.display_name
                _upsert_batch_run(db, item, duplicate)
                item.status = "duplicate"
                _sync_agent_bulk_item(db, item, message="重复文件已跳过")
                db.commit()
                return item.status
            target_table, table_action, table_reason = (
                match_or_create_dataset_table(
                    db,
                    dataset=target_dataset,
                    inspection=inspection,
                    filename=item.filename,
                    template_code=template_code,
                    source_object=item.filename,
                    explicit_table_id=item.target_table_id or None,
                    ambiguous_policy="first",
                    source_kind_override="agent",
                )
            )
            item.target_table_id = target_table.id
            item.target_table_name = target_table.display_name
            item.table_intent = {
                "table_id": target_table.id,
                "display_name": target_table.display_name,
                "table_action": table_action,
                "reason": table_reason,
                **(
                    {"structured_profile": structured_snapshot}
                    if structured_snapshot
                    else {}
                ),
            }
            source_context = {
                "kind": "agent_batch",
                "batch_plan_id": plan.id,
                "batch_item_id": item.id,
                "attachment_id": item.attachment_id,
                "table_id": target_table.id,
                "table_name": target_table.display_name,
                "parse_plan": dict(inspection.get("parse_plan") or {}),
                **(
                    {"structured_profile": structured_snapshot}
                    if structured_snapshot
                    else {}
                ),
            }
            run = create_ingestion_run(
                db,
                filename=item.filename,
                content=content,
                dataset_id=item.target_dataset_id,
                table_id=target_table.id,
                batch_id=batch_id,
                template_code=template_code,
                space_id=space_id,
                source_object=item.filename,
                source_context=source_context,
                inspection_override=inspection,
                dedupe_fingerprint=dedupe_fingerprint,
                source_path_override=str(path.resolve()),
                structured_profile_id=str(
                    structured_snapshot.get("profile_id") or ""
                ),
                structured_profile_version=int(
                    structured_snapshot.get("profile_version") or 0
                ),
                schema_snapshot=dict(
                    structured_snapshot.get("schema_snapshot") or {}
                ),
                content_sha256=fingerprint,
                file_size_override=file_size_override,
            )
            batch_run = _upsert_batch_run(db, item, run)
            batch_run.status = "running"
            db.commit()
            _run_pipeline_with_publication_context(
                run.id,
                space_id,
                publish_context,
            )
            db.expire_all()
            run = db.get(IngestionRun, run.id)
            _upsert_batch_run(db, item, run)
            item.status = "completed" if run.status == "success" else "failed"
            item.error = run.error_message if run.status != "success" else ""
            _sync_agent_bulk_item(db, item)
            db.commit()
            return item.status

        dataset = target_dataset
        plans = prepare_excel_sheet_runs(
            db,
            base_dataset=dataset,
            filename=item.filename,
            content=content,
            batch_id=batch_id,
            template_code=template_code,
            source_id=None,
            space_id=space_id,
            source_object=item.filename,
            sheet_names=item.sheet_names or None,
            source_context={
                "kind": "agent_batch",
                "batch_plan_id": plan.id,
                "batch_item_id": item.id,
                "attachment_id": item.attachment_id,
            },
            inspection=inspection,
        )
        item.table_intent = {
            "sheets": [
                {
                    "sheet_name": str(
                        (
                            getattr(sheet_plan, "table", None).source_metadata
                            or {}
                        ).get(
                            "sheet_name"
                        )
                        or ""
                    )
                    if getattr(sheet_plan, "table", None) is not None
                    else "",
                    "table_id": (
                        getattr(sheet_plan, "table", None).id
                        if getattr(sheet_plan, "table", None) is not None
                        else ""
                    ),
                    "table_name": (
                        getattr(sheet_plan, "table", None).display_name
                        if getattr(sheet_plan, "table", None) is not None
                        else ""
                    ),
                    "table_action": getattr(
                        sheet_plan,
                        "table_action",
                        "reuse",
                    ),
                    "reason": getattr(
                        sheet_plan,
                        "table_match_reason",
                        "",
                    ),
                }
                for sheet_plan in plans
            ]
        }
        first_sheet_table = (
            getattr(plans[0], "table", None) if plans else None
        )
        if len(plans) == 1 and first_sheet_table is not None:
            item.target_table_id = first_sheet_table.id
            item.target_table_name = first_sheet_table.display_name
        failures = []
        for sheet_plan in plans:
            run = sheet_plan.run
            sheet_name = str(
                (run.source_context or {}).get("sheet_name") or ""
            )
            batch_run = _upsert_batch_run(
                db,
                item,
                run,
                sheet_name=sheet_name,
            )
            try:
                if not sheet_plan.duplicate:
                    batch_run.status = "running"
                    db.commit()
                    _run_pipeline_with_publication_context(
                        run.id,
                        space_id,
                        publish_context,
                    )
                    db.expire_all()
                    run = db.get(IngestionRun, run.id)
                _upsert_batch_run(
                    db,
                    item,
                    run,
                    sheet_name=sheet_name,
                )
                if run.status != "success":
                    failures.append(
                        f"{sheet_name or run.id}: "
                        f"{run.error_message or run.status}"
                    )
            except Exception as error:
                db.rollback()
                batch_run = db.scalar(
                    select(AgentBatchRun).where(
                        AgentBatchRun.item_id == item.id,
                        AgentBatchRun.run_id == run.id,
                    )
                )
                if batch_run is not None:
                    batch_run.status = "failed"
                    batch_run.error = (
                        f"{type(error).__name__}: {error}"
                    )[:4000]
                    db.commit()
                failures.append(
                    f"{sheet_name or run.id}: {type(error).__name__}: {error}"
                )
        item.status = "failed" if failures else "completed"
        item.error = "\n".join(failures)
        _sync_agent_bulk_item(db, item)
        db.commit()
        return item.status
    except Exception as error:
        db.rollback()
        item = db.get(AgentBatchItem, item_id)
        if item is not None:
            item.status = "failed"
            item.error = f"{type(error).__name__}: {error}"[:4000]
            for batch_run in item.runs:
                if batch_run.status in {"queued", "running"}:
                    batch_run.status = "failed"
                    batch_run.error = item.error
            _sync_agent_bulk_item(db, item)
            db.commit()
        return "failed"
    finally:
        db.close()


def _refresh_plan_summary(plan: AgentBatchPlan) -> None:
    counts = Counter(item.status for item in plan.items)
    planned_dataset_creations = len(
        {
            group.target_dataset_id
            or normalize_dataset_name(
                str(group.dataset_create_spec.get("name") or "")
            )
            for group in plan.groups
            if group.dataset_action
            in {
                "create_dataset",
                "derive_excel_sheet_datasets",
            }
            and (
                group.target_dataset_id
                or str(group.dataset_create_spec.get("name") or "").strip()
            )
        }
    )
    planned_run_count = sum(
        (
            len(item.sheet_names or [])
            if item.file_type == "excel"
            else 1
        )
        for item in plan.items
    )
    excel_sheet_count = sum(
        len(item.sheet_names or [])
        for item in plan.items
        if item.file_type == "excel"
    )
    for group in plan.groups:
        statuses = {item.status for item in group.items}
        if not statuses:
            continue
        if "running" in statuses or (
            "queued" in statuses and plan.status == "running"
        ):
            group.status = "running"
        elif "queued" in statuses:
            continue
        elif "failed" in statuses:
            group.status = "failed"
        elif statuses == {"skipped"}:
            group.status = "skipped"
        elif statuses == {"cancelled"}:
            group.status = "cancelled"
        elif statuses <= {"completed", "duplicate"}:
            group.status = "completed"
    total = len(plan.items)
    finished = sum(
        counts[status]
        for status in {"completed", "failed", "duplicate", "skipped", "cancelled"}
    )
    active = sum(counts[status] for status in ACTIVE_ITEM_STATUSES)
    remaining = max(0, total - finished)
    counted_runs: dict[str, AgentBatchRun] = {}
    for item in plan.items:
        if item.status == "duplicate":
            continue
        for run in item.runs:
            if run.status == "completed":
                counted_runs.setdefault(run.run_id, run)
    plan.summary = {
        "total": total,
        "completed": counts["completed"],
        "running": counts["running"],
        "queued": counts["queued"],
        "failed": counts["failed"],
        "duplicate": counts["duplicate"],
        "skipped": counts["skipped"],
        "cancelled": counts["cancelled"],
        "finished": finished,
        "active": active,
        "remaining": remaining,
        "progress": round((finished / total) * 100, 1) if total else 0,
        "run_count": len(counted_runs),
        "planned_run_count": planned_run_count,
        "planned_dataset_creations": planned_dataset_creations,
        "excel_sheet_count": excel_sheet_count,
        "inserted_count": sum(run.inserted_count for run in counted_runs.values()),
        "updated_count": sum(run.updated_count for run in counted_runs.values()),
        "duplicate_count": sum(run.duplicate_count for run in counted_runs.values()),
    }


def execute_batch_plan(
    db: Session,
    plan: AgentBatchPlan,
    *,
    publish_context: PublicationContext | None = None,
) -> AgentBatchPlan:
    if plan.status == "draft":
        plan.status = "approved"
        plan.approved_at = utc_now()
        db.commit()
    if plan.status not in {
        "approved",
        "failed",
        "completed_with_errors",
        "paused",
    }:
        raise ValueError("批次计划尚未批准或当前不可执行")
    claimed = db.execute(
        update(AgentBatchPlan)
        .where(
            AgentBatchPlan.id == plan.id,
            AgentBatchPlan.status.in_(
                [
                    "approved",
                    "failed",
                    "completed_with_errors",
                    "paused",
                ]
            ),
        )
        .values(status="running", updated_at=utc_now())
    )
    if claimed.rowcount != 1:
        db.rollback()
        raise ValueError("批次正在执行或当前不可执行")
    db.commit()
    plan = load_batch_plan(db, plan.id)
    try:
        _ensure_plan_datasets(db, plan)
        for item in plan.items:
            _sync_agent_bulk_item(db, item)
        db.commit()
    except Exception:
        plan.status = "failed"
        db.commit()
        raise
    space_id = plan.data_space_id

    if APP_ENV == "test":
        threading.Thread(
            target=run_batch_plan_job,
            args=(plan.id, space_id, publish_context),
            name=f"agent-batch-{plan.id}",
            daemon=True,
        ).start()
    else:
        worker_env = {**os.environ, "PYTHONUTF8": "1"}
        if publish_context is not None and publish_context.access_token:
            worker_env["DATA_INGESTION_AUTO_PUBLISH_TOKEN"] = (
                publish_context.access_token
            )
        subprocess.Popen(
            [
                sys.executable,
                "-m",
                "app.agent_batch_worker",
                plan.id,
                space_id,
            ],
            env=worker_env,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
            close_fds=True,
        )
    _refresh_plan_summary(plan)
    db.commit()
    return load_batch_plan(db, plan.id)


def run_batch_plan_job(
    plan_id: str,
    space_id: str,
    publish_context: PublicationContext | None = None,
) -> None:
    from .database import session_for_space

    executor_failed = False
    try:
        with ThreadPoolExecutor(
            max_workers=max(1, min(AGENT_BATCH_CONCURRENCY, 16)),
            thread_name_prefix=f"agent-batch-{plan_id}",
        ) as executor:
            item_db = session_for_space(space_id)
            batch_ids: dict[str, str] = {}
            try:
                plan = load_batch_plan(item_db, plan_id)
                queued_items = sorted(
                    (
                        item
                        for item in plan.items
                        if item.status == "queued"
                    ),
                    key=lambda item: (
                        item.created_at or utc_now(),
                        item.id,
                    ),
                )
                grouped_item_ids: dict[str, list[str]] = {}
                for item in queued_items:
                    group_key = (
                        f"dataset:{item.target_dataset_id}"
                        if item.target_dataset_id
                        else f"item:{item.id}"
                    )
                    grouped_item_ids.setdefault(group_key, []).append(item.id)
                dataset_ids = {
                    str(item.target_dataset_id or "")
                    for item in queued_items
                    if item.target_dataset_id
                }
                for dataset_id in sorted(dataset_ids):
                    batch_id = hashlib.sha256(
                        f"agent-batch:{plan_id}:{dataset_id}".encode("utf-8")
                    ).hexdigest()[:32]
                    batch = item_db.get(IngestionBatch, batch_id)
                    if batch is None:
                        item_db.add(
                            IngestionBatch(
                                id=batch_id,
                                dataset_id=dataset_id,
                                original_name=f"Agent batch {plan_id[:12]}",
                                file_sha256="",
                                file_size=0,
                                source="agent_batch",
                                status="queued",
                            )
                        )
                    batch_ids[dataset_id] = batch_id
                item_db.commit()
                item_batch_ids = {
                    item.id: batch_ids.get(str(item.target_dataset_id or ""), "")
                    for item in plan.items
                }
            finally:
                item_db.close()

            def execute_dataset_group(queued_item_ids: list[str]) -> None:
                # One dataset is written sequentially within a plan. Different
                # datasets still run in parallel up to the configured worker
                # limit, while shared table row locks cannot deadlock each other.
                for queued_item_id in queued_item_ids:
                    _execute_item(
                        queued_item_id,
                        space_id,
                        publish_context,
                        item_batch_ids.get(queued_item_id, ""),
                    )

            futures = [
                executor.submit(execute_dataset_group, group_item_ids)
                for group_item_ids in grouped_item_ids.values()
            ]
            for future in as_completed(futures):
                future.result()
    except Exception:
        # Individual items isolate their own failures. This covers worker-level
        # failures so the plan never remains permanently running.
        executor_failed = True
    final_db = session_for_space(space_id)
    try:
        final_plan = load_batch_plan(final_db, plan_id)
        if executor_failed:
            for item in final_plan.items:
                if item.status in ACTIVE_ITEM_STATUSES:
                    item.status = "failed"
                    item.error = "批次执行器中断；请使用重试失败项继续"
        _refresh_plan_summary(final_plan)
        for item in final_plan.items:
            _sync_agent_bulk_item(final_db, item)
        bulk_batch = (
            final_db.get(BulkBatch, final_plan.bulk_batch_id)
            if final_plan.bulk_batch_id
            else None
        )
        if final_plan.status == "cancelled" or (
            bulk_batch is not None and bulk_batch.cancel_requested
        ):
            final_plan.status = "cancelled"
        elif (
            bulk_batch is not None
            and bulk_batch.pause_requested
            and any(item.status == "queued" for item in final_plan.items)
        ):
            final_plan.status = "paused"
        else:
            final_plan.status = (
                "completed_with_errors"
                if final_plan.summary["failed"]
                else "completed"
            )
        final_db.commit()
    finally:
        final_db.close()


def retry_batch_items(
    db: Session,
    plan: AgentBatchPlan,
    item_ids: list[str],
    *,
    publish_context: PublicationContext | None = None,
) -> AgentBatchPlan:
    if plan.status == "running":
        raise ValueError("批次正在执行，不能重试")
    if plan.status == "cancelled":
        raise ValueError("已取消的批次不能重试")
    requested = set(item_ids)
    retryable = [
        item
        for item in plan.items
        if (not requested or item.id in requested) and item.status == "failed"
    ]
    if not retryable:
        raise ValueError("没有可重试的失败项")
    retry_group_ids = {item.group_id for item in retryable}
    retry_groups = {
        group.id: group for group in plan.groups if group.id in retry_group_ids
    }
    for group in retry_groups.values():
        group.status = "approved"
    stale_prefixes = {
        f"{group.data_type_group} 数据集准备失败："
        for group in retry_groups.values()
    }
    if stale_prefixes and plan.warnings:
        plan.warnings = [
            warning
            for warning in plan.warnings
            if not any(
                str(warning).startswith(prefix)
                for prefix in stale_prefixes
            )
        ]
    for item in retryable:
        item.status = "queued"
        item.error = ""
        _sync_agent_bulk_item(db, item)
    plan.status = "approved"
    _refresh_plan_summary(plan)
    db.commit()
    if publish_context is None:
        return execute_batch_plan(db, plan)
    return execute_batch_plan(
        db,
        plan,
        publish_context=publish_context,
    )


def cancel_batch_plan(db: Session, plan: AgentBatchPlan) -> AgentBatchPlan:
    if plan.status in {"completed", "completed_with_errors", "cancelled"}:
        raise ValueError("该批次已经结束")
    plan.status = "cancelled"
    for item in plan.items:
        if item.status == "queued":
            item.status = "cancelled"
            _sync_agent_bulk_item(db, item, message="批次计划已取消")
    _refresh_plan_summary(plan)
    db.commit()
    return load_batch_plan(db, plan.id)


def cancel_agent_plans_for_bulk(
    db: Session,
    bulk_batch: BulkBatch,
) -> None:
    plans = list(
        db.scalars(
            select(AgentBatchPlan).where(
                AgentBatchPlan.bulk_batch_id == bulk_batch.id,
                AgentBatchPlan.status.notin_(
                    (
                        "completed",
                        "completed_with_errors",
                        "cancelled",
                    )
                ),
            )
        ).all()
    )
    for plan in plans:
        plan.status = "cancelled"
        for item in plan.items:
            if item.status == "queued":
                item.status = "cancelled"
                item.error = "统一批次已取消"
        _refresh_plan_summary(plan)


def resume_agent_plans_for_bulk(
    db: Session,
    bulk_batch: BulkBatch,
    *,
    publish_context: PublicationContext | None = None,
) -> list[AgentBatchPlan]:
    if bulk_batch.batch_type != "agent_file_ingestion":
        return []
    plan_ids = list(
        db.scalars(
            select(AgentBatchPlan.id).where(
                AgentBatchPlan.bulk_batch_id == bulk_batch.id,
                AgentBatchPlan.status == "paused",
            )
        ).all()
    )
    resumed: list[AgentBatchPlan] = []
    for plan_id in plan_ids:
        plan = load_batch_plan(db, plan_id)
        plan.status = "approved"
        for item in plan.items:
            if item.status == "queued":
                item.error = ""
        _refresh_plan_summary(plan)
        db.commit()
        resumed.append(
            execute_batch_plan(
                db,
                plan,
                publish_context=publish_context,
            )
        )
    return resumed


def retry_agent_plans_for_bulk(
    db: Session,
    bulk_batch: BulkBatch,
    *,
    publish_context: PublicationContext | None = None,
) -> list[AgentBatchPlan]:
    if bulk_batch.batch_type != "agent_file_ingestion":
        return []
    queued_bulk_ids = set(
        db.scalars(
            select(BulkBatchItem.id).where(
                BulkBatchItem.batch_id == bulk_batch.id,
                BulkBatchItem.status == "queued",
            )
        ).all()
    )
    if not queued_bulk_ids:
        return []
    plan_ids = list(
        db.scalars(
            select(AgentBatchPlan.id).where(
                AgentBatchPlan.bulk_batch_id == bulk_batch.id,
            )
        ).all()
    )
    retry_plan_ids: list[str] = []
    for plan_id in plan_ids:
        plan = load_batch_plan(db, plan_id)
        changed = False
        for item in plan.items:
            if (
                item.bulk_item_id in queued_bulk_ids
                and item.status in {"failed", "cancelled"}
            ):
                item.status = "queued"
                item.error = ""
                changed = True
        if not changed:
            continue
        plan.status = "approved"
        _refresh_plan_summary(plan)
        db.commit()
        retry_plan_ids.append(plan.id)
    resumed: list[AgentBatchPlan] = []
    for plan_id in retry_plan_ids:
        plan = load_batch_plan(db, plan_id)
        resumed.append(
            execute_batch_plan(
                db,
                plan,
                publish_context=publish_context,
            )
        )
    return resumed


def batch_status(
    plan: AgentBatchPlan,
    *,
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    _refresh_plan_summary(plan)
    return serialize_batch_plan(plan, page=page, page_size=page_size)


def serialize_batch_plan(
    plan: AgentBatchPlan,
    *,
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    _refresh_plan_summary(plan)
    summary = plan.summary or {}
    groups = sorted(
        plan.groups,
        key=lambda group: (
            group.created_at.isoformat() if group.created_at else "",
            str(group.id or ""),
        ),
    )
    items = sorted(
        plan.items,
        key=lambda item: (
            item.created_at.isoformat() if item.created_at else "",
            str(item.id or ""),
        ),
    )
    page = max(1, int(page or 1))
    page_size = max(1, min(500, int(page_size or 50)))
    item_start = (page - 1) * page_size
    selected_items = items[item_start : item_start + page_size]
    return {
        "id": plan.id,
        "bulk_batch_id": plan.bulk_batch_id,
        "session_id": plan.session_id,
        "data_space_id": plan.data_space_id,
        "status": plan.status,
        "created_by": plan.created_by,
        "created_at": _iso(plan.created_at),
        "approved_at": _iso(plan.approved_at),
        "summary": summary,
        "warnings": plan.warnings or [],
        "groups": [
            {
                "id": group.id,
                "plan_id": group.plan_id,
                "data_type_group": group.data_type_group,
                "file_types": group.file_types or [],
                "attachment_ids": group.attachment_ids or [],
                "template_code": group.template_code,
                "target_dataset_id": group.target_dataset_id,
                "target_dataset_name": group.target_dataset_name,
                "target_table_id": group.target_table_id or "",
                "target_table_name": group.target_table_name or "",
                "table_intent": group.table_intent or {},
                "dataset_action": group.dataset_action,
                "dataset_create_spec": group.dataset_create_spec or {},
                "dataset_confirmation": {
                    "name": group.target_dataset_name,
                    "data_type": str(
                        (group.dataset_create_spec or {}).get(
                            "data_type",
                            "",
                        )
                    ),
                    "storage_mode": str(
                        (group.dataset_create_spec or {}).get(
                            "storage_mode",
                            "dedicated",
                        )
                    ),
                    "allow_mixed_data_types": bool(
                        (group.dataset_create_spec or {}).get(
                            "allow_mixed_data_types",
                            False,
                        )
                    ),
                    "physical_table": str(
                        (group.dataset_create_spec or {}).get(
                            "planned_physical_table",
                            "",
                        )
                    ),
                    "target_table": str(
                        (group.dataset_create_spec or {}).get(
                            "planned_target_table",
                            "",
                        )
                    ),
                },
                "status": group.status,
            }
            for group in groups
        ],
        "items": [
            {
                "id": item.id,
                "plan_id": item.plan_id,
                "group_id": item.group_id,
                "source_kind": item.source_kind,
                "attachment_id": item.attachment_id,
                "file_path": item.file_path,
                "filename": item.filename,
                "file_type": item.file_type,
                "template_code": item.template_code,
                "target_dataset_id": item.target_dataset_id,
                "target_dataset_name": item.target_dataset_name,
                "target_table_id": item.target_table_id or "",
                "target_table_name": item.target_table_name or "",
                "table_intent": item.table_intent or {},
                "target_source": item.target_source,
                "dataset_action": item.dataset_action,
                "dataset_create_spec": item.dataset_create_spec or {},
                "sheet_names": item.sheet_names or [],
                "status": item.status,
                "run_ids": [
                    run.run_id
                    for run in sorted(
                        item.runs,
                        key=lambda run: (
                            run.created_at.isoformat()
                            if run.created_at
                            else "",
                            str(run.id or ""),
                        ),
                    )
                ],
                "runs": [
                    {
                        "id": run.id,
                        "run_id": run.run_id,
                        "dataset_id": run.dataset_id,
                        "table_id": run.table_id or "",
                        "table_name": run.table_name or "",
                        "sheet_name": run.sheet_name,
                        "status": run.status,
                        "inserted_count": run.inserted_count,
                        "updated_count": run.updated_count,
                        "duplicate_count": run.duplicate_count,
                        "error": run.error,
                    }
                    for run in sorted(
                        item.runs,
                        key=lambda run: (
                            run.created_at.isoformat()
                            if run.created_at
                            else "",
                            str(run.id or ""),
                        ),
                    )
                ],
                "error": item.error,
            }
            for item in selected_items
        ],
        "item_page": page,
        "item_page_size": page_size,
        "item_total": len(items),
        "item_has_more": item_start + len(selected_items) < len(items),
        "next_page": (
            page + 1
            if item_start + len(selected_items) < len(items)
            else None
        ),
    }


def serialize_source_route(route: Any) -> dict[str, Any]:
    from .source_routing import route_template_details

    details = route_template_details(
        route.template_code,
        file_type=str((route.match or {}).get("file_type") or ""),
        dataset=route.dataset,
    )
    return {
        "id": route.id,
        "source_id": route.source_id,
        "match": route.match or {},
        "target_dataset_id": route.target_dataset_id,
        "target_dataset_name": route.dataset.name if route.dataset else "",
        "target_table_id": route.target_table_id or "",
        "target_table_name": (
            route.target_table.display_name if route.target_table else ""
        ),
        "matching_strategy": route.matching_strategy or "schema_match",
        "structured_profile_id": str(route.structured_profile_id or ""),
        "structured_profile_version": int(
            route.structured_profile_version or 0
        ),
        "schema_snapshot": dict(route.schema_snapshot or {}),
        "template_code": details["template_code"],
        "template_name": details["template_name"],
        "supported_types": details["supported_types"],
        "compatibility_status": details["compatibility_status"],
        "compatibility_message": details["compatibility_message"],
        "target_dataset_type": (
            route.dataset.data_type if route.dataset else ""
        ),
        "dataset_compatibility_status": details[
            "dataset_compatibility_status"
        ],
        "dataset_compatibility_message": details[
            "dataset_compatibility_message"
        ],
        "enabled": route.enabled,
        "created_at": _iso(route.created_at),
        "updated_at": _iso(route.updated_at),
    }


def serialize_source(source: DataSource) -> dict[str, Any]:
    return {
        "id": source.id,
        "name": source.name,
        "source_type": source.source_type,
        "config": public_source_config(source.config),
        "status": source.status,
        "last_checked_at": _iso(source.last_checked_at),
        "created_at": _iso(source.created_at),
    }
