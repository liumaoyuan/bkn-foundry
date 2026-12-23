from __future__ import annotations

from dataclasses import dataclass
import hashlib
import io
import json
import re
import threading
from pathlib import Path
from typing import Any
from uuid import uuid4

from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from .dataset_naming import (
    dataset_storage_values,
    excel_sheet_dataset_values,
    normalize_dataset_name,
)
from .file_inspector import inspect_file
from .ingestion_service import (
    IngestionValidationError,
    content_fingerprint,
    create_ingestion_run,
    find_duplicate_ingestion_run,
    ingestion_dedupe_fingerprint,
    ingestion_unit_fingerprint,
    validate_dataset_file_type,
)
from .models import (
    AgentBatchRun,
    AutoScanJob,
    DataQualityCheck,
    DataSourceRoute,
    Dataset,
    DatasetAuditLog,
    DatasetExportTask,
    DatasetPublication,
    DatasetRecord,
    DatasetRecordDedupe,
    DatasetRecordRevision,
    DatasetRecordSnapshot,
    DatasetTable,
    DatasetTablePublication,
    IngestionBatch,
    IngestionRun,
    utc_now,
)
from .query_safety import ordered_models
from .dataset_table_service import (
    ensure_default_dataset_table,
    match_or_create_dataset_table,
    recalculate_dataset_record_count,
)
from .record_storage import (
    drop_dedicated_table,
    ensure_dataset_table,
    lock_dataset_for_write,
)
from .storage import storage
from .tabular_plan import SheetParsePlan


_dataset_create_locks_guard = threading.Lock()
_dataset_create_locks: dict[str, threading.Lock] = {}


def _dataset_create_lock(normalized_name: str) -> threading.Lock:
    """Serialize same-name creation inside one process.

    The database unique constraint remains the cross-process source of truth.
    This lock also avoids racing dedicated-table DDL in the common single
    service deployment.
    """
    with _dataset_create_locks_guard:
        return _dataset_create_locks.setdefault(
            normalized_name,
            threading.Lock(),
        )


def dataset_name_conflict(
    db: Session,
    name: str,
    *,
    exclude_dataset_id: str = "",
) -> Dataset | None:
    normalized = normalize_dataset_name(name)
    if not normalized:
        return None
    query = select(Dataset).where(
        or_(
            Dataset.name_normalized == normalized,
            Dataset.name_normalized.is_(None),
            Dataset.name_normalized == "",
        )
    )
    if exclude_dataset_id:
        query = query.where(Dataset.id != exclude_dataset_id)
    for candidate in db.scalars(query):
        if normalize_dataset_name(candidate.name) == normalized:
            return candidate
    return None


def merge_legacy_excel_sheet_datasets(db: Session) -> int:
    """Fold legacy per-sheet container datasets into their owning dataset."""
    datasets = list(db.scalars(select(Dataset)).all())
    by_id = {item.id: item for item in datasets}
    merged = 0
    for derived in sorted(datasets, key=lambda item: (item.created_at, item.id)):
        metadata = (
            dict(derived.source_metadata or {})
            if isinstance(derived.source_metadata, dict)
            else {}
        )
        if metadata.get("kind") != "excel_sheet":
            continue
        base_id = str(metadata.get("base_dataset_id") or "").strip()
        base = by_id.get(base_id)
        seen = {derived.id}
        while base is not None:
            base_metadata = (
                dict(base.source_metadata or {})
                if isinstance(base.source_metadata, dict)
                else {}
            )
            if base_metadata.get("kind") != "excel_sheet":
                break
            if base.id in seen:
                base = None
                break
            seen.add(base.id)
            base = by_id.get(
                str(base_metadata.get("base_dataset_id") or "").strip()
            )
        if base is None or base.id == derived.id:
            continue
        if db.scalar(
            select(DatasetTable.id)
            .where(DatasetTable.dataset_id == derived.id)
            .limit(1)
        ):
            # Tables already attached to a derived container need an explicit
            # conflict review; do not risk merging two real table sets.
            continue
        base_table_ids = set(
            db.scalars(
                select(DatasetTable.id).where(
                    DatasetTable.dataset_id == base.id
                )
            ).all()
        )
        derived_runs = list(
            db.scalars(
                select(IngestionRun).where(
                    IngestionRun.dataset_id == derived.id
                )
            ).all()
        )
        if any(
            run.table_id and run.table_id not in base_table_ids
            for run in derived_runs
        ):
            continue
        for model in (
            IngestionRun,
            IngestionBatch,
            DatasetRecord,
            DatasetRecordRevision,
            DatasetRecordSnapshot,
            DatasetRecordDedupe,
            DatasetTablePublication,
            DataQualityCheck,
            DatasetAuditLog,
            DatasetExportTask,
            AutoScanJob,
            DataSourceRoute,
            AgentBatchRun,
        ):
            target_column = (
                DataSourceRoute.target_dataset_id
                if model is DataSourceRoute
                else model.dataset_id
            )
            db.execute(
                update(model)
                .where(target_column == derived.id)
                .values({target_column.key: base.id})
            )
        for publication in db.scalars(
            select(DatasetPublication).where(
                DatasetPublication.dataset_id == derived.id
            )
        ).all():
            db.delete(publication)
        db.flush()
        db.delete(derived)
        by_id.pop(derived.id, None)
        db.flush()
        base_metadata = dict(base.source_metadata or {})
        base_metadata["dataset_role"] = "container"
        base.source_metadata = base_metadata
        version_numbers = [
            int(item.dataset_version_number or item.version_number or 0)
            for item in db.scalars(
                select(IngestionRun).where(
                    IngestionRun.dataset_id == base.id,
                    IngestionRun.status == "success",
                )
            ).all()
        ]
        base.current_version_number = max(
            int(base.current_version_number or 0),
            max(version_numbers, default=0),
        )
        recalculate_dataset_record_count(db, base)
        merged += 1
    if merged:
        db.commit()
    return merged


def targetable_dataset_ids(db: Session) -> set[str]:
    rows = list(
        db.execute(
            select(Dataset.id, Dataset.source_metadata).where(
                or_(
                    Dataset.lifecycle_status == "active",
                    Dataset.lifecycle_status == "",
                    Dataset.lifecycle_status.is_(None),
                )
            )
        ).all()
    )
    metadata_by_id = {
        str(dataset_id): metadata if isinstance(metadata, dict) else {}
        for dataset_id, metadata in rows
    }
    dataset_ids = set(metadata_by_id)
    invalid_ids: set[str] = set()
    for dataset_id in dataset_ids:
        metadata = metadata_by_id[dataset_id]
        if metadata.get("kind") != "excel_sheet":
            continue
        seen: set[str] = set()
        current_id = dataset_id
        while current_id not in seen:
            seen.add(current_id)
            current = metadata_by_id.get(current_id, {})
            if current.get("kind") != "excel_sheet":
                break
            parent_id = str(current.get("base_dataset_id") or "").strip()
            if not parent_id or parent_id not in dataset_ids:
                invalid_ids.add(dataset_id)
                break
            current_id = parent_id
        else:
            invalid_ids.add(dataset_id)
    return dataset_ids - invalid_ids


def legacy_alias_dataset_ids(db: Session) -> set[str]:
    """Return legacy dataset IDs that are represented as compatibility tables."""
    return {
        str(dataset_id)
        for dataset_id in db.scalars(
            select(DatasetTable.legacy_dataset_id).where(
                DatasetTable.legacy_dataset_id.is_not(None)
            )
        ).all()
        if dataset_id
    }


def hidden_catalog_dataset_ids(db: Session) -> set[str]:
    """Datasets that should be folded into a parent or hidden as orphans."""
    all_ids = set(db.scalars(select(Dataset.id)).all())
    return (all_ids - targetable_dataset_ids(db)) | legacy_alias_dataset_ids(db)


def dataset_is_targetable(dataset: Dataset, allowed_ids: set[str]) -> bool:
    return dataset.id in allowed_ids


def resolve_dataset_reference(
    db: Session,
    reference: str,
    *,
    targetable_only: bool = False,
) -> dict[str, Any]:
    raw = str(reference or "").strip()
    if not raw:
        return {"status": "missing", "candidates": []}
    allowed_ids = targetable_dataset_ids(db) if targetable_only else None
    exact_id = db.get(Dataset, raw)
    if exact_id is not None and str(exact_id.lifecycle_status or "active") == "deleted":
        return {"status": "missing", "candidates": []}
    if exact_id is not None:
        if allowed_ids is not None and exact_id.id not in allowed_ids:
            return {
                "status": "invalid",
                "reason": "孤儿 Excel Sheet 子数据集不能作为入库目标",
                "candidates": [],
            }
        return {"status": "resolved", "match": "id", "dataset": exact_id, "candidates": [exact_id]}
    all_exact = ordered_models(
        db,
        select(Dataset).where(
            Dataset.name == raw,
            or_(
                Dataset.lifecycle_status == "active",
                Dataset.lifecycle_status == "",
                Dataset.lifecycle_status.is_(None),
            ),
        ),
        model=Dataset,
        order_by=(Dataset.created_at.asc(),),
    )
    exact = (
        [dataset for dataset in all_exact if dataset.id in allowed_ids]
        if allowed_ids is not None
        else all_exact
    )
    if all_exact and not exact:
        return {
            "status": "invalid",
            "reason": "孤儿 Excel Sheet 子数据集不能作为入库目标",
            "candidates": [],
        }
    if len(exact) == 1:
        return {
            "status": "resolved",
            "match": "exact_name",
            "dataset": exact[0],
            "candidates": exact,
        }
    normalized = normalize_dataset_name(raw)
    normalized_matches = [
        candidate
        for candidate in ordered_models(
            db,
            select(Dataset).where(
                or_(
                    Dataset.lifecycle_status == "active",
                    Dataset.lifecycle_status == "",
                    Dataset.lifecycle_status.is_(None),
                ),
                or_(
                    Dataset.name_normalized == normalized,
                    Dataset.name_normalized.is_(None),
                    Dataset.name_normalized == "",
                )
            ),
            model=Dataset,
            order_by=(Dataset.created_at.asc(),),
        )
        if normalize_dataset_name(candidate.name) == normalized
        and (allowed_ids is None or candidate.id in allowed_ids)
    ]
    if len(normalized_matches) == 1:
        return {
            "status": "resolved",
            "match": "normalized_name",
            "dataset": normalized_matches[0],
            "candidates": normalized_matches,
        }
    if len(normalized_matches) > 1:
        return {
            "status": "ambiguous",
            "candidates": normalized_matches,
        }
    return {"status": "missing", "candidates": []}


def create_dataset_record(
    db: Session,
    *,
    name: str,
    description: str = "",
    data_type: str = "mixed",
    upsert_keys: list[str] | None = None,
    source_metadata: dict[str, Any] | None = None,
    slug: str = "",
    physical_table: str = "",
) -> Dataset:
    normalized_name = str(name).strip()
    if not normalized_name:
        raise ValueError("数据集名称不能为空")
    normalized_name_value = normalize_dataset_name(normalized_name)
    with _dataset_create_lock(normalized_name_value):
        if dataset_name_conflict(db, normalized_name) is not None:
            raise ValueError("同一数据空间内已存在规范化名称相同的数据集")
        storage_values = dataset_storage_values(normalized_name)
        logical_slug = slug.strip() or storage_values["slug"]
        if db.scalar(select(Dataset.id).where(Dataset.slug == logical_slug)):
            raise ValueError("同名数据集已存在")
        dataset_id = uuid4().hex
        dataset = Dataset(
            id=dataset_id,
            name=normalized_name[:120],
            name_normalized=normalized_name_value,
            slug=logical_slug,
            description=description,
            data_type=data_type,
            target_table=storage_values["target_table"],
            storage_mode="dedicated",
            upsert_keys=list(upsert_keys or []),
            source_metadata={
                **dict(source_metadata or {}),
                "allow_mixed_data_types": bool(
                    dict(source_metadata or {}).get(
                        "allow_mixed_data_types",
                        data_type == "mixed",
                    )
                ),
            },
            physical_table=(
                physical_table
                or storage_values["physical_table"]
            ),
        )
        table_created = False
        try:
            existing_table = dataset.physical_table in set(
                db.get_bind().dialect.get_table_names(
                    db.connection()
                )
            )
            dataset.physical_table = ensure_dataset_table(
                db.get_bind(),
                dataset,
            )
            table_created = not existing_table
            dataset.partition_mode = (
                "month"
                if db.get_bind().dialect.name in {"mysql", "mariadb"}
                else ""
            )
            db.add(dataset)
            db.flush()
            ensure_default_dataset_table(db, dataset, commit=False)
            db.commit()
            db.refresh(dataset)
            return dataset
        except IntegrityError as error:
            db.rollback()
            owner = db.scalar(
                select(Dataset.id).where(
                    Dataset.physical_table == dataset.physical_table
                )
            )
            if table_created and owner is None:
                try:
                    drop_dedicated_table(
                        db.get_bind(),
                        dataset.physical_table,
                    )
                except Exception:
                    pass
            raise ValueError(
                "同一数据空间内已存在规范化名称相同的数据集"
            ) from error
        except Exception:
            db.rollback()
            owner = db.scalar(
                select(Dataset.id).where(
                    Dataset.physical_table == dataset.physical_table
                )
            )
            if table_created and owner is None:
                try:
                    drop_dedicated_table(
                        db.get_bind(),
                        dataset.physical_table,
                    )
                except Exception:
                    pass
            raise


def ensure_excel_sheet_dataset(
    db: Session,
    *,
    base_dataset: Dataset,
    workbook_name: str,
    workbook_identity: str,
    legacy_workbook_identity: str = "",
    sheet_name: str,
    sheet_index: int,
    sheet_row_count: int,
    sheet_column_count: int,
) -> Dataset:
    current_base = db.get(Dataset, base_dataset.id)
    if current_base is None:
        raise IngestionValidationError(404, "Excel Sheet 的父数据集不存在")
    validate_dataset_file_type(current_base, "excel")
    for candidate in ordered_models(
        db,
        select(Dataset),
        model=Dataset,
        order_by=(Dataset.created_at.asc(),),
    ):
        metadata = candidate.source_metadata or {}
        if (
            metadata.get("kind") == "excel_sheet"
            and metadata.get("base_dataset_id") == base_dataset.id
            and (
                metadata.get("workbook_identity")
                or metadata.get("workbook_name")
            )
            in {
                workbook_identity,
                legacy_workbook_identity,
            }
            and metadata.get("sheet_name") == sheet_name
        ):
            if not candidate.physical_table:
                candidate.physical_table = ensure_dataset_table(
                    db.get_bind(),
                    candidate,
                )
                candidate.partition_mode = (
                    "month"
                    if db.get_bind().dialect.name in {"mysql", "mariadb"}
                    else ""
                )
                db.commit()
                db.refresh(candidate)
            return candidate

    values = excel_sheet_dataset_values(
        base_dataset_id=base_dataset.id,
        base_dataset_name=base_dataset.name,
        workbook_name=workbook_name,
        workbook_identity=workbook_identity,
        sheet_name=sheet_name,
    )
    if dataset_name_conflict(db, values["display_name"]) is not None:
        workbook_suffix = Path(workbook_name).stem
        candidate = (
            f"{values['display_name']} ({workbook_suffix})"
        )[:120].strip()
        if dataset_name_conflict(db, candidate) is not None:
            candidate = (
                f"{candidate[:110]} {values['slug'][-8:]}"
            ).strip()
        values["display_name"] = candidate
    metadata = {
        "kind": "excel_sheet",
        "base_dataset_id": base_dataset.id,
        "base_dataset_name": base_dataset.name,
        "workbook_name": workbook_name,
        "workbook_identity": workbook_identity,
        "legacy_workbook_identity": legacy_workbook_identity,
        "sheet_name": sheet_name,
        "sheet_index": sheet_index,
        "sheet_row_count": sheet_row_count,
        "sheet_column_count": sheet_column_count,
    }
    try:
        return create_dataset_record(
            db,
            name=values["display_name"],
            description=(
                f"由 {workbook_name} 的工作表「{sheet_name}」自动拆分。"
                f"命名基准：{base_dataset.name}"
            ),
            data_type=base_dataset.data_type,
            upsert_keys=list(base_dataset.upsert_keys or []),
            source_metadata=metadata,
            slug=values["slug"],
            physical_table=values["physical_table"],
        )
    except (IntegrityError, ValueError):
        db.rollback()
        existing = db.scalar(select(Dataset).where(Dataset.slug == values["slug"]))
        if existing is None:
            raise
        return existing


def ensure_database_table_dataset(
    db: Session,
    *,
    base_dataset: Dataset,
    source_id: str,
    schema_name: str,
    table_name: str,
) -> Dataset:
    source_identity = (
        f"{source_id}\0{schema_name or ''}\0{table_name}"
    )
    for candidate in ordered_models(
        db,
        select(Dataset),
        model=Dataset,
        order_by=(Dataset.created_at.asc(),),
    ):
        metadata = candidate.source_metadata or {}
        if (
            metadata.get("kind") == "database_table"
            and metadata.get("base_dataset_id") == base_dataset.id
            and metadata.get("source_identity") == source_identity
        ):
            if not candidate.physical_table:
                candidate.physical_table = ensure_dataset_table(
                    db.get_bind(),
                    candidate,
                )
                db.commit()
                db.refresh(candidate)
            return candidate
    base_metadata = dict(base_dataset.source_metadata or {})
    if base_metadata.get("dataset_role") != "template":
        base_metadata["dataset_role"] = "template"
        base_dataset.source_metadata = base_metadata
        db.commit()
    digest = hashlib.sha256(source_identity.encode("utf-8")).hexdigest()[:10]
    qualified_name = (
        f"{schema_name}.{table_name}" if schema_name else table_name
    )
    safe_table = re.sub(r"[^a-zA-Z0-9_]+", "_", table_name).strip("_") or "table"
    physical_table = f"di_table_{safe_table[:40]}_{digest}"
    slug = f"{base_dataset.slug}-table-{digest}"
    try:
        return create_dataset_record(
            db,
            name=f"{base_dataset.name} / {qualified_name}"[:120],
            description=(
                f"由数据源 {source_id} 的表 {qualified_name} 自动映射。"
                f"命名模板：{base_dataset.name}"
            ),
            data_type=base_dataset.data_type,
            upsert_keys=list(base_dataset.upsert_keys or []),
            slug=slug,
            physical_table=physical_table,
            source_metadata={
                "kind": "database_table",
                "dataset_role": "source_table",
                "base_dataset_id": base_dataset.id,
                "base_dataset_name": base_dataset.name,
                "source_id": source_id,
                "source_identity": source_identity,
                "schema_name": schema_name,
                "table_name": table_name,
                "qualified_name": qualified_name,
            },
        )
    except (IntegrityError, ValueError):
        db.rollback()
        existing = db.scalar(select(Dataset).where(Dataset.slug == slug))
        if existing is None:
            raise
        return existing


def workbook_sheets(
    filename: str,
    content: bytes,
    *,
    inspection: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    inspection = inspection or inspect_file(filename, content)
    if inspection.get("file_type") != "excel":
        raise ValueError("当前文件不是 Excel 工作簿")
    return [
        dict(sheet)
        for sheet in inspection.get("sheets", [])
        if isinstance(sheet, dict)
    ]


@dataclass(frozen=True)
class ExcelSheetRun:
    dataset: Dataset
    run: IngestionRun
    duplicate: bool
    table: DatasetTable | None = None
    table_action: str = "reuse"
    table_match_reason: str = ""


def selected_workbook_sheets(
    filename: str,
    content: bytes,
    requested_names: list[str] | None = None,
    *,
    inspection: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    sheets = workbook_sheets(filename, content, inspection=inspection)
    if not requested_names:
        return sheets
    by_name = {
        str(sheet.get("name")): sheet
        for sheet in sheets
        if str(sheet.get("name") or "").strip()
    }
    missing = [
        name
        for name in requested_names
        if name and name not in by_name
    ]
    if missing:
        raise ValueError(
            "工作表不存在：" + "、".join(missing)
        )
    return [
        by_name[name]
        for name in dict.fromkeys(requested_names)
        if name and name in by_name
    ]


def excel_sheet_dedupe_fingerprint(
    content: bytes,
    *,
    sheet_name: str,
    columns: list[str],
    metadata: dict[str, Any],
) -> str:
    """Hash parsed worksheet content without workbook or sheet-name identity."""
    from openpyxl import load_workbook

    data_start_row = int(metadata.get("data_start_row") or 2)
    workbook = load_workbook(
        io.BytesIO(content),
        read_only=True,
        data_only=True,
    )
    digest = hashlib.sha256()
    try:
        worksheet = workbook[sheet_name]
        for row_number, values in enumerate(
            worksheet.iter_rows(values_only=True),
            start=1,
        ):
            if row_number < data_start_row:
                continue
            if not any(
                value is not None and str(value).strip()
                for value in values
            ):
                continue
            digest.update(
                json.dumps(
                    list(values),
                    ensure_ascii=False,
                    separators=(",", ":"),
                    default=str,
                ).encode("utf-8")
            )
            digest.update(b"\n")
    finally:
        workbook.close()
    parse_plan = dict(metadata.get("parse_plan") or {})
    parse_plan.pop("sheet_name", None)
    return ingestion_unit_fingerprint(
        {
            "columns": list(columns),
            "content_sha256": digest.hexdigest(),
        },
        parse_plans=parse_plan,
    )


def prepare_excel_sheet_runs(
    db: Session,
    *,
    base_dataset: Dataset,
    filename: str,
    content: bytes,
    template_code: str,
    batch_id: str = "",
    source_id: str | None,
    space_id: str,
    source_object: str = "",
    resource_key: str = "",
    member_key: str = "",
    sheet_names: list[str] | None = None,
    source_context: dict[str, Any] | None = None,
    inspection: dict[str, Any] | None = None,
    sheet_plans: dict[str, dict[str, Any]] | list[dict[str, Any]] | None = None,
    replace_source_object: bool = True,
    reuse_existing_source_tables: bool = False,
) -> list[ExcelSheetRun]:
    current_base = db.get(Dataset, base_dataset.id)
    if current_base is None:
        raise IngestionValidationError(404, "Excel Sheet 的父数据集不存在")
    validate_dataset_file_type(current_base, "excel")
    inspection = inspection or inspect_file(
        filename,
        content,
        sheet_plans=sheet_plans,
    )
    sheets = selected_workbook_sheets(
        filename,
        content,
        sheet_names,
        inspection=inspection,
    )
    if not sheets:
        raise ValueError("没有选择可入库的工作表")
    fingerprint = content_fingerprint(content)
    plans: list[ExcelSheetRun] = []
    shared_source_path = storage.save_bytes(
        "raw",
        f"excel-{fingerprint[:24]}",
        Path(filename).name,
        content,
        space_id=space_id,
    )
    batch = db.get(IngestionBatch, batch_id) if batch_id else None
    if batch is not None and batch.dataset_id != base_dataset.id:
        raise IngestionValidationError(400, "导入批次不属于当前数据集")
    reused_batch = batch is not None
    previous_batch_status = batch.status if batch is not None else ""
    previous_batch_completed_at = (
        batch.completed_at if batch is not None else None
    )
    if batch is None:
        batch = IngestionBatch(
            dataset_id=base_dataset.id,
            original_name=Path(filename).name,
            file_sha256=fingerprint,
            file_size=len(content),
            source="upload",
            resource_key=resource_key.strip()[:160],
            member_key=member_key.strip()[:160],
            raw_snapshot_path=shared_source_path,
            raw_snapshot_sha256=fingerprint,
            raw_snapshot_format="excel",
            status="queued",
        )
        db.add(batch)
        db.flush()
    else:
        batch.status = "queued"
        batch.completed_at = None
    workbook_sheet_count = len(
        workbook_sheets(filename, content, inspection=inspection)
    )
    base_metadata = dict(base_dataset.source_metadata or {})
    if base_metadata.get("dataset_role") != "container":
        base_metadata["dataset_role"] = "container"
        base_dataset.source_metadata = base_metadata
        db.commit()
    # Excel can arrive through both the direct upload route and the Agent batch
    # worker. Serialize duplicate detection and table matching on the dataset
    # row, including after the metadata commit above released an earlier lock.
    base_dataset = lock_dataset_for_write(db, base_dataset.id) or base_dataset
    legacy_workbook_identity = source_object or filename
    workbook_identity = (
        f"{source_id or ''}\0{legacy_workbook_identity}\0{filename}"
    )
    try:
        for sheet in sheets:
            sheet_name = str(sheet.get("name") or "")
            metadata = (
                sheet.get("metadata")
                if isinstance(sheet.get("metadata"), dict)
                else {}
            )
            parse_plan = SheetParsePlan.from_value(
                metadata.get("parse_plan")
                if isinstance(metadata.get("parse_plan"), dict)
                else None,
                sheet_name=sheet_name,
            )
            sheet_inspection = {
                **inspection,
                "columns": list(sheet.get("columns") or []),
                "rows": list(sheet.get("rows") or []),
                "metadata": metadata,
                "warnings": list(sheet.get("warnings") or []),
                "sheet_name": sheet_name,
                "header_mode": sheet.get("header_mode"),
                "header_row": sheet.get("header_row"),
                "data_start_row": sheet.get("data_start_row"),
                "sheet_title": sheet.get("sheet_title") or "",
                "preamble_text": list(sheet.get("preamble_text") or []),
                "header_candidates": list(
                    sheet.get("header_candidates") or []
                ),
                "recommended_header_row": sheet.get(
                    "recommended_header_row"
                ),
                "header_confidence": sheet.get("header_confidence"),
                "requires_header_confirmation": bool(
                    sheet.get("requires_header_confirmation")
                ),
                "parse_plan": sheet.get("parse_plan"),
            }
            dataset = base_dataset
            sheet_fingerprint = excel_sheet_dedupe_fingerprint(
                content,
                sheet_name=sheet_name,
                columns=list(sheet.get("columns") or []),
                metadata=metadata,
            )
            duplicate = find_duplicate_ingestion_run(
                db,
                dataset_id=dataset.id,
                fingerprint=fingerprint,
                template_code=template_code,
                dedupe_fingerprint=sheet_fingerprint,
                source_id=source_id,
                source_object=source_object or filename,
            )
            if duplicate is not None:
                existing_table = (
                    db.get(DatasetTable, duplicate.table_id)
                    if duplicate.table_id
                    else None
                )
                if existing_table is None:
                    existing_table, _, _ = match_or_create_dataset_table(
                        db,
                        dataset=dataset,
                        inspection=sheet_inspection,
                        filename=filename,
                        template_code=template_code,
                        source_object=source_object or filename,
                        source_id=source_id,
                        sheet_name=sheet_name,
                        ambiguous_policy="first",
                        reuse_existing_source=reuse_existing_source_tables,
                    )
                plans.append(
                    ExcelSheetRun(
                        dataset=dataset,
                        run=duplicate,
                        duplicate=True,
                        table=existing_table,
                        table_action="skip",
                        table_match_reason="同一数据集、管线和 Sheet 内容完全重复",
                    )
                )
                continue
            table, table_action, table_reason = match_or_create_dataset_table(
                db,
                dataset=dataset,
                inspection=sheet_inspection,
                filename=filename,
                template_code=template_code,
                source_object=source_object or filename,
                source_id=source_id,
                sheet_name=sheet_name,
                ambiguous_policy="first",
                reuse_existing_source=reuse_existing_source_tables,
            )
            sheet_metadata = dict(table.source_metadata or {})
            sheet_metadata.update(
                {
                    "workbook_identity": workbook_identity,
                    "sheet_name": sheet_name,
                    "sheet_index": int(sheet.get("index") or 0),
                    "sheet_row_count": int(metadata.get("row_count") or 0),
                    "sheet_column_count": int(metadata.get("column_count") or 0),
                    "sheet_title": metadata.get("sheet_title") or "",
                    "preamble_text": metadata.get("preamble_text") or [],
                    "header_mode": parse_plan.header_mode,
                    "header_row": parse_plan.header_row,
                    "data_start_row": parse_plan.data_start_row,
                    "parse_plan": parse_plan.as_dict(),
                }
            )
            table.source_metadata = sheet_metadata
            dataset = lock_dataset_for_write(db, dataset.id) or dataset
            dedupe_fingerprint = sheet_fingerprint
            context = {
                **(source_context or {}),
                "sheet_mode": "table",
                "replace_source_object": bool(replace_source_object),
                "table_id": table.id,
                "table_name": table.display_name,
                "table_action": table_action,
                "table_match_reason": table_reason,
                "sheet_name": sheet_name,
                "sheet_index": int(sheet.get("index") or 0),
                "sheet_names": [sheet_name],
                "workbook_name": filename,
                "base_dataset_id": base_dataset.id,
                "workbook_sheet_count": workbook_sheet_count,
                "header_mode": parse_plan.header_mode,
                "header_row": parse_plan.header_row,
                "data_start_row": parse_plan.data_start_row,
                "sheet_title": metadata.get("sheet_title") or "",
                "preamble_text": metadata.get("preamble_text") or [],
                "parse_plan": parse_plan.as_dict(),
                "sheet_plans": {
                    sheet_name: parse_plan.as_dict(),
                },
            }
            run = create_ingestion_run(
                db,
                filename=filename,
                content=content,
                dataset_id=dataset.id,
                table_id=table.id,
                batch_id=batch.id,
                template_code=template_code,
                source_id=source_id,
                space_id=space_id,
                source_object=source_object or filename,
                resource_key=resource_key,
                member_key=(
                    f"{member_key}/{sheet_name}" if member_key else ""
                ),
                source_context=context,
                inspection_override=sheet_inspection,
                source_path_override=shared_source_path,
                dedupe_fingerprint=dedupe_fingerprint,
            )
            plans.append(
                ExcelSheetRun(
                    dataset=dataset,
                    run=run,
                    duplicate=False,
                    table=table,
                    table_action=table_action,
                    table_match_reason=table_reason,
                )
            )
    except Exception as error:
        for plan in plans:
            if plan.duplicate or plan.run.status != "queued":
                continue
            plan.run.status = "failed"
            plan.run.finished_at = plan.run.started_at or plan.run.created_at
            plan.run.error_message = f"拆分工作表时中止：{type(error).__name__}: {error}"[
                :4000
            ]
            plan.run.error_count = max(1, plan.run.error_count)
        db.commit()
        raise
    if plans and all(plan.duplicate for plan in plans):
        if reused_batch:
            batch.status = previous_batch_status
            batch.completed_at = previous_batch_completed_at
        else:
            batch.status = "duplicate_skipped"
            batch.completed_at = utc_now()
        db.commit()
    return plans
