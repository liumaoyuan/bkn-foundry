from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from .dataset_naming import dataset_slug, excel_sheet_dataset_values
from .file_inspector import inspect_file
from .ingestion_service import (
    content_fingerprint,
    create_ingestion_run,
    find_duplicate_ingestion_run,
)
from .models import Dataset, IngestionRun
from .record_storage import (
    drop_dedicated_table,
    ensure_dataset_table,
    lock_dataset_for_write,
)
from .storage import storage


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
    logical_slug = slug.strip() or dataset_slug(normalized_name)
    if db.scalar(select(Dataset.id).where(Dataset.slug == logical_slug)):
        raise ValueError("同名数据集已存在")
    dataset = Dataset(
        id=uuid4().hex,
        name=normalized_name[:120],
        slug=logical_slug,
        description=description,
        data_type=data_type,
        target_table=(logical_slug.replace("-", "_"))[:120],
        storage_mode="dedicated",
        upsert_keys=list(upsert_keys or []),
        source_metadata=dict(source_metadata or {}),
        physical_table=physical_table,
    )
    table_created = False
    try:
        dataset.physical_table = ensure_dataset_table(db.get_bind(), dataset)
        table_created = True
        dataset.partition_mode = (
            "month"
            if db.get_bind().dialect.name in {"mysql", "mariadb"}
            else ""
        )
        db.add(dataset)
        db.commit()
        db.refresh(dataset)
        return dataset
    except Exception:
        db.rollback()
        if table_created:
            try:
                drop_dedicated_table(db.get_bind(), dataset.physical_table)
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
    for candidate in db.scalars(select(Dataset).order_by(Dataset.created_at.asc())):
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


def selected_workbook_sheets(
    filename: str,
    content: bytes,
    requested_names: list[str] | None = None,
    *,
    inspection: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    sheets = workbook_sheets(filename, content, inspection=inspection)
    if not requested_names:
        return [
            sheet
            for sheet in sheets
            if str(sheet.get("state") or "visible") == "visible"
        ]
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


def prepare_excel_sheet_runs(
    db: Session,
    *,
    base_dataset: Dataset,
    filename: str,
    content: bytes,
    template_code: str,
    source_id: str | None,
    space_id: str,
    source_object: str = "",
    sheet_names: list[str] | None = None,
    source_context: dict[str, Any] | None = None,
    inspection: dict[str, Any] | None = None,
) -> list[ExcelSheetRun]:
    inspection = inspection or inspect_file(filename, content)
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
    shared_source_path = ""
    workbook_sheet_count = len(
        workbook_sheets(filename, content, inspection=inspection)
    )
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
            dataset = ensure_excel_sheet_dataset(
                db,
                base_dataset=base_dataset,
                workbook_name=filename,
                workbook_identity=workbook_identity,
                legacy_workbook_identity=legacy_workbook_identity,
                sheet_name=sheet_name,
                sheet_index=int(sheet.get("index") or 0),
                sheet_row_count=int(metadata.get("row_count") or 0),
                sheet_column_count=int(metadata.get("column_count") or 0),
            )
            dataset = lock_dataset_for_write(db, dataset.id) or dataset
            duplicate = find_duplicate_ingestion_run(
                db,
                dataset_id=dataset.id,
                fingerprint=fingerprint,
            )
            if duplicate is not None:
                plans.append(
                    ExcelSheetRun(
                        dataset=dataset,
                        run=duplicate,
                        duplicate=True,
                    )
                )
                continue
            context = {
                **(source_context or {}),
                "sheet_mode": "split",
                "sheet_name": sheet_name,
                "sheet_index": int(sheet.get("index") or 0),
                "sheet_names": [sheet_name],
                "workbook_name": filename,
                "base_dataset_id": base_dataset.id,
                "workbook_sheet_count": workbook_sheet_count,
            }
            if not shared_source_path:
                shared_source_path = storage.save_bytes(
                    "raw",
                    f"excel-{fingerprint[:24]}",
                    Path(filename).name,
                    content,
                    space_id=space_id,
                )
            run = create_ingestion_run(
                db,
                filename=filename,
                content=content,
                dataset_id=dataset.id,
                template_code=template_code,
                source_id=source_id,
                space_id=space_id,
                source_object=source_object or f"{filename} / {sheet_name}",
                source_context=context,
            inspection_override=inspection,
                source_path_override=shared_source_path,
            )
            plans.append(
                ExcelSheetRun(
                    dataset=dataset,
                    run=run,
                    duplicate=False,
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
    return plans
