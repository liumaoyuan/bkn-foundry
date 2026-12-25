from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any
import unicodedata

from sqlalchemy import and_, func, or_, select
from sqlalchemy.orm import Session

from .database import load_pipeline_template
from .file_inspector import (
    MULTI_SHEET_INFORMATIONAL_WARNING,
    inspect_file,
)
from .models import (
    Dataset,
    DatasetRecord,
    DatasetTable,
    IngestionBatch,
    IngestionRun,
    StageRun,
    utc_now,
)
from .pipeline_compatibility import (
    dataset_type_supports_pipeline,
    pipeline_target_dataset_types,
)
from .query_safety import ordered_models
from .record_storage import lock_dataset_for_write
from .storage import storage


DATASET_TYPE_BY_FILE_TYPE = {
    "csv": "tabular",
    "excel": "tabular",
    "structured": "tabular",
    "pdf": "document",
    "document": "document",
    "txt": "document",
    "image": "media",
    "video": "media",
}
DATASET_TYPE_LABELS = {
    "mixed": "混合数据",
    "tabular": "结构化数据",
    "document": "文档数据",
    "media": "媒体资产",
    "ocr": "OCR 识别数据",
}


def content_fingerprint(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def version_group_key(run: IngestionRun) -> tuple[str, ...]:
    if (
        run.table_id
        and run.batch_id
        and run.status == "success"
        and int(run.version_number or 0) > 0
    ):
        return (
            "batch",
            run.dataset_id,
            run.table_id,
            run.batch_id,
            str(int(run.version_number or 0)),
        )
    return ("run", run.id)


def resolve_version_group_current_flags(
    db: Session,
    runs: list[IngestionRun],
) -> dict[str, bool]:
    """Return display-time current flags grouped by table operation version."""

    group_keys = {
        version_group_key(run)
        for run in runs
        if version_group_key(run)[0] == "batch"
    }
    current_keys = {
        version_group_key(run)
        for run in runs
        if version_group_key(run)[0] == "batch" and run.is_current
    }
    missing_keys = group_keys - current_keys
    dataset_ids = sorted({key[1] for key in missing_keys})
    if dataset_ids:
        current_rows = db.execute(
            select(
                IngestionRun.dataset_id,
                IngestionRun.table_id,
                IngestionRun.batch_id,
                IngestionRun.version_number,
            ).where(
                IngestionRun.dataset_id.in_(dataset_ids),
                IngestionRun.table_id.is_not(None),
                IngestionRun.batch_id.is_not(None),
                IngestionRun.status == "success",
                IngestionRun.version_number > 0,
                IngestionRun.is_current.is_(True),
            )
        ).all()
        current_keys.update(
            (
                "batch",
                str(dataset_id),
                str(table_id),
                str(batch_id),
                str(int(version_number or 0)),
            )
            for dataset_id, table_id, batch_id, version_number in current_rows
        )
    return {
        run.id: (
            key in current_keys
            if key[0] == "batch"
            else bool(run.is_current)
        )
        for run in runs
        for key in (version_group_key(run),)
    }


def ingestion_dedupe_fingerprint(
    content: bytes,
    *,
    parse_plans: list[dict[str, Any]] | dict[str, Any] | None = None,
    source_identity: str = "",
    content_sha256: str = "",
) -> str:
    """Return the dataset/pipeline content identity for one file unit."""
    del source_identity
    normalized_plans: list[dict[str, Any]] = []
    if isinstance(parse_plans, dict):
        normalized_plans = [parse_plans]
    elif isinstance(parse_plans, list):
        normalized_plans = [item for item in parse_plans if isinstance(item, dict)]
    normalized_plans.sort(
        key=lambda item: json.dumps(
            item,
            ensure_ascii=False,
            sort_keys=True,
            default=str,
        )
    )
    payload = {
        "content_sha256": content_sha256.strip() or content_fingerprint(content),
        "parse_plans": normalized_plans,
    }
    return hashlib.sha256(
        json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        ).encode("utf-8")
    ).hexdigest()


def ingestion_unit_fingerprint(
    unit_content: Any,
    *,
    parse_plans: list[dict[str, Any]] | dict[str, Any] | None = None,
) -> str:
    """Return a content-only fingerprint for an Excel sheet or other logical unit."""
    normalized_plans: list[dict[str, Any]] = []
    if isinstance(parse_plans, dict):
        normalized_plans = [parse_plans]
    elif isinstance(parse_plans, list):
        normalized_plans = [
            item for item in parse_plans if isinstance(item, dict)
        ]
    normalized_plans.sort(
        key=lambda item: json.dumps(
            item,
            ensure_ascii=False,
            sort_keys=True,
            default=str,
        )
    )
    payload = {
        "unit_content": unit_content,
        "parse_plans": normalized_plans,
    }
    return hashlib.sha256(
        json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        ).encode("utf-8")
    ).hexdigest()


def media_validation_failed(
    *,
    data_type: str,
    payload: dict[str, Any],
) -> bool:
    if data_type not in {"image", "video"}:
        return False
    metadata = (
        payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
    )
    status = (
        str(metadata.get("validation_status") or payload.get("validation_status") or "")
        .strip()
        .lower()
    )
    return status in {"failed", "invalid"}


def find_duplicate_ingestion_run(
    db: Session,
    *,
    dataset_id: str,
    fingerprint: str,
    table_id: str | None = None,
    template_code: str = "",
    source_id: str | None = None,
    source_object: str | None = None,
    dedupe_fingerprint: str | None = None,
) -> IngestionRun | None:
    # Dedupe is defined by dataset + pipeline + parsed unit content. A table is
    # chosen only after this check, so table_id cannot participate in the key.
    del table_id, source_id, source_object
    effective_fingerprint = (dedupe_fingerprint or fingerprint).strip()
    if not effective_fingerprint:
        return None
    normalized_fingerprint = fingerprint.strip()
    if dedupe_fingerprint:
        fingerprint_match = IngestionRun.dedupe_fingerprint == effective_fingerprint
    elif normalized_fingerprint:
        fingerprint_match = IngestionRun.fingerprint == normalized_fingerprint
    if dedupe_fingerprint and normalized_fingerprint:
        fingerprint_match = or_(
            fingerprint_match,
            and_(
                IngestionRun.fingerprint == normalized_fingerprint,
                IngestionRun.dedupe_fingerprint == IngestionRun.fingerprint,
            ),
        )
    statement = (
        select(IngestionRun)
        .outerjoin(
            DatasetTable,
            DatasetTable.id == IngestionRun.table_id,
        )
        .where(
            IngestionRun.dataset_id == dataset_id,
            fingerprint_match,
            IngestionRun.status.in_(["queued", "running", "success"]),
            IngestionRun.operation_type == "ingest",
            or_(
                IngestionRun.table_id.is_(None),
                IngestionRun.table_id == "",
                or_(
                    DatasetTable.lifecycle_status == "active",
                    DatasetTable.lifecycle_status == "",
                    DatasetTable.lifecycle_status.is_(None),
                ),
            ),
        )
    )
    if template_code:
        statement = statement.where(
            IngestionRun.template_code == template_code
        )
    rows = ordered_models(
        db,
        statement,
        model=IngestionRun,
        order_by=(
            IngestionRun.created_at.desc(),
            IngestionRun.id.desc(),
        ),
        limit=1,
    )
    return rows[0] if rows else None


def activate_dataset_version(
    db: Session,
    run: IngestionRun,
    *,
    content_changed: bool = True,
) -> IngestionRun:
    table = (
        db.scalar(
            select(DatasetTable)
            .where(DatasetTable.id == run.table_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if run.table_id
        else None
    )
    # Sessions disable autoflush. Persist counts and status fields prepared by
    # the caller before locking and refreshing the dataset row.
    db.flush()
    dataset = db.scalar(
        select(Dataset)
        .where(Dataset.id == run.dataset_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if dataset is None:
        return run
    resource_key = run.resource_key.strip() or f"run:{run.id}"
    member_key = run.member_key.strip() or dataset_file_member_key(run.original_name)
    run.resource_key = resource_key
    run.member_key = member_key
    if not content_changed:
        run.version_number = 0
        run.dataset_version_number = 0
        run.is_current = False
        run.activated_at = None
        return run
    if run.is_current and run.version_number > 0:
        dataset.current_run_id = run.id
        return run
    # Table versions increase for every actual change to that table. Dataset
    # versions increase once per operation batch, regardless of how many
    # tables or Sheet runs belong to the same batch.
    batch_table_version = (
        int(
            db.scalar(
                select(IngestionRun.version_number)
                .where(
                    IngestionRun.dataset_id == run.dataset_id,
                    IngestionRun.table_id == table.id,
                    IngestionRun.batch_id == run.batch_id,
                    IngestionRun.version_number > 0,
                    IngestionRun.id != run.id,
                )
                .order_by(
                    IngestionRun.version_number.desc(),
                    IngestionRun.created_at.desc(),
                )
                .limit(1)
                .with_for_update()
            )
            or 0
        )
        if table is not None and run.batch_id
        else 0
    )
    next_table_version = batch_table_version or (
        int(
            db.scalar(
                select(func.max(IngestionRun.version_number)).where(
                    IngestionRun.dataset_id == run.dataset_id,
                    IngestionRun.table_id == table.id,
                    IngestionRun.version_number > 0,
                )
            )
            or 0
        )
        + 1
        if table is not None
        else int(run.version_number or 0)
    )
    if table is not None:
        if batch_table_version <= 0:
            next_table_version = max(
                next_table_version,
                int(table.current_version_number or 0) + 1,
            )
        db.query(IngestionRun).filter(
            IngestionRun.table_id == table.id,
            IngestionRun.is_current.is_(True),
            IngestionRun.id != run.id,
        ).update(
            {IngestionRun.is_current: False},
            synchronize_session="fetch",
        )
    else:
        db.query(IngestionRun).filter(
            IngestionRun.dataset_id == run.dataset_id,
            IngestionRun.table_id.is_(None),
            IngestionRun.is_current.is_(True),
            IngestionRun.id != run.id,
        ).update(
            {IngestionRun.is_current: False},
            synchronize_session="fetch",
        )
    batch_dataset_version = (
        int(
            db.scalar(
                select(IngestionRun.dataset_version_number)
                .where(
                    IngestionRun.dataset_id == run.dataset_id,
                    IngestionRun.batch_id == run.batch_id,
                    IngestionRun.dataset_version_number > 0,
                    IngestionRun.id != run.id,
                )
                .order_by(
                    IngestionRun.dataset_version_number.desc(),
                    IngestionRun.created_at.desc(),
                )
                .limit(1)
                .with_for_update()
            )
            or 0
        )
        if run.batch_id
        else 0
    )
    next_dataset_version = batch_dataset_version or (
        int(
            db.scalar(
                select(func.max(IngestionRun.dataset_version_number)).where(
                    IngestionRun.dataset_id == run.dataset_id,
                    IngestionRun.dataset_version_number > 0,
                    IngestionRun.id != run.id,
                )
            )
            or int(dataset.current_version_number or 0)
            or 0
        )
        + 1
    )
    run.version_number = next_table_version
    run.dataset_version_number = next_dataset_version
    run.is_current = True
    run.activated_at = utc_now()
    if table is not None:
        table.current_run_id = run.id
        table.current_version_number = next_table_version
        table.table_revision = max(
            int(table.table_revision or 0) + 1,
            next_table_version,
        )
        table.record_count = (
            int(
                db.scalar(
                    select(func.count(DatasetRecord.id)).where(
                        DatasetRecord.table_id == table.id,
                        DatasetRecord.is_deleted.is_(False),
                    )
                )
                or 0
            )
            if not table.physical_table
            else table.record_count
        )
    dataset.current_run_id = run.id
    dataset.current_version_number = max(
        int(dataset.current_version_number or 0),
        next_dataset_version,
    )
    return run


def dataset_file_member_key(filename: str) -> str:
    return (
        unicodedata.normalize("NFKC", Path(filename or "unnamed").name)
        .strip()
        .casefold()
    )


def automatic_ingestion_identity(
    db: Session,
    *,
    dataset_id: str,
    table_id: str,
    file_sha256: str,
    source_id: str | None = None,
    source_object: str = "",
    filename: str = "",
    sheet_name: str = "",
    explicit_resource_key: str = "",
    explicit_member_key: str = "",
) -> tuple[str, str]:
    """Generate stable version-chain identities without exposing them in the UI."""
    if explicit_resource_key.strip() and explicit_member_key.strip():
        return (
            explicit_resource_key.strip()[:160],
            explicit_member_key.strip()[:160],
        )
    same_content_rows = ordered_models(
        db,
        select(IngestionRun).where(
            IngestionRun.dataset_id == dataset_id,
            IngestionRun.table_id == table_id,
            IngestionRun.fingerprint == file_sha256,
            IngestionRun.status == "success",
            IngestionRun.resource_key.not_like("run:%"),
        ),
        model=IngestionRun,
        order_by=(
            IngestionRun.created_at.desc(),
            IngestionRun.id.desc(),
        ),
        limit=1,
    )
    same_content = same_content_rows[0] if same_content_rows else None
    normalized_source = (
        str(source_object or "").strip()
        or str(filename or "").strip()
        or "source"
    )
    normalized_sheet = " ".join(str(sheet_name or "").split())
    computed_resource = "auto:" + hashlib.sha256(
        (
            f"{dataset_id}\0{table_id}\0{source_id or ''}\0"
            f"{normalized_source if not normalized_sheet else str(filename or normalized_source)}"
        ).encode("utf-8")
    ).hexdigest()[:40]
    computed_member = (
        f"sheet:{normalized_sheet.casefold()}"
        if normalized_sheet
        else dataset_file_member_key(filename or normalized_source)
    )
    resource_key = (
        explicit_resource_key.strip()[:160]
        or (
            same_content.resource_key
            if same_content is not None and same_content.resource_key
            else computed_resource
        )
        or computed_resource
    )
    member_key = (
        explicit_member_key.strip()[:160]
        or (
            same_content.member_key
            if same_content is not None and same_content.member_key
            else computed_member
        )
        or computed_member
    )
    return resource_key, member_key


def refresh_ingestion_batch_status(
    db: Session,
    batch_id: str | None,
) -> IngestionBatch | None:
    if not batch_id:
        return None
    batch = db.get(IngestionBatch, batch_id)
    if batch is None:
        return None
    runs = list(
        db.scalars(
            select(IngestionRun).where(IngestionRun.batch_id == batch.id)
        ).all()
    )
    statuses = {run.status for run in runs}
    if not runs or statuses.intersection({"queued", "running"}):
        batch.status = "running" if statuses.intersection({"running"}) else "queued"
        batch.completed_at = None
    elif statuses == {"success"}:
        batch.status = "success"
        batch.completed_at = utc_now()
    elif statuses == {"cancelled"}:
        batch.status = "cancelled"
        batch.completed_at = utc_now()
    elif statuses.intersection({"success"}):
        batch.status = "partial_success"
        batch.completed_at = utc_now()
    else:
        batch.status = "failed"
        batch.completed_at = utc_now()
    return batch


def backfill_dataset_versions(db: Session) -> int:
    changed = 0
    datasets = list(db.scalars(select(Dataset)).all())
    for dataset in datasets:
        runs = ordered_models(
            db,
            select(IngestionRun).where(IngestionRun.dataset_id == dataset.id),
            model=IngestionRun,
            order_by=(
                IngestionRun.created_at.asc(),
                IngestionRun.id.asc(),
            ),
        )
        successful = [
            item
            for item in runs
            if item.status == "success"
            and (
                int(item.inserted_count or 0)
                + int(item.updated_count or 0)
                + int(item.deleted_count or 0)
                > 0
                or int(item.version_number or 0) > 0
                or int(item.dataset_version_number or 0) > 0
            )
        ]
        ordered = sorted(
            successful,
            key=lambda item: (
                item.finished_at or item.created_at,
                item.id,
            ),
        )
        for run in ordered:
            resource_key = run.resource_key.strip() or f"run:{run.id}"
            member_key = run.member_key.strip() or dataset_file_member_key(
                run.original_name
            )
            if run.resource_key != resource_key:
                run.resource_key = resource_key
                changed += 1
            if run.member_key != member_key:
                run.member_key = member_key
                changed += 1

        table_runs: dict[str, list[IngestionRun]] = {}
        for run in ordered:
            if run.table_id:
                table_runs.setdefault(run.table_id, []).append(run)
        current_by_table: dict[str, IngestionRun] = {}
        for table_id, runs_for_table in table_runs.items():
            # Runs created by the table-version model already carry a stable
            # version number. Preserve it across restarts; only assign versions
            # to legacy/no-number runs. Legacy datasets are rebuilt in order.
            new_table_model = any(
                int(item.dataset_version_number or 0) > 0
                for item in runs_for_table
            )
            cursor = max(
                (
                    int(item.version_number or 0)
                    for item in runs_for_table
                    if int(item.version_number or 0) > 0
                ),
                default=0,
            )
            for index, run in enumerate(runs_for_table, start=1):
                expected = int(run.version_number or 0)
                if not new_table_model:
                    expected = index
                elif expected <= 0:
                    cursor += 1
                    expected = cursor
                else:
                    cursor = max(cursor, expected)
                if int(run.version_number or 0) != expected:
                    run.version_number = expected
                    changed += 1
            current_by_table[table_id] = max(
                runs_for_table,
                key=lambda item: (
                    int(item.version_number or 0),
                    item.finished_at or item.created_at,
                    item.id,
                ),
            )

        existing_batch_versions: dict[str, int] = {}
        new_dataset_model = any(
            int(item.dataset_version_number or 0) > 0
            for item in successful
        )
        if new_dataset_model:
            for run in ordered:
                batch_key = str(run.batch_id or f"run:{run.id}")
                existing = int(run.dataset_version_number or 0)
                if existing > 0 and batch_key not in existing_batch_versions:
                    existing_batch_versions[batch_key] = existing
        dataset_cursor = max(
            existing_batch_versions.values(),
            default=0,
        )
        for run in ordered:
            batch_key = str(run.batch_id or f"run:{run.id}")
            if batch_key not in existing_batch_versions:
                dataset_cursor += 1
                existing_batch_versions[batch_key] = dataset_cursor
            expected_dataset_version = existing_batch_versions[batch_key]
            if int(run.dataset_version_number or 0) != expected_dataset_version:
                run.dataset_version_number = expected_dataset_version
                changed += 1

        current = (
            max(
                successful,
                key=lambda item: (
                    int(item.dataset_version_number or 0),
                    item.finished_at or item.created_at,
                    item.id,
                ),
            )
            if successful
            else None
        )
        current_table_run_ids = {
            run.id for run in current_by_table.values()
        }
        success_ids = {run.id for run in successful}
        for run in runs:
            expected = run.id in success_ids and (
                run.id in current_table_run_ids
                or (not run.table_id and current is not None and run.id == current.id)
            )
            if bool(run.is_current) != bool(expected):
                run.is_current = bool(expected)
                changed += 1
        if current_by_table:
            tables = list(
                db.scalars(
                    select(DatasetTable).where(
                        DatasetTable.id.in_(current_by_table)
                    )
                ).all()
            )
            for table in tables:
                current_table = current_by_table.get(table.id)
                if current_table is None:
                    continue
                expected_version = int(current_table.version_number or 0)
                if table.current_run_id != current_table.id:
                    table.current_run_id = current_table.id
                    changed += 1
                if int(table.current_version_number or 0) != expected_version:
                    table.current_version_number = expected_version
                    changed += 1
                expected_revision = max(
                    int(table.table_revision or 0),
                    expected_version,
                )
                if int(table.table_revision or 0) != expected_revision:
                    table.table_revision = expected_revision
                    changed += 1
        expected_current_run_id = current.id if current is not None else ""
        if dataset.current_run_id != expected_current_run_id:
            dataset.current_run_id = expected_current_run_id
            changed += 1
        expected_dataset_version = (
            int(current.dataset_version_number or 0)
            if current is not None
            else 0
        )
        if int(dataset.current_version_number or 0) != expected_dataset_version:
            dataset.current_version_number = expected_dataset_version
            changed += 1
    if changed:
        db.commit()
    return changed


def repair_excel_sheet_informational_warnings(db: Session) -> int:
    """Remove workbook-wide multi-sheet notices from per-sheet run warnings."""
    changed = 0
    runs = list(
        db.scalars(
            select(IngestionRun).where(IngestionRun.file_type == "excel")
        ).all()
    )
    for run in runs:
        context = (
            dict(run.source_context or {})
            if isinstance(run.source_context, dict)
            else {}
        )
        selected_names = context.get("sheet_names")
        selected_sheet = str(context.get("sheet_name") or "").strip()
        if (
            not selected_sheet
            and isinstance(selected_names, list)
            and len(selected_names) == 1
        ):
            selected_sheet = str(selected_names[0] or "").strip()
        if not selected_sheet:
            continue
        quality = (
            dict(run.quality_metadata or {})
            if isinstance(run.quality_metadata, dict)
            else {}
        )
        raw_warnings = quality.get("warnings")
        if not isinstance(raw_warnings, list):
            continue
        remaining = [
            warning
            for warning in raw_warnings
            if warning != MULTI_SHEET_INFORMATIONAL_WARNING
        ]
        if len(remaining) == len(raw_warnings):
            continue
        quality["warnings"] = remaining
        cleaning = (
            quality.get("cleaning")
            if isinstance(quality.get("cleaning"), dict)
            else {}
        )
        if (
            not remaining
            and run.extraction_status == "warning"
            and int(cleaning.get("rejected_count") or 0) == 0
        ):
            run.extraction_status = "success"
            quality["extraction_status"] = "success"
        run.quality_metadata = quality

        validate_stage = db.scalar(
            select(StageRun).where(
                StageRun.run_id == run.id,
                StageRun.stage_key == "validate",
            )
        )
        if validate_stage is not None:
            summary = (
                dict(validate_stage.summary or {})
                if isinstance(validate_stage.summary, dict)
                else {}
            )
            stage_warnings = summary.get("warnings")
            if isinstance(stage_warnings, list):
                stage_remaining = [
                    warning
                    for warning in stage_warnings
                    if warning != MULTI_SHEET_INFORMATIONAL_WARNING
                ]
                if len(stage_remaining) != len(stage_warnings):
                    summary["warnings"] = stage_remaining
                    validate_stage.summary = summary
                if (
                    validate_stage.status == "warning"
                    and not stage_remaining
                ):
                    validate_stage.status = "success"
                    validate_stage.warning_count = 0
                    validate_stage.logs = [
                        "文件格式与内容校验通过。"
                    ]
                    validate_stage.error_message = ""
                else:
                    current_logs = list(validate_stage.logs or [])
                    filtered_logs = [
                        log
                        for log in current_logs
                        if log != MULTI_SHEET_INFORMATIONAL_WARNING
                    ]
                    if filtered_logs != current_logs:
                        validate_stage.logs = filtered_logs
        changed += 1
    if changed:
        db.commit()
    return changed


class IngestionValidationError(RuntimeError):
    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code


def required_dataset_type(file_type: str) -> str:
    return DATASET_TYPE_BY_FILE_TYPE.get(file_type, "mixed")


def dataset_type_is_compatible(
    dataset: Dataset,
    file_type: str,
    template_code: str = "",
) -> bool:
    if dataset.data_type in {"", "mixed"}:
        return True
    if dataset.data_type == "ocr":
        return file_type in {"image", "pdf"} and template_code in {
            "",
            "ocr_standard",
        }
    return dataset.data_type == required_dataset_type(file_type)


def validate_dataset_file_type(
    dataset: Dataset,
    file_type: str,
    template_code: str = "",
) -> None:
    if dataset_type_is_compatible(dataset, file_type, template_code):
        return
    if dataset.data_type == "ocr":
        raise IngestionValidationError(
            400,
            f"目标数据集“{dataset.name}”的类型为"
            "OCR 识别数据，只能使用 OCR 识别入库管线处理图片或扫描 PDF；"
            "请改用混合数据集或选择 OCR 识别入库管线。",
        )
    required = required_dataset_type(file_type)
    raise IngestionValidationError(
        400,
        f"目标数据集“{dataset.name}”的类型为"
        f"{DATASET_TYPE_LABELS.get(dataset.data_type, dataset.data_type)}，"
        f"不能接收 {file_type} 数据；请改用"
        f"{DATASET_TYPE_LABELS.get(required, required)}数据集或 mixed 数据集。",
    )


def validate_pipeline_dataset_type(
    dataset: Dataset,
    template_code: str,
    template_name: str,
) -> None:
    if dataset_type_supports_pipeline(dataset.data_type, template_code):
        return
    target_types = {
        "tabular": "结构化数据",
        "document": "文档数据",
        "media": "媒体资产",
        "ocr": "OCR 识别数据",
    }
    target_labels = []

    for item in pipeline_target_dataset_types(template_code):
        target_labels.append(target_types.get(item, item))
    allowed = "、".join(target_labels) if target_labels else "兼容类型"
    raise IngestionValidationError(
        409,
        f"入库管线“{template_name}”只能写入{allowed}或 mixed 数据集；"
        f"当前目标数据集“{dataset.name}”的类型为"
        f"{DATASET_TYPE_LABELS.get(dataset.data_type, dataset.data_type)}。"
        "请更换兼容管线或目标数据集。",
    )


def create_ingestion_run(
    db: Session,
    *,
    filename: str,
    content: bytes,
    dataset_id: str,
    table_id: str = "",
    batch_id: str = "",
    template_code: str,
    source_id: str | None = None,
    space_id: str = "default",
    source_object: str = "",
    resource_key: str = "",
    member_key: str = "",
    source_context: dict[str, Any] | None = None,
    inspection_override: dict[str, Any] | None = None,
    source_path_override: str = "",
    dedupe_fingerprint: str = "",
    content_sha256: str = "",
    file_size_override: int = 0,
    structured_profile_id: str = "",
    structured_profile_version: int = 0,
    schema_snapshot: dict[str, Any] | None = None,
) -> IngestionRun:
    dataset = lock_dataset_for_write(db, dataset_id)
    if dataset is None:
        raise IngestionValidationError(404, "目标数据集不存在")
    if not content and not source_path_override.strip():
        raise IngestionValidationError(400, "上传文件为空")
    if inspection_override is not None:
        inspection = inspection_override
    else:
        try:
            inspection = inspect_file(filename, content)
        except Exception as error:
            raise IngestionValidationError(
                422,
                f"文件无法识别：{type(error).__name__}: {error}",
            ) from error

    validate_dataset_file_type(
        dataset,
        str(inspection["file_type"]),
        template_code,
    )
    template = load_pipeline_template(template_code, enabled_only=True)
    if template is None:
        raise IngestionValidationError(404, "入库管线不存在或已停用")
    validate_pipeline_dataset_type(dataset, template_code, template.name)
    if inspection["file_type"] not in template.supported_types:
        labels = {
            "csv": "CSV",
            "excel": "Excel",
            "structured": "JSON/XML/YAML/TSV",
            "txt": "TXT/MD",
            "pdf": "PDF",
            "document": "DOCX",
            "image": "图片",
            "video": "视频",
        }
        supported = "、".join(
            labels.get(item, item) for item in template.supported_types
        )
        raise IngestionValidationError(
            400,
            f"{inspection['file_type']} 文件不能使用 {template.name}，"
            f"请选择 {supported} 支持的管线",
        )

    safe_filename = Path(filename).name
    fingerprint = content_sha256.strip() or content_fingerprint(content)
    effective_file_size = max(
        len(content),
        int(file_size_override or 0),
    )
    target_table: DatasetTable | None = None
    if template_code == "report_graph_standard":
        target_table = None
    elif table_id:
        from .dataset_table_service import resolve_dataset_table

        target_table, _tables, _error = resolve_dataset_table(
            db,
            dataset_id=dataset_id,
            table_id=table_id,
            create_default=False,
        )
        if target_table is None:
            raise IngestionValidationError(
                400,
                "目标表不存在或不属于当前数据集",
            )
    else:
        from .dataset_table_service import resolve_dataset_table

        target_table, tables, error = resolve_dataset_table(
            db,
            dataset_id=dataset_id,
            allow_default=True,
        )
        if target_table is None:
            raise IngestionValidationError(
                409,
                error or "请选择目标表",
            )
    if template_code != "report_graph_standard":
        resource_key, member_key = automatic_ingestion_identity(
            db,
            dataset_id=dataset_id,
            table_id=target_table.id if target_table is not None else "",
            file_sha256=fingerprint,
            source_id=source_id,
            source_object=source_object,
            filename=safe_filename,
            sheet_name=str((source_context or {}).get("sheet_name") or ""),
            explicit_resource_key=resource_key,
            explicit_member_key=member_key,
        )

    batch: IngestionBatch | None = None
    if batch_id:
        batch = db.get(IngestionBatch, batch_id)
        if batch is not None and batch.dataset_id != dataset_id:
            raise IngestionValidationError(400, "导入批次不属于当前数据集")
    if batch is None:
        batch = IngestionBatch(
            dataset_id=dataset_id,
            original_name=safe_filename,
            file_sha256=fingerprint,
            file_size=effective_file_size,
            source=str((source_context or {}).get("kind") or "upload"),
            resource_key=resource_key.strip()[:160],
            member_key=member_key.strip()[:160],
            raw_snapshot_path=source_path_override,
            raw_snapshot_sha256=fingerprint,
            raw_snapshot_format=str(inspection.get("file_type") or ""),
            status="queued",
        )
        db.add(batch)
        db.flush()
    else:
        batch.status = "queued"
        batch.completed_at = None

    run = IngestionRun(
        dataset_id=dataset_id,
        table_id=target_table.id if target_table is not None else None,
        batch_id=batch.id,
        source_id=source_id,
        template_code=template_code,
        structured_profile_id=structured_profile_id,
        structured_profile_version=int(structured_profile_version or 0),
        schema_snapshot=dict(schema_snapshot or {}),
        status="queued",
        original_name=safe_filename,
        fingerprint=fingerprint,
        dedupe_fingerprint=dedupe_fingerprint or fingerprint,
        pipeline_signature=template_code,
        source_object=source_object or safe_filename,
        resource_key=resource_key.strip()[:160],
        member_key=member_key.strip()[:160],
        source_context=source_context or {},
        file_type=inspection["file_type"],
        media_type=inspection["media_type"],
        file_size=effective_file_size,
    )
    db.add(run)
    db.flush()
    existing_source_path = (
        db.scalar(
            select(IngestionRun.source_path)
            .where(
                IngestionRun.dataset_id == dataset_id,
                IngestionRun.fingerprint == fingerprint,
                IngestionRun.source_path != "",
            )
            .order_by(IngestionRun.created_at.asc())
            .limit(1)
        )
        if not source_path_override
        else ""
    )
    run.source_path = (
        source_path_override
        or existing_source_path
        or storage.save_bytes(
            "raw",
            run.id,
            safe_filename,
            content,
            space_id=space_id,
        )
    )
    if not batch.raw_snapshot_path:
        batch.raw_snapshot_path = run.source_path
    for sequence, step in enumerate(template.steps, start=1):
        db.add(
            StageRun(
                run_id=run.id,
                sequence=sequence,
                stage_key=step["key"],
                name=(
                    str(step.get("name") or "").strip()
                    or str(step.get("tool_name") or "").strip()
                    or step["key"]
                ),
                status="pending",
            )
        )
    db.commit()
    db.refresh(run)
    return run
