# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import csv
import io
import json
import re
import zipfile
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import inspect, select
from sqlalchemy.orm import Session

from .config import STORAGE_DIR
from .dataset_table_service import (
    shared_record_conditions,
    stable_record_id_for_table,
    table_uses_physical_storage,
    tables_for_dataset,
)
from .ingestion_service import resolve_version_group_current_flags
from .models import (
    Dataset,
    DatasetRecord,
    DatasetRecordSnapshot,
    DatasetTable,
    DatasetExportTask,
    IngestionRun,
    utc_now,
)
from .query_safety import iter_ordered_models, ordered_models
from .record_storage import page_dedicated_records
from .storage import storage


EXPORT_RETENTION_DAYS = 7
_SAFE_NAME = re.compile(r"[^a-zA-Z0-9._-]+")


def _safe_name(value: str, fallback: str = "export") -> str:
    name = _SAFE_NAME.sub("_", str(value or "").strip()).strip("._")
    return name[:120] or fallback


def _json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_value(item) for item in value]
    return value


def _payload_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _record_dict(
    *,
    dataset_id: str,
    table: DatasetTable,
    item: dict[str, Any],
    version_number: int,
    is_current: bool,
) -> dict[str, Any]:
    payload = _payload_dict(item.get("payload"))
    fingerprint = str(item.get("fingerprint") or "")
    record_key = str(item.get("record_key") or "")
    record_id = str(item.get("id") or "")
    return {
        "dataset_id": dataset_id,
        "table_id": table.id,
        "table_name": table.display_name,
        "table_slug": table.slug,
        "record_id": record_id,
        "stable_record_id": stable_record_id_for_table(
            dataset_id=dataset_id,
            table=table,
            fingerprint=fingerprint,
            record_key=record_key,
        ),
        "fingerprint": fingerprint,
        "record_key": record_key,
        "run_id": str(item.get("run_id") or ""),
        "version_number": version_number,
        "is_current": is_current,
        "data_type": str(item.get("data_type") or ""),
        "source_id": item.get("source_id"),
        "source_object": str(item.get("source_object") or ""),
        "source_locator": _payload_dict(item.get("source_locator")),
        "raw_locator": _payload_dict(item.get("raw_locator")),
        "created_at": _json_value(item.get("created_at")),
        "updated_at": _json_value(item.get("updated_at") or item.get("created_at")),
        "payload": _payload_dict(payload),
    }


def iter_table_current_items(
    db: Session,
    *,
    dataset_id: str,
    table: DatasetTable,
) -> Iterator[dict[str, Any]]:
    table_filter = (
        "" if table.is_default or table.legacy_dataset_id else table.id
    )
    if table_uses_physical_storage(db, table) and inspect(db.connection()).has_table(
        table.physical_table
    ):
        page = 1
        page_size = 1000
        while True:
            total, items = page_dedicated_records(
                db.get_bind(),
                table.physical_table,
                page=page,
                page_size=page_size,
                query="",
                run_id="",
                table_id=table_filter,
            )
            yield from items
            if page * page_size >= int(total):
                break
            page += 1
        return

    records = iter_ordered_models(
        db,
        select(DatasetRecord).where(
            *shared_record_conditions(
                dataset_id=dataset_id,
                table=table,
            ),
            DatasetRecord.is_deleted.is_(False),
        ),
        model=DatasetRecord,
        order_by=(
            DatasetRecord.created_at.asc(),
            DatasetRecord.id.asc(),
        ),
    )
    for record in records:
        yield {
            "id": record.id,
            "run_id": record.run_id,
            "fingerprint": record.fingerprint,
            "record_key": record.record_key,
            "data_type": record.data_type,
            "asset_path": record.asset_path,
            "source_id": record.source_id,
            "source_object": record.source_object,
            "source_locator": record.source_locator or {},
            "raw_locator": record.raw_locator or {},
            "payload": record.payload or {},
            "created_at": record.created_at,
            "updated_at": record.updated_at or record.created_at,
        }


def iter_table_export_rows(
    db: Session,
    *,
    dataset: Dataset,
    table: DatasetTable,
    include_history: bool,
    filters: dict[str, Any],
) -> Iterator[dict[str, Any]]:
    keyword = str(filters.get("keyword") or "").strip().casefold()
    source_object = str(filters.get("source_object") or "").strip().casefold()
    run_id_filter = str(filters.get("run_id") or "").strip()
    created_after = _parse_filter_datetime(filters.get("created_after"))
    created_before = _parse_filter_datetime(filters.get("created_before"))

    def matches(item: dict[str, Any], row: dict[str, Any]) -> bool:
        if run_id_filter and str(item.get("run_id") or "") != run_id_filter:
            return False
        source_name = str(row.get("source_object") or "").casefold()
        if source_object and source_object not in source_name:
            return False
        created_at = item.get("created_at")
        if isinstance(created_at, datetime):
            value = created_at.astimezone(UTC)
        elif isinstance(created_at, str):
            try:
                value = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
            except ValueError:
                value = None
        else:
            value = None
        if created_after and (value is None or value < created_after):
            return False
        if created_before and (value is None or value > created_before):
            return False
        if keyword and keyword not in json.dumps(
            row.get("payload") or {},
            ensure_ascii=False,
            default=str,
        ).casefold():
            return False
        return True

    for item in iter_table_current_items(
        db,
        dataset_id=dataset.id,
        table=table,
    ):
        row = _record_dict(
            dataset_id=dataset.id,
            table=table,
            item=item,
            version_number=int(table.current_version_number or 0),
            is_current=True,
        )
        if matches(item, row):
            yield row

    if not include_history:
        return

    runs = ordered_models(
        db,
        select(IngestionRun).where(
                IngestionRun.table_id == table.id,
                IngestionRun.status == "success",
        ),
        model=IngestionRun,
        order_by=(
            IngestionRun.created_at.asc(),
            IngestionRun.id.asc(),
        ),
    )
    current_flags = resolve_version_group_current_flags(db, runs)
    for run in runs:
        if current_flags.get(run.id, bool(run.is_current)):
            continue
        snapshots = ordered_models(
            db,
            select(DatasetRecordSnapshot).where(
                    DatasetRecordSnapshot.table_id == table.id,
                    DatasetRecordSnapshot.run_id == run.id,
            ),
            model=DatasetRecordSnapshot,
            order_by=(
                    DatasetRecordSnapshot.created_at.asc(),
                    DatasetRecordSnapshot.id.asc(),
            ),
        )
        for snapshot in snapshots:
            item = {
                "id": snapshot.record_id or snapshot.id,
                "run_id": snapshot.run_id,
                "fingerprint": snapshot.fingerprint,
                "record_key": snapshot.record_key,
                "data_type": snapshot.data_type,
                "source_id": snapshot.source_id,
                "source_object": snapshot.source_object,
                "source_locator": snapshot.source_locator or {},
                "raw_locator": snapshot.raw_locator or {},
                "payload": snapshot.payload or {},
                "created_at": snapshot.created_at,
            }
            row = _record_dict(
                dataset_id=dataset.id,
                table=table,
                item=item,
                version_number=int(run.version_number or 0),
                is_current=False,
            )
            if matches(item, row):
                yield row


def _parse_filter_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value.astimezone(UTC)
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _flat_cell(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (dict, list, tuple, set)):
        return json.dumps(_json_value(value), ensure_ascii=False, sort_keys=True)
    return value


def _row_to_flat(row: dict[str, Any]) -> dict[str, Any]:
    flattened = {
        key: _flat_cell(value)
        for key, value in row.items()
        if key != "payload"
    }
    for key, value in (row.get("payload") or {}).items():
        flattened[str(key)] = _flat_cell(value)
    return flattened


@dataclass
class _TableExportSpool:
    table: DatasetTable
    path: Path
    row_count: int = 0
    run_ids: set[str] = field(default_factory=set)


def _iter_spool_rows(path: Path) -> Iterator[dict[str, Any]]:
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            if line.strip():
                yield json.loads(line)


def _spool_fieldnames(spool: _TableExportSpool) -> list[str]:
    fieldnames: list[str] = []
    seen: set[str] = set()
    for row in _iter_spool_rows(spool.path):
        for key in _row_to_flat(row):
            if key not in seen:
                seen.add(key)
                fieldnames.append(key)
    return fieldnames


def _sheet_title(value: str, used: set[str]) -> str:
    base = re.sub(r"[\[\]:*?/\\]", "_", value).strip() or "data"
    base = base[:31]
    candidate = base
    index = 2
    while candidate.casefold() in used:
        suffix = f"_{index}"
        candidate = f"{base[:31 - len(suffix)]}{suffix}"
        index += 1
    used.add(candidate.casefold())
    return candidate


def _write_csv_spool(path: Path, spool: _TableExportSpool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = _spool_fieldnames(spool)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=fieldnames,
            extrasaction="ignore",
        )
        if fieldnames:
            writer.writeheader()
            for row in _iter_spool_rows(spool.path):
                writer.writerow(_row_to_flat(row))


def _copy_spool_jsonl(spool: _TableExportSpool, handle) -> None:
    with spool.path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            handle.write(chunk)


def _write_json_array(path: Path, spools: list[_TableExportSpool]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        handle.write("[")
        first = True
        for spool in spools:
            with spool.path.open("r", encoding="utf-8") as source:
                for line in source:
                    value = line.strip()
                    if not value:
                        continue
                    if not first:
                        handle.write(",")
                    handle.write("\n")
                    handle.write(value)
                    first = False
        handle.write("\n]\n")


def _write_jsonl_spools(path: Path, spools: list[_TableExportSpool]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as handle:
        for spool in spools:
            _copy_spool_jsonl(spool, handle)


def _write_xlsx_spools(
    path: Path,
    spools: list[_TableExportSpool],
) -> None:
    from openpyxl import Workbook

    path.parent.mkdir(parents=True, exist_ok=True)
    workbook = Workbook(write_only=True)
    used: set[str] = set()
    for spool in spools:
        sheet = workbook.create_sheet(_sheet_title(spool.table.display_name, used))
        fieldnames = _spool_fieldnames(spool)
        sheet.append(fieldnames)
        for row in _iter_spool_rows(spool.path):
            flattened = _row_to_flat(row)
            sheet.append([flattened.get(field, "") for field in fieldnames])
    workbook.save(path)
    workbook.close()


def _copy_storage_to_zip(
    archive: zipfile.ZipFile,
    uri: str,
    arcname: str,
) -> bool:
    if not uri or not storage.exists(uri):
        return False
    try:
        with archive.open(arcname, "w") as target:
            for chunk in storage.iter_chunks(uri):
                target.write(chunk)
        return True
    except Exception:
        return False


def _write_zip_spools(
    db: Session,
    *,
    task: DatasetExportTask,
    dataset: Dataset,
    spools: list[_TableExportSpool],
    path: Path,
) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    used_arcnames: set[str] = set()
    manifest_files: list[dict[str, Any]] = []
    missing_files: list[dict[str, Any]] = []
    with zipfile.ZipFile(
        path,
        mode="w",
        compression=zipfile.ZIP_DEFLATED,
        compresslevel=6,
        allowZip64=True,
    ) as archive:
        with archive.open("records.jsonl", "w") as records_handle:
            for spool in spools:
                _copy_spool_jsonl(spool, records_handle)
        manifest_tables = []
        for index, spool in enumerate(spools, start=1):
            table = spool.table
            directory = f"tables/{index:02d}-{_safe_name(table.slug, 'table')}"
            csv_name = f"{directory}/records.csv"
            jsonl_name = f"{directory}/records.jsonl"
            fieldnames = _spool_fieldnames(spool)
            with archive.open(csv_name, "w") as raw_handle:
                text_handle = io.TextIOWrapper(
                    raw_handle,
                    encoding="utf-8-sig",
                    newline="",
                )
                writer = csv.DictWriter(
                    text_handle,
                    fieldnames=fieldnames,
                    extrasaction="ignore",
                )
                if fieldnames:
                    writer.writeheader()
                    for row in _iter_spool_rows(spool.path):
                        writer.writerow(_row_to_flat(row))
                text_handle.flush()
                text_handle.detach()
            with archive.open(jsonl_name, "w") as jsonl_handle:
                _copy_spool_jsonl(spool, jsonl_handle)
            manifest_tables.append(
                {
                    "dataset_id": dataset.id,
                    "table_id": table.id,
                    "table_name": table.display_name,
                    "table_slug": table.slug,
                    "table_type": table.table_type,
                    "row_count": spool.row_count,
                    "current_version_number": table.current_version_number,
                    "files": [csv_name, jsonl_name],
                }
            )
        seen_runs: set[str] = set()
        for spool in spools:
            table = spool.table
            for run_id in sorted(spool.run_ids):
                if run_id in seen_runs:
                    continue
                seen_runs.add(run_id)
                run = db.get(IngestionRun, run_id)
                if run is None:
                    continue
                uri = run.source_path
                if not uri:
                    continue
                prefix = (
                    "documents"
                    if table.table_type == "document"
                    else "media"
                    if table.table_type in {"image", "video"}
                    else "source"
                )
                original_name = _safe_name(
                    Path(run.original_name or f"{run.id}.bin").name,
                    f"{run.id}.bin",
                )
                arcname = f"{prefix}/{_safe_name(run.id)}/{original_name}"
                if arcname in used_arcnames:
                    continue
                used_arcnames.add(arcname)
                if _copy_storage_to_zip(archive, uri, arcname):
                    manifest_files.append(
                        {
                            "table_id": table.id,
                            "run_id": run.id,
                            "original_name": run.original_name,
                            "source_path": uri,
                            "archive_path": arcname,
                        }
                    )
                else:
                    missing_files.append(
                        {
                            "table_id": table.id,
                            "run_id": run.id,
                            "original_name": run.original_name,
                            "reason": "原文件不存在或不可读取",
                        }
                    )
                if task.include_raw and run.raw_snapshot_path:
                    raw_name = _safe_name(
                        Path(run.raw_snapshot_path).name,
                        f"{run.id}.jsonl",
                    )
                    raw_arc = f"raw/{_safe_name(run.id)}/{raw_name}"
                    if raw_arc not in used_arcnames:
                        used_arcnames.add(raw_arc)
                        if not _copy_storage_to_zip(
                            archive,
                            run.raw_snapshot_path,
                            raw_arc,
                        ):
                            missing_files.append(
                                {
                                    "table_id": table.id,
                                    "run_id": run.id,
                                    "original_name": raw_name,
                                    "reason": "原始快照不存在或不可读取",
                                }
                            )
        manifest = {
            "schema_version": "dataset-export-v1",
            "export_id": task.id,
            "dataset_id": dataset.id,
            "dataset_name": dataset.name,
            "format": "zip",
            "include_history": task.include_history,
            "include_raw": task.include_raw,
            "created_at": utc_now().isoformat(),
            "table_count": len(spools),
            "record_count": sum(spool.row_count for spool in spools),
            "tables": manifest_tables,
            "files": manifest_files,
            "missing_files": missing_files,
        }
        archive.writestr(
            "manifest.json",
            json.dumps(manifest, ensure_ascii=False, indent=2),
        )
    return manifest


def run_dataset_export_task(export_id: str, space_id: str) -> None:
    from .database import session_for_space

    db = session_for_space(space_id)
    try:
        task = db.get(DatasetExportTask, export_id)
        if task is None or task.status in {"cancelled", "completed"}:
            return
        task.status = "running"
        task.started_at = utc_now()
        task.error_message = ""
        task.progress = 0
        task.exported_records = 0
        db.commit()
        spools: list[_TableExportSpool] = []
        try:
            dataset = db.get(Dataset, task.dataset_id)
            if dataset is None:
                raise LookupError("数据集不存在")
            tables = sorted(
                tables_for_dataset(
                    db,
                    dataset.id,
                    create_default=False,
                ),
                key=lambda table: (
                    not table.is_default,
                    table.created_at,
                    table.id,
                ),
            )
            if task.table_ids:
                allowed = set(task.table_ids)
                tables = [table for table in tables if table.id in allowed]
                if not tables:
                    raise ValueError("导出范围内没有可用表")
            if not tables:
                raise ValueError("数据集中没有可导出的表")

            export_root = (STORAGE_DIR / "exports" / _safe_name(export_id)).resolve()
            if not str(export_root).startswith(str(STORAGE_DIR.resolve())):
                raise ValueError("非法导出路径")
            export_root.mkdir(parents=True, exist_ok=True)
            export_format = str(task.export_format or "zip").lower()
            extension = (
                "zip"
                if export_format == "csv" and len(tables) > 1
                else export_format
            )
            if extension not in {"csv", "xlsx", "json", "jsonl", "zip"}:
                raise ValueError(f"不支持的导出格式：{export_format}")
            file_name = f"{_safe_name(dataset.name, 'dataset')}-{_safe_name(dataset.id)}.{extension}"
            file_path = export_root / file_name

            total_count = 0
            for table_index, table in enumerate(tables, start=1):
                db.refresh(task)
                if task.cancel_requested:
                    raise InterruptedError("导出已取消")
                spool_path = (
                    export_root
                    / f".{task.id}-{table_index:02d}.rows.jsonl"
                )
                spool = _TableExportSpool(
                    table=table,
                    path=spool_path,
                )
                spools.append(spool)
                with spool_path.open("w", encoding="utf-8") as handle:
                    for row in iter_table_export_rows(
                        db,
                        dataset=dataset,
                        table=table,
                        include_history=bool(task.include_history),
                        filters=dict(task.filters or {}),
                    ):
                        if spool.row_count and spool.row_count % 1000 == 0:
                            db.refresh(task)
                            if task.cancel_requested:
                                raise InterruptedError("导出已取消")
                            task.total_records = max(
                                int(task.total_records or 0),
                                total_count + spool.row_count,
                            )
                            task.exported_records = (
                                total_count + spool.row_count
                            )
                            task.progress = min(
                                65,
                                20
                                + int(
                                    45
                                    * (table_index - 1)
                                    / max(1, len(tables))
                                ),
                            )
                            db.commit()
                        handle.write(
                            json.dumps(
                                _json_value(row),
                                ensure_ascii=False,
                                separators=(",", ":"),
                            )
                            + "\n"
                        )
                        spool.row_count += 1
                        run_id = str(row.get("run_id") or "")
                        if run_id:
                            spool.run_ids.add(run_id)
                total_count += spool.row_count
                task.total_records = total_count
                task.exported_records = total_count
                task.progress = 20 + int(45 * table_index / len(tables))
                db.commit()

            db.refresh(task)
            if task.cancel_requested:
                raise InterruptedError("导出已取消")
            if extension == "csv":
                _write_csv_spool(file_path, spools[0])
            elif extension == "xlsx":
                _write_xlsx_spools(file_path, spools)
            elif extension == "json":
                _write_json_array(file_path, spools)
            elif extension == "jsonl":
                _write_jsonl_spools(file_path, spools)
            else:
                _write_zip_spools(
                    db,
                    task=task,
                    dataset=dataset,
                    spools=spools,
                    path=file_path,
                )
            db.refresh(task)
            if task.cancel_requested:
                raise InterruptedError("导出已取消")
            task.file_name = file_name
            task.file_path = str(file_path)
            task.file_size = file_path.stat().st_size
            task.exported_records = total_count
            task.progress = 100
            task.status = "completed"
            task.finished_at = utc_now()
            task.expires_at = task.finished_at + timedelta(
                days=EXPORT_RETENTION_DAYS
            )
            db.commit()
        except InterruptedError:
            db.rollback()
            task = db.get(DatasetExportTask, export_id)
            if task is not None:
                task.status = "cancelled"
                task.finished_at = utc_now()
                task.error_message = "导出已取消"
                db.commit()
        except Exception as error:
            db.rollback()
            task = db.get(DatasetExportTask, export_id)
            if task is not None:
                task.status = "failed"
                task.finished_at = utc_now()
                task.error_message = f"{type(error).__name__}: {error}"
                db.commit()
        finally:
            for spool in spools:
                spool.path.unlink(missing_ok=True)
    finally:
        db.close()


def serialize_dataset_export(task: DatasetExportTask) -> dict[str, Any]:
    return {
        "id": task.id,
        "dataset_id": task.dataset_id,
        "table_ids": list(task.table_ids or []),
        "format": task.export_format,
        "status": task.status,
        "progress": task.progress,
        "total_records": task.total_records,
        "exported_records": task.exported_records,
        "include_history": task.include_history,
        "include_raw": task.include_raw,
        "filters": task.filters or {},
        "file_name": task.file_name,
        "file_size": task.file_size,
        "error_message": task.error_message,
        "cancel_requested": task.cancel_requested,
        "retry_count": task.retry_count,
        "created_by": task.created_by,
        "created_at": task.created_at.isoformat() if task.created_at else None,
        "started_at": task.started_at.isoformat() if task.started_at else None,
        "finished_at": task.finished_at.isoformat() if task.finished_at else None,
        "expires_at": task.expires_at.isoformat() if task.expires_at else None,
    }


def cleanup_expired_dataset_exports(db: Session) -> int:
    now = utc_now()
    expired = list(
        db.scalars(
            select(DatasetExportTask).where(
                DatasetExportTask.expires_at.is_not(None),
                DatasetExportTask.expires_at <= now,
                DatasetExportTask.status != "expired",
            )
        ).all()
    )
    for task in expired:
        if task.file_path:
            try:
                Path(task.file_path).unlink(missing_ok=True)
            except OSError:
                pass
        task.status = "expired"
        task.file_path = ""
        task.file_size = 0
        task.error_message = task.error_message or "导出文件已过期"
    if expired:
        db.commit()
    return len(expired)
