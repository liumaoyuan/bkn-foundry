from __future__ import annotations

import asyncio
import csv
import fnmatch
import hashlib
import io
import json
import logging
import posixpath
import stat
import tempfile
import threading
import time
from datetime import UTC, datetime, timedelta
from ftplib import FTP, FTP_TLS
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from croniter import croniter
from sqlalchemy import (
    create_engine,
    func,
    inspect as sqlalchemy_inspect,
    or_,
    select,
    text,
)

from .config import (
    API_SOURCE_CONCURRENCY,
    AUTO_SCAN_CONCURRENCY,
    AUTO_SCAN_DATABASE_FULL_SNAPSHOT_INTERVAL_SECONDS,
    AUTO_SCAN_FILE_STABILITY_SECONDS,
    AUTO_SCAN_FULL_HASH_INTERVAL_SECONDS,
    AUTO_SCAN_ENABLED,
    AUTO_SCAN_MAX_FILES_PER_RUN,
    AUTO_SCAN_TICK_SECONDS,
    BULK_BATCH_LEASE_SECONDS,
    DATABASE_SOURCE_CONCURRENCY,
    DATABASE_SOURCE_BATCH_SIZE,
    DATABASE_SOURCE_MAX_ROWS,
    DATABASE_SOURCE_QUERY_TIMEOUT_SECONDS,
    FILESYSTEM_SOURCE_CONCURRENCY,
    MAX_UPLOAD_BYTES,
    MCP_ALLOWED_ROOTS,
    STORAGE_DIR,
    STRUCTURED_SEGMENT_BYTES,
    STRUCTURED_SEGMENT_ROWS,
)
from .database import (
    SessionLocal,
    list_data_spaces,
    session_for_space,
)
from .data_source_service import resolved_source_config
from .runtime_metrics import pressure_active
from .task_executors import dispatch_pipeline_backlog, dispatch_report_backlog
from .dataset_service import (
    prepare_excel_sheet_runs,
)
from .dataset_table_service import (
    match_or_create_dataset_table,
    recalculate_dataset_record_count,
    shared_record_conditions,
    table_uses_physical_storage,
    tables_for_dataset,
)
from .file_inspector import detect_file_type, inspect_file
from .ingestion_service import (
    activate_dataset_version,
    content_fingerprint,
    create_ingestion_run,
    find_duplicate_ingestion_run,
    ingestion_dedupe_fingerprint,
    refresh_ingestion_batch_status,
)
from .instance_mount_service import mark_source_object_mounts_stale
from .models import (
    AutoScanJob,
    AutoScanEvent,
    AutoScanRun,
    BulkBatch,
    BulkBatchItem,
    DataSource,
    Dataset,
    DatasetPublication,
    DatasetRecord,
    DatasetRecordDedupe,
    DatasetRecordSnapshot,
    DatasetTable,
    DatasetTablePublication,
    IngestionBatch,
    IngestionRun,
    utc_now,
)
from .bulk_batch_service import (
    append_bulk_items,
    create_bulk_batch,
    refresh_batch_state,
)
from .pipeline import run_pipeline
from .query_safety import ordered_models
from .record_storage import (
    count_dedicated_records,
    delete_dedicated_source_records,
    lock_dataset_for_write,
    prune_dedicated_source_records,
    rename_dedicated_source_object,
)
from .table_record_service import create_version_snapshot
from .source_connectors import (
    configured_table_names,
    database_incremental_query,
    database_source_query,
    database_url,
    iter_api_source_pages,
    load_sftp_private_key,
    request_api_source,
)
from .source_routing import resolve_scan_target, route_scan_file


logger = logging.getLogger(__name__)
READ_CHUNK_BYTES = 1024 * 1024


def mark_source_mounts_stale(
    *,
    source_space_id: str,
    dataset_id: str,
    source_object: str,
    actor: str,
    table_id: str = "",
) -> int:
    """Update cross-space mount status in the control database.

    Mount metadata belongs to the control database, while scan cleanup runs
    against a data-space session.  Keep this maintenance update best-effort so
    a mount registry issue cannot prevent stale source records from being
    removed.
    """
    mount_db = SessionLocal()
    try:
        changed = mark_source_object_mounts_stale(
            mount_db,
            source_space_id=source_space_id,
            dataset_id=dataset_id,
            source_object=source_object,
            actor=actor,
            table_id=table_id,
        )
        mount_db.commit()
        return int(changed or 0)
    except Exception as error:
        mount_db.rollback()
        logger.warning(
            "Failed to mark source-object mounts stale for %s: %s",
            source_object,
            error,
        )
        return 0
    finally:
        mount_db.close()


class SourceSizeLimitExceeded(ValueError):
    pass


SUPPORTED_SUFFIXES = {
    ".csv",
    ".txt",
    ".md",
    ".json",
    ".jsonl",
    ".ndjson",
    ".xml",
    ".yaml",
    ".yml",
    ".tsv",
    ".xlsx",
    ".xlsm",
    ".pdf",
    ".docx",
    ".png",
    ".jpg",
    ".jpeg",
    ".webp",
    ".gif",
    ".mp4",
    ".mov",
    ".avi",
    ".mkv",
    ".webm",
}


def _json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _materialize_database_table(
    engine,
    *,
    query: str,
    column_names: list[str],
    watermark_column: str,
    cursor: str,
    incremental: bool,
    cancel_check,
) -> dict[str, Any]:
    """Stream one source table to a bounded file, then close the connection."""

    staged_file = tempfile.NamedTemporaryFile(
        mode="w+b",
        prefix="auto-scan-db-",
        suffix=".csv",
        delete=False,
    )
    staged_path = staged_file.name
    text_writer = io.TextIOWrapper(
        staged_file,
        encoding="utf-8-sig",
        newline="",
    )
    try:
        with engine.connect() as connection:
            result = connection.execution_options(
                stream_results=True,
                max_row_buffer=DATABASE_SOURCE_BATCH_SIZE,
            ).execute(text(query))
            mappings = result.mappings()
            writer = csv.DictWriter(text_writer, fieldnames=column_names)
            writer.writeheader()
            row_count = 0
            preview_rows: list[dict[str, Any]] = []
            first_row: dict[str, Any] = {}
            cursor_after: Any = cursor if incremental else ""
            while True:
                if cancel_check():
                    raise InterruptedError("数据库扫描已取消")
                batch = mappings.fetchmany(DATABASE_SOURCE_BATCH_SIZE)
                if not batch:
                    break
                for mapping in batch:
                    row = dict(mapping)
                    row_count += 1
                    if row_count > DATABASE_SOURCE_MAX_ROWS:
                        raise ValueError(
                            "数据库源单表读取行数超过上限 "
                            f"{DATABASE_SOURCE_MAX_ROWS}"
                        )
                    if not first_row:
                        first_row = dict(row)
                    if len(preview_rows) < 20:
                        preview_rows.append(
                            {
                                key: _json_value(row.get(key))
                                for key in column_names
                            }
                        )
                    if watermark_column and row.get(watermark_column) not in (
                        None,
                        "",
                    ):
                        value = row.get(watermark_column)
                        if cursor_after in (None, ""):
                            cursor_after = value
                        else:
                            try:
                                if value > cursor_after:
                                    cursor_after = value
                            except TypeError:
                                if str(value) > str(cursor_after):
                                    cursor_after = value
                    writer.writerow(
                        {
                            key: _json_value(row.get(key))
                            for key in column_names
                        }
                    )
                text_writer.flush()
                if staged_file.tell() > MAX_UPLOAD_BYTES:
                    raise ValueError(
                        "数据库源单次查询暂存结果超过内存保护上限 "
                        f"{MAX_UPLOAD_BYTES} 字节，请缩小查询范围"
                    )
        text_writer.flush()
        staged_file = text_writer.detach()
        staged_file.seek(0)
        digest = hashlib.sha256()
        while chunk := staged_file.read(1024 * 1024):
            digest.update(chunk)
        staged_file.close()
        return {
            "content_path": staged_path,
            "row_count": row_count,
            "preview_rows": preview_rows,
            "first_row": first_row,
            "digest": digest.hexdigest(),
            "cursor_after": (
                _json_value(cursor_after) if watermark_column else ""
            ),
        }
    except Exception:
        try:
            text_writer.detach().close()
        except Exception:
            try:
                staged_file.close()
            except Exception:
                pass
        Path(staged_path).unlink(missing_ok=True)
        raise


def next_scan_at(job: AutoScanJob, base: datetime | None = None) -> datetime:
    try:
        timezone = ZoneInfo(job.timezone or "Asia/Shanghai")
    except Exception as error:
        raise ValueError(f"无效时区：{job.timezone}") from error
    now = base or datetime.now(UTC)
    local_now = now.astimezone(timezone)
    if job.schedule_type == "interval":
        return now + timedelta(seconds=max(30, job.interval_seconds))
    if job.schedule_type in {"daily", "weekly"}:
        try:
            hour, minute = (int(part) for part in job.schedule_time.split(":", 1))
        except (TypeError, ValueError) as error:
            raise ValueError("执行时间必须为 HH:MM") from error
        candidates = []
        weekdays = set(job.weekdays or [])
        for offset in range(0, 8):
            day = local_now + timedelta(days=offset)
            if job.schedule_type == "weekly" and day.weekday() not in weekdays:
                continue
            candidate = day.replace(hour=hour, minute=minute, second=0, microsecond=0)
            if candidate > local_now:
                candidates.append(candidate)
        if not candidates:
            raise ValueError("没有可用的下一次执行时间")
        return min(candidates).astimezone(UTC)
    if job.schedule_type == "cron":
        if not job.cron_expression.strip():
            raise ValueError("Cron 模式需要填写表达式")
        try:
            next_local = croniter(job.cron_expression, local_now).get_next(datetime)
        except Exception as error:
            raise ValueError(f"Cron 表达式无效：{job.cron_expression}") from error
        return next_local.astimezone(UTC)
    raise ValueError(f"不支持的调度类型：{job.schedule_type}")


class AutoScanScheduler:
    def __init__(self) -> None:
        self.task: asyncio.Task[None] | None = None
        self.running = False
        self.max_concurrency = max(1, AUTO_SCAN_CONCURRENCY)
        self.active_jobs = 0
        self._active_by_kind: dict[str, int] = {
            "filesystem": 0,
            "api": 0,
            "database": 0,
        }
        self._limits_by_kind: dict[str, int] = {
            "filesystem": FILESYSTEM_SOURCE_CONCURRENCY,
            "api": API_SOURCE_CONCURRENCY,
            "database": DATABASE_SOURCE_CONCURRENCY,
        }
        self._job_events: dict[str, tuple[threading.Event, threading.Event]] = {}
        self._cancel_requested: set[str] = set()
        self._active_job_ids: set[str] = set()
        self._event_lock = threading.Lock()
        self._concurrency_lock = asyncio.Lock()

    def _reserve_job(self, job_id: str) -> bool:
        with self._event_lock:
            if job_id in self._active_job_ids:
                return False
            self._active_job_ids.add(job_id)
            return True

    def _release_job(self, job_id: str) -> None:
        with self._event_lock:
            self._active_job_ids.discard(job_id)

    async def start(self) -> None:
        if not AUTO_SCAN_ENABLED or self.task:
            return
        self._reset_interrupted_jobs()
        self.task = asyncio.create_task(self._loop(), name="auto-scan-scheduler")

    @staticmethod
    def _reset_interrupted_jobs() -> None:
        for space in list_data_spaces():
            db = None
            try:
                db = session_for_space(space.id)
                db.query(AutoScanRun).filter(AutoScanRun.status == "running").update(
                    {
                        AutoScanRun.status: "failed",
                        AutoScanRun.error_message: "服务重启导致扫描执行中断",
                        AutoScanRun.finished_at: utc_now(),
                    },
                    synchronize_session=False,
                )
                db.query(AutoScanJob).filter(AutoScanJob.status == "running").update(
                    {
                        AutoScanJob.status: "error",
                        AutoScanJob.last_error: "服务重启导致扫描中断",
                        AutoScanJob.updated_at: utc_now(),
                    },
                    synchronize_session=False,
                )
                db.commit()
            except Exception:
                logger.exception(
                    "Unable to reset interrupted scan jobs for data space %s",
                    space.id,
                )
            finally:
                if db is not None:
                    db.close()

    async def stop(self) -> None:
        if not self.task:
            return
        self.task.cancel()
        try:
            await self.task
        except asyncio.CancelledError:
            pass
        finally:
            self.task = None

    async def _loop(self) -> None:
        while True:
            try:
                dispatch_pipeline_backlog()
                dispatch_report_backlog()
                if not pressure_active():
                    await self.scan_due_jobs()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Automatic scan cycle failed")
            await asyncio.sleep(AUTO_SCAN_TICK_SECONDS)

    async def scan_due_jobs(self) -> int:
        job_refs: list[tuple[str, str]] = []
        for space in list_data_spaces():
            if str(space.status or "") != "ready":
                continue
            try:
                job_refs.extend(
                    (space.id, job_id) for job_id in self._claim_due_jobs(space.id)
                )
            except Exception:
                logger.exception("Unable to scan data space %s", space.id)
        if job_refs:
            await asyncio.gather(
                *(
                    self._run_reserved_job(job_id, space_id)
                    for space_id, job_id in job_refs
                )
            )
        return len(job_refs)

    async def _run_reserved_job(self, job_id: str, space_id: str) -> None:
        try:
            await self._run_job_limited(job_id, space_id)
        finally:
            self._release_job(job_id)

    async def _run_job_limited(self, job_id: str, space_id: str) -> None:
        db = session_for_space(space_id)
        try:
            job = db.get(AutoScanJob, job_id)
            scan_type = str(job.scan_type if job is not None else "").lower()
        finally:
            db.close()
        source_kind = (
            "database"
            if scan_type == "database"
            else "api"
            if scan_type == "api"
            else "filesystem"
        )
        while True:
            async with self._concurrency_lock:
                if (
                    self.active_jobs < max(1, self.max_concurrency)
                    and self._active_by_kind.get(source_kind, 0)
                    < max(1, self._limits_by_kind.get(source_kind, 1))
                ):
                    self.active_jobs += 1
                    self._active_by_kind[source_kind] = (
                        self._active_by_kind.get(source_kind, 0) + 1
                    )
                    break
            await asyncio.sleep(0.1)
        try:
            await asyncio.to_thread(self._scan_job_sync, job_id, space_id)
        finally:
            async with self._concurrency_lock:
                self.active_jobs = max(0, self.active_jobs - 1)
                self._active_by_kind[source_kind] = max(
                    0,
                    self._active_by_kind.get(source_kind, 1) - 1,
                )

    def _claim_due_jobs(self, space_id: str) -> list[str]:
        db = session_for_space(space_id)
        try:
            now = utc_now()
            jobs = ordered_models(
                db,
                select(AutoScanJob).where(
                    AutoScanJob.enabled.is_(True),
                    AutoScanJob.status != "running",
                    AutoScanJob.status != "paused",
                    or_(
                        AutoScanJob.next_scan_at.is_(None),
                        AutoScanJob.next_scan_at <= now,
                    ),
                ),
                model=AutoScanJob,
                order_by=(AutoScanJob.next_scan_at.asc(),),
                limit=5,
            )
            job_ids: list[str] = []
            for job in jobs:
                if not self._reserve_job(job.id):
                    continue
                try:
                    job.status = "running"
                    job.last_scan_at = now
                    job.next_scan_at = next_scan_at(job, now)
                except Exception:
                    self._release_job(job.id)
                    raise
                job_ids.append(job.id)
            try:
                db.commit()
            except Exception:
                for job_id in job_ids:
                    self._release_job(job_id)
                raise
        finally:
            db.close()
        return job_ids

    async def run_job_now(
        self,
        job_id: str,
        space_id: str,
        *,
        drain: bool = False,
    ) -> None:
        previous_processed = -1
        previous_run_id: str | None = None
        # Manual drain follows the persisted discovery batch until it makes no
        # further progress. The item count is not a business limit.
        max_passes = 0 if drain else 1
        pass_index = 0
        if not self._reserve_job(job_id):
            raise RuntimeError("扫描任务正在运行")
        try:
            while drain or pass_index < max_passes:
                pass_index += 1
                db = session_for_space(space_id)
                try:
                    job = db.get(AutoScanJob, job_id)
                    if job is None:
                        raise LookupError("扫描任务不存在")
                    if job.status == "running":
                        raise RuntimeError("扫描任务正在运行")
                    if job.status == "paused":
                        raise RuntimeError("扫描任务已暂停，请先恢复")
                    job.status = "running"
                    job.last_scan_at = utc_now()
                    job.next_scan_at = next_scan_at(job, utc_now())
                    db.commit()
                finally:
                    db.close()
                await self._run_job_limited(job_id, space_id)
                if not drain:
                    break
                db = session_for_space(space_id)
                try:
                    job = db.get(AutoScanJob, job_id)
                    if job is None:
                        raise LookupError("扫描任务不存在")
                    if job.last_error:
                        break
                    api_state = dict(
                        (job.scan_state or {}).get("api") or {}
                    )
                    if (
                        job.scan_type == "api"
                        and api_state.get("completed") is True
                        and not api_state.get("has_more")
                    ):
                        break
                    if (
                        job.processed_count == previous_processed
                        and job.last_run_id == previous_run_id
                    ):
                        break
                    previous_processed = job.processed_count
                    previous_run_id = job.last_run_id
                finally:
                    db.close()
        finally:
            self._release_job(job_id)

    async def cancel_job(self, job_id: str, timeout: float = 30.0) -> bool:
        with self._event_lock:
            self._cancel_requested.add(job_id)
            events = self._job_events.get(job_id)
            if events:
                events[0].set()
        if not events:
            with self._event_lock:
                self._cancel_requested.discard(job_id)
            return True
        finished = await asyncio.to_thread(events[1].wait, timeout)
        with self._event_lock:
            self._cancel_requested.discard(job_id)
        return bool(finished)

    async def pause_job(self, job_id: str, timeout: float = 30.0) -> bool:
        stopped = await self.cancel_job(job_id, timeout=timeout)
        if not stopped:
            return False
        for space in list_data_spaces():
            db = session_for_space(space.id)
            try:
                job = db.get(AutoScanJob, job_id)
                if job is None:
                    continue
                job.status = "paused"
                job.next_scan_at = None
                job.updated_at = utc_now()
                db.commit()
                return True
            finally:
                db.close()
        return False

    async def resume_job(self, job_id: str) -> bool:
        for space in list_data_spaces():
            db = session_for_space(space.id)
            try:
                job = db.get(AutoScanJob, job_id)
                if job is None:
                    continue
                job.status = "ready"
                job.next_scan_at = utc_now()
                job.last_error = ""
                job.updated_at = utc_now()
                db.commit()
                return True
            finally:
                db.close()
        return False

    def set_max_concurrency(self, value: int) -> int:
        self.max_concurrency = max(1, min(int(value), 32))
        return self.max_concurrency

    def concurrency_status(self) -> dict[str, Any]:
        return {
            "max_concurrency": self.max_concurrency,
            "active_jobs": self.active_jobs,
            "source_active": dict(self._active_by_kind),
            "source_limits": dict(self._limits_by_kind),
        }

    def _is_cancelled(self, job_id: str) -> bool:
        with self._event_lock:
            events = self._job_events.get(job_id)
            return job_id in self._cancel_requested or bool(
                events and events[0].is_set()
            )

    @staticmethod
    def _begin_scan_run(
        db,
        job: AutoScanJob,
        scope: str,
    ) -> AutoScanRun | None:
        if not hasattr(db, "add") or not hasattr(db, "flush"):
            return None
        target_table = (
            db.get(DatasetTable, job.target_table_id)
            if job.target_table_id
            else None
        )
        scan_run = AutoScanRun(
            job_id=job.id,
            source_id=job.source_id,
            table_id=target_table.id if target_table else "",
            table_name=target_table.display_name if target_table else "",
            scope=scope,
            status="running",
            started_at=utc_now(),
        )
        db.add(scan_run)
        db.flush()
        job.scan_state = {
            **(job.scan_state or {}),
            "last_scan_run_id": scan_run.id,
        }
        db.commit()
        db.refresh(scan_run)
        return scan_run

    @staticmethod
    def _mark_publication_pending(
        db,
        dataset_id: str,
        table_id: str = "",
    ) -> None:
        publication = db.get(DatasetPublication, dataset_id)
        if publication is None:
            db.add(
                DatasetPublication(
                    dataset_id=dataset_id,
                    status="pending",
                )
            )
        elif publication.status != "pending":
            publication.status = "pending"
            publication.last_error = ""
        if table_id:
            table = db.get(DatasetTable, table_id)
            if table is not None:
                table.publication_status = "pending"
            table_publication = db.get(DatasetTablePublication, table_id)
            if table_publication is None:
                db.add(
                    DatasetTablePublication(
                        table_id=table_id,
                        dataset_id=dataset_id,
                        status="pending",
                    )
                )
            else:
                table_publication.status = "pending"
                table_publication.last_error = ""

    @staticmethod
    def _record_event(
        db,
        scan_run: AutoScanRun | None,
        *,
        item_type: str,
        item_name: str,
        source_identity: str,
        change_type: str,
        status: str,
        ingestion_run_id: str | None = None,
        table_id: str = "",
        table_name: str = "",
        table_action: str = "",
        previous_source_identity: str = "",
        message: str = "",
        details: dict[str, Any] | None = None,
    ) -> AutoScanEvent | None:
        if scan_run is None:
            return None
        if not table_id:
            job = db.get(AutoScanJob, scan_run.job_id)
            if job is not None:
                target_table = (
                    db.get(DatasetTable, job.target_table_id)
                    if job.target_table_id
                    else None
                )
                if target_table is not None:
                    table_id = target_table.id
                    table_name = table_name or target_table.display_name
                    table_action = table_action or "reuse"
                else:
                    mapped = dict(
                        (job.scan_state or {}).get("source_tables") or {}
                    ).get(source_identity)
                    if not isinstance(mapped, dict):
                        mapped_list = dict(
                            (job.scan_state or {}).get(
                                "source_table_maps"
                            )
                            or {}
                        ).get(source_identity)
                        if isinstance(mapped_list, list) and mapped_list:
                            mapped = mapped_list[0]
                    if isinstance(mapped, dict):
                        table_id = str(mapped.get("table_id") or "")
                        table_name = table_name or str(
                            mapped.get("table_name") or ""
                        )
                        table_action = table_action or str(
                            mapped.get("table_action") or ""
                        )
        event = AutoScanEvent(
            scan_run_id=scan_run.id,
            item_type=item_type,
            item_name=Path(item_name).name or item_name,
            source_identity=source_identity[:512],
            previous_source_identity=previous_source_identity[:512],
            change_type=change_type,
            status=status,
            ingestion_run_id=ingestion_run_id,
            table_id=table_id,
            table_name=table_name[:160],
            table_action=table_action[:24],
            message=message[:4000],
            details=details or {},
        )
        db.add(event)
        if (
            message
            and status in {"failed", "retry", "requires_confirmation"}
            and not scan_run.error_message
        ):
            scan_run.error_message = message[:4000]
        counter_by_type = {
            "added": "added_count",
            "modified": "modified_count",
            "deleted": "deleted_count",
            "renamed": "renamed_count",
            "schema_changed": "schema_changed_count",
            "unchanged": "unchanged_count",
            "failed": "failed_count",
        }
        if change_type == "failed":
            scan_run.failed_count += 1
        counter = counter_by_type.get(change_type)
        if (
            counter
            and change_type != "failed"
            and not (change_type == "deleted" and status == "missing")
        ):
            setattr(scan_run, counter, int(getattr(scan_run, counter) or 0) + 1)
        if status in {"skipped", "missing"}:
            scan_run.skipped_count += 1
        return event

    @staticmethod
    def _finish_scan_run(
        db,
        scan_run: AutoScanRun | None,
        *,
        status: str = "success",
        error: str = "",
    ) -> None:
        if scan_run is None:
            return
        scan_run.status = status
        if error:
            scan_run.error_message = error[:4000]
        scan_run.finished_at = utc_now()
        db.commit()

    @staticmethod
    def _finalize_deferred_snapshots(
        db,
        scan_run: AutoScanRun | None,
        space_id: str = "",
    ) -> None:
        """Persist one final snapshot and publication per table for a scan pass."""
        if scan_run is None:
            return
        publish_run_ids: list[str] = []
        table_ids = {
            str(table_id)
            for table_id in db.scalars(
                select(AutoScanEvent.table_id).where(
                    AutoScanEvent.scan_run_id == scan_run.id,
                    AutoScanEvent.ingestion_run_id.is_not(None),
                    AutoScanEvent.table_id != "",
                )
            ).all()
            if table_id
        }
        for table_id in table_ids:
            table = db.get(DatasetTable, table_id)
            if table is None or not table.current_run_id:
                continue
            run = db.get(IngestionRun, table.current_run_id)
            if run is None or not bool(
                (run.source_context or {}).get("defer_version_snapshot")
            ):
                continue
            publish_run_ids.append(run.id)
            existing = db.scalar(
                select(DatasetRecordSnapshot.id)
                .where(
                    DatasetRecordSnapshot.table_id == table.id,
                    DatasetRecordSnapshot.run_id == run.id,
                )
                .limit(1)
            )
            if existing is not None:
                continue
            batch_run_ids = (
                list(
                    db.scalars(
                        select(IngestionRun.id).where(
                            IngestionRun.table_id == table.id,
                            IngestionRun.batch_id == run.batch_id,
                        )
                    ).all()
                )
                if run.batch_id
                else [run.id]
            )
            outcomes = [
                {
                    "fingerprint": str(fingerprint or ""),
                    "dedupe_result": str(dedupe_result or "unchanged"),
                }
                for fingerprint, dedupe_result in db.execute(
                    select(
                        DatasetRecordDedupe.fingerprint,
                        DatasetRecordDedupe.dedupe_result,
                    ).where(
                        DatasetRecordDedupe.table_id == table.id,
                        DatasetRecordDedupe.run_id.in_(batch_run_ids),
                    )
                ).all()
            ]
            create_version_snapshot(
                db,
                table=table,
                run=run,
                outcomes=outcomes,
            )
        db.commit()
        if not space_id:
            return
        from .auto_publish import auto_publish_completed_run

        for run_id in publish_run_ids:
            try:
                auto_publish_completed_run(
                    run_id,
                    space_id,
                    allow_deferred=True,
                )
            except Exception:
                logger.exception(
                    "Automatic publication dispatch failed after scan run %s for run %s",
                    scan_run.id,
                    run_id,
                )

    def _scan_job_sync(
        self,
        job_id: str,
        space_id: str,
    ) -> None:
        cancel_event = threading.Event()
        done_event = threading.Event()
        with self._event_lock:
            self._job_events[job_id] = (cancel_event, done_event)
            if job_id in self._cancel_requested:
                cancel_event.set()
        db = session_for_space(space_id)
        scan_run: AutoScanRun | None = None
        try:
            job = db.get(AutoScanJob, job_id)
            if job is None:
                return
            if self._is_cancelled(job_id):
                job.status = "ready"
                job.updated_at = utc_now()
                db.commit()
                return
            if not job.enabled:
                job.status = "ready"
                job.updated_at = utc_now()
                db.commit()
                return
            job.last_error = ""
            source = db.get(DataSource, job.source_id)
            if source is None:
                raise RuntimeError("扫描任务关联的数据源不存在")
            scan_run = self._begin_scan_run(
                db,
                job,
                job.path or source.name,
            )
            if job.scan_type == "local":
                self._scan_local(db, job, source, space_id, scan_run=scan_run)
            elif job.scan_type in {"ftp", "sftp"}:
                self._scan_remote(db, job, source, space_id, scan_run=scan_run)
            elif job.scan_type == "database":
                self._scan_database(db, job, source, space_id, scan_run=scan_run)
            elif job.scan_type == "api":
                self._scan_api(db, job, source, space_id, scan_run=scan_run)
            else:
                raise ValueError(f"不支持的扫描类型：{job.scan_type}")
            self._finalize_deferred_snapshots(db, scan_run, space_id)
            if hasattr(db, "refresh"):
                db.refresh(job)
            pending_confirmations = dict(
                (job.scan_state or {}).get("pending_confirmations") or {}
            )
            if pending_confirmations:
                job.status = "paused"
                job.next_scan_at = None
                job.last_error = job.last_error or (
                    "存在需要人工确认表头的文件，自动扫描已暂停。"
                )
            else:
                if scan_run is None:
                    pass
                elif scan_run.failed_count:
                    job.last_error = scan_run.error_message or job.last_error
                else:
                    job.last_error = ""
                if job.status != "paused":
                    job.status = "ready"
            job.updated_at = utc_now()
            db.commit()
            self._finish_scan_run(
                db,
                scan_run,
                status=(
                    "cancelled"
                    if self._is_cancelled(job_id)
                    else "paused"
                    if pending_confirmations
                    else "warning"
                    if scan_run is not None and scan_run.failed_count
                    else "success"
                ),
            )
        except Exception as error:
            logger.exception("Automatic scan job failed: %s", job_id)
            db.rollback()
            job = db.get(AutoScanJob, job_id)
            if job:
                job.status = "error"
                job.last_error = f"{type(error).__name__}: {error}"
                job.updated_at = utc_now()
                db.commit()
            self._finish_scan_run(
                db,
                scan_run,
                status="failed",
                error=f"{type(error).__name__}: {error}",
            )
        finally:
            db.close()
            with self._event_lock:
                self._job_events.pop(job_id, None)
                self._cancel_requested.discard(job_id)
            done_event.set()

    @staticmethod
    def _active_source_batch(
        db,
        *,
        space_id: str,
        job_id: str,
        batch_type: str,
    ) -> BulkBatch | None:
        return db.scalar(
            select(BulkBatch)
            .where(
                BulkBatch.space_id == space_id,
                BulkBatch.source_id == job_id,
                BulkBatch.batch_type == batch_type,
                BulkBatch.status.in_(
                    ("queued", "running", "waiting_capacity", "paused")
                ),
            )
            .order_by(BulkBatch.created_at.desc())
            .limit(1)
        )

    @staticmethod
    def _source_batch_items(db, batch_id: str) -> list[BulkBatchItem]:
        return list(
            db.scalars(
                select(BulkBatchItem)
                .where(BulkBatchItem.batch_id == batch_id)
                .order_by(
                    BulkBatchItem.position.asc(),
                    BulkBatchItem.created_at.asc(),
                )
            ).all()
        )

    @staticmethod
    def _finish_source_item(
        db,
        item: BulkBatchItem,
        *,
        status: str,
        error: str = "",
        error_type: str = "",
        digest: str = "",
    ) -> None:
        item.status = status
        item.error = error[:4000]
        item.error_type = error_type
        item.finished_at = utc_now()
        item.claim_token = ""
        item.worker_id = ""
        item.lease_expires_at = None
        if digest:
            item.file_sha256 = digest[:64]
        db.flush()

    def _scan_local(
        self,
        db,
        job: AutoScanJob,
        source: DataSource,
        space_id: str,
        *,
        scan_run: AutoScanRun | None = None,
    ) -> None:
        config = resolved_source_config(source)
        allowed_roots = [
            Path(item).expanduser().resolve() for item in MCP_ALLOWED_ROOTS if item
        ]
        if not allowed_roots:
            raise PermissionError("未配置允许扫描的本地根目录")
        raw_path = Path(job.path or config.get("path", "")).expanduser()
        if not raw_path.is_absolute():
            raw_path = allowed_roots[0] / raw_path
        root = raw_path.resolve()
        if not any(root.is_relative_to(item) for item in allowed_roots):
            raise PermissionError(f"扫描目录不在允许范围内：{root}")
        if not root.is_dir():
            raise FileNotFoundError(f"扫描目录不存在：{root}")
        batch_type = "source_local_scan"
        batch = self._active_source_batch(
            db,
            space_id=space_id,
            job_id=job.id,
            batch_type=batch_type,
        )
        if batch is None:
            iterator = (
                root.rglob(job.file_pattern)
                if job.recursive
                else root.glob(job.file_pattern)
            )
            discovered_paths = sorted(
                (
                    resolved_path
                    for path in iterator
                    if path.is_file()
                    and path.suffix.lower() in SUPPORTED_SUFFIXES
                    and not self._is_temporary_file(path.name)
                    and (
                        resolved_path := path.resolve()
                    ).is_relative_to(root)
                    and any(
                        resolved_path.is_relative_to(item)
                        for item in allowed_roots
                    )
                ),
                key=lambda value: str(value),
            )
            batch = create_bulk_batch(
                db,
                batch_type=batch_type,
                space_id=space_id,
                created_by="system:auto-scan",
                source_type="local",
                source_id=job.id,
                target_type="dataset" if job.dataset_id else "routes",
                target_id=job.dataset_id or job.source_id,
                config={
                    "item_kind": "source_file",
                    "source_id": source.id,
                    "discovery_generation": int(
                        (job.scan_state or {}).get(
                            "discovery_generation",
                            0,
                        )
                    )
                    + 1,
                },
            )
            append_bulk_items(
                db,
                batch,
                [
                    {
                        "kind": "source_file",
                        "idempotency_key": (
                            "local:"
                            + hashlib.sha256(
                                str(path).encode("utf-8")
                            ).hexdigest()
                        ),
                        "position": index,
                        "source_kind": "local",
                        "source_id": source.id,
                        "source_object": str(path),
                        "filename": path.name,
                        "file_path": str(path),
                        "status": "queued",
                        "upload_complete": True,
                        "approval_state": "not_required",
                        "item_metadata": {
                            "discovery_generation": int(
                                (job.scan_state or {}).get(
                                    "discovery_generation",
                                    0,
                                )
                            )
                            + 1,
                        },
                    }
                    for index, path in enumerate(discovered_paths, start=1)
                ],
            )
            state = dict(job.scan_state or {})
            state.update(
                {
                    "discovery_batch_id": batch.id,
                    "discovery_generation": int(
                        state.get("discovery_generation", 0)
                    )
                    + 1,
                    "discovery_complete": True,
                }
            )
            job.scan_state = state
            db.commit()
        all_items = self._source_batch_items(db, batch.id)
        candidates = [
            (Path(item.source_object), item)
            for item in all_items
            if item.status in {"queued", "waiting_capacity"}
        ]
        if scan_run is not None:
            scan_run.discovered_count = len(all_items)
        processed = 0
        attempted = 0
        visited = 0
        active_source_objects = {item.source_object for item in all_items}
        complete_snapshot = True
        previous_seen = dict((job.scan_state or {}).get("seen", {}))
        existing_run_ids_before_scan = set(
            db.scalars(
                select(IngestionRun.id).where(
                    IngestionRun.source_id == job.source_id
                )
            ).all()
        )
        processed_run_ids: set[str] = set()
        for resolved_path, bulk_item in candidates:
            if self._is_cancelled(job.id):
                return
            if attempted >= AUTO_SCAN_MAX_FILES_PER_RUN:
                complete_snapshot = False
                break
            item_key = f"local:{resolved_path}"
            source_object = str(resolved_path)
            active_source_objects.add(source_object)
            visited += 1
            try:
                stat_before = resolved_path.stat()
            except OSError as error:
                attempted += 1
                job.last_error = (
                    f"{resolved_path.name}: {type(error).__name__}: {error}"
                )
                self._finish_source_item(
                    db,
                    bulk_item,
                    status="failed",
                    error=job.last_error,
                    error_type="transient",
                )
                self._record_event(
                    db,
                    scan_run,
                    item_type="file",
                    item_name=resolved_path.name,
                    source_identity=source_object,
                    change_type="failed",
                    status="failed",
                    message=job.last_error,
                )
                db.commit()
                continue
            metadata_unchanged = self._metadata_unchanged(
                job,
                item_key,
                size=stat_before.st_size,
                modified_ns=stat_before.st_mtime_ns,
            )
            if metadata_unchanged and self._already_seen(
                job,
                item_key,
                previous_seen.get(item_key, ""),
            ):
                self._finish_source_item(
                    db,
                    bulk_item,
                    status="skipped",
                    error="文件元数据未变化",
                )
                self._record_event(
                    db,
                    scan_run,
                    item_type="file",
                    item_name=resolved_path.name,
                    source_identity=source_object,
                    change_type="unchanged",
                    status="skipped",
                    details={
                        "size": stat_before.st_size,
                        "modified_ns": stat_before.st_mtime_ns,
                    },
                )
                db.commit()
                continue
            try:
                stable = self._file_is_stable(resolved_path)
            except OSError as error:
                attempted += 1
                job.last_error = (
                    f"{resolved_path.name}: {type(error).__name__}: {error}"
                )
                self._finish_source_item(
                    db,
                    bulk_item,
                    status="failed",
                    error=job.last_error,
                    error_type="transient",
                )
                self._record_event(
                    db,
                    scan_run,
                    item_type="file",
                    item_name=resolved_path.name,
                    source_identity=source_object,
                    change_type="failed",
                    status="failed",
                    message=job.last_error,
                )
                db.commit()
                continue
            if not stable:
                self._record_event(
                    db,
                    scan_run,
                    item_type="file",
                    item_name=resolved_path.name,
                    source_identity=source_object,
                    change_type="failed",
                    status="retry",
                    message="文件仍在写入，本轮跳过。",
                )
                continue
            if stat_before.st_size > MAX_UPLOAD_BYTES:
                attempted += 1
                job.last_error = self._oversized_file_error(
                    resolved_path.name,
                    stat_before.st_size,
                )
                self._finish_source_item(
                    db,
                    bulk_item,
                    status="failed",
                    error=job.last_error,
                    error_type="validation",
                )
                self._record_event(
                    db,
                    scan_run,
                    item_type="file",
                    item_name=resolved_path.name,
                    source_identity=source_object,
                    change_type="failed",
                    status="failed",
                    message=job.last_error,
                )
                db.commit()
                continue
            try:
                content = self._read_local_file(
                    resolved_path,
                    filename=resolved_path.name,
                )
            except (OSError, SourceSizeLimitExceeded) as error:
                attempted += 1
                job.last_error = (
                    str(error)
                    if isinstance(
                        error,
                        SourceSizeLimitExceeded,
                    )
                    else f"{resolved_path.name}: {type(error).__name__}: {error}"
                )
                self._finish_source_item(
                    db,
                    bulk_item,
                    status="failed",
                    error=job.last_error,
                    error_type="transient",
                )
                self._record_event(
                    db,
                    scan_run,
                    item_type="file",
                    item_name=resolved_path.name,
                    source_identity=source_object,
                    change_type="failed",
                    status="failed",
                    message=job.last_error,
                )
                db.commit()
                continue
            digest = hashlib.sha256(content).hexdigest()
            if self._already_seen(job, item_key, digest):
                self._mark_file_metadata(
                    job,
                    item_key,
                    size=stat_before.st_size,
                    modified_ns=stat_before.st_mtime_ns,
                    digest=digest,
                )
                self._record_event(
                    db,
                    scan_run,
                    item_type="file",
                    item_name=resolved_path.name,
                    source_identity=source_object,
                    change_type="unchanged",
                    status="skipped",
                )
                self._finish_source_item(
                    db,
                    bulk_item,
                    status="skipped",
                    error="文件摘要未变化",
                    digest=digest,
                )
                continue
            previous_identity = self._renamed_from(
                previous_seen,
                item_key=item_key,
                digest=digest,
            )
            change_type = (
                "renamed"
                if previous_identity
                else "modified"
                if item_key in previous_seen
                else "added"
            )
            job.last_run_id = None
            succeeded = self._ingest_file(
                db,
                job,
                filename=resolved_path.name,
                content=content,
                space_id=space_id,
                source_object=source_object,
                source_context={
                    "kind": "file",
                    "path": str(resolved_path),
                    "scan_run_id": scan_run.id if scan_run is not None else "",
                    "defer_version_snapshot": scan_run is not None,
                },
            )
            succeeded = self._succeeded_from_persisted_run(
                db,
                job,
                succeeded,
            )
            attempted += 1
            run_id = job.last_run_id
            ingested_run = db.get(IngestionRun, run_id) if run_id else None
            duplicate_existing_run = bool(
                run_id
                and (
                    run_id in processed_run_ids
                    or run_id in existing_run_ids_before_scan
                )
            )
            if run_id:
                processed_run_ids.add(run_id)
            if duplicate_existing_run and succeeded and ingested_run is not None:
                if ingested_run.table_id:
                    mapped_table = db.get(DatasetTable, ingested_run.table_id)
                    if mapped_table is not None:
                        state = dict(job.scan_state or {})
                        old_source_object = (
                            previous_identity[len("local:") :]
                            if change_type == "renamed"
                            and previous_identity.startswith("local:")
                            else ""
                        )
                        if old_source_object and old_source_object != source_object:
                            if table_uses_physical_storage(db, mapped_table):
                                rename_dedicated_source_object(
                                    db.connection(),
                                    mapped_table.physical_table,
                                    source_id=job.source_id,
                                    old_source_object=old_source_object,
                                    new_source_object=source_object,
                                )
                            else:
                                db.query(DatasetRecord).filter(
                                    *shared_record_conditions(
                                        dataset_id=mapped_table.dataset_id,
                                        table=mapped_table,
                                    ),
                                    DatasetRecord.source_id == job.source_id,
                                    DatasetRecord.source_object
                                    == old_source_object,
                                ).update(
                                    {
                                        DatasetRecord.source_object: source_object
                                    },
                                    synchronize_session=False,
                                )
                            tracked_by_type = dict(
                                state.get("tracked_objects") or {}
                            )
                            for object_type, values in list(
                                tracked_by_type.items()
                            ):
                                migrated: list[str] = []
                                for value in values:
                                    candidate = (
                                        source_object
                                        if value == old_source_object
                                        else value
                                    )
                                    if candidate not in migrated:
                                        migrated.append(candidate)
                                tracked_by_type[object_type] = migrated
                            state["tracked_objects"] = tracked_by_type
                            missing_objects = dict(
                                state.get("missing_objects") or {}
                            )
                            missing_objects.pop(old_source_object, None)
                            state["missing_objects"] = missing_objects
                            pending_confirmations = dict(
                                state.get("pending_confirmations") or {}
                            )
                            pending_confirmations.pop(
                                old_source_object,
                                None,
                            )
                            state["pending_confirmations"] = (
                                pending_confirmations
                            )
                        source_tables = dict(state.get("source_tables") or {})
                        if old_source_object:
                            source_tables.pop(old_source_object, None)
                        source_tables[source_object] = {
                            "dataset_id": mapped_table.dataset_id,
                            "table_id": mapped_table.id,
                            "table_name": mapped_table.display_name,
                            "schema_signature": mapped_table.schema_signature,
                            "table_action": "skip",
                            "last_seen_at": utc_now().isoformat(),
                        }
                        source_table_maps = dict(
                            state.get("source_table_maps") or {}
                        )
                        if old_source_object:
                            old_map = source_table_maps.pop(
                                old_source_object,
                                None,
                            )
                            if old_map:
                                source_table_maps[source_object] = old_map
                        state["source_tables"] = source_tables
                        state["source_table_maps"] = source_table_maps
                        job.scan_state = state
            confirmation_pending = self._header_confirmation_pending(
                job,
                source_object,
            )
            self._record_event(
                db,
                scan_run,
                item_type="file",
                item_name=resolved_path.name,
                source_identity=source_object,
                previous_source_identity=previous_identity[len("local:") :],
                change_type=(
                    (
                        "unchanged"
                        if duplicate_existing_run
                        and change_type != "renamed"
                        else change_type
                    )
                    if succeeded or confirmation_pending
                    else "failed"
                ),
                status=(
                    "skipped"
                    if duplicate_existing_run and succeeded
                    else "succeeded"
                    if succeeded
                    else "requires_confirmation"
                    if confirmation_pending
                    else "failed"
                ),
                ingestion_run_id=run_id,
                message=(
                    "源文件内容与已入库内容一致，重复跳过。"
                    if duplicate_existing_run and succeeded
                    else job.last_error
                    if not succeeded
                    else ""
                ),
                details={"digest": digest},
            )
            if succeeded:
                self._mark_seen(job, item_key, digest)
                self._mark_file_metadata(
                    job,
                    item_key,
                    size=stat_before.st_size,
                    modified_ns=stat_before.st_mtime_ns,
                    digest=digest,
                )
                self._finish_source_item(
                    db,
                    bulk_item,
                    status="skipped" if duplicate_existing_run else "succeeded",
                    error="",
                    digest=digest,
                )
                processed += 1
                db.commit()
            elif confirmation_pending:
                self._finish_source_item(
                    db,
                    bulk_item,
                    status="skipped",
                    error=job.last_error,
                    error_type="validation",
                )
                db.commit()
            else:
                self._finish_source_item(
                    db,
                    bulk_item,
                    status="failed",
                    error=job.last_error or "文件入库失败",
                    error_type="transient",
                )
                db.commit()
        db.flush()
        pending_count = sum(
            item.status in {"queued", "waiting_capacity"}
            for item in all_items
        )
        complete_snapshot = pending_count == 0
        if complete_snapshot and not self._is_cancelled(job.id):
            self._reconcile_missing_objects(
                db,
                job,
                active_source_objects=active_source_objects,
                item_type="file",
                scan_run=scan_run,
                space_id=space_id,
            )
            refresh_batch_state(db, batch)
        elif not self._is_cancelled(job.id):
            refresh_batch_state(
                db,
                batch,
                status_reason="等待本批文件安全处理完成",
            )
        remaining = pending_count
        if scan_run is not None:
            scan_run.remaining_count = remaining
        state = dict(job.scan_state or {})
        state["queue"] = {
            "discovered": len(all_items),
            "processed": max(0, len(all_items) - remaining),
            "failed": sum(item.status == "failed" for item in all_items),
            "remaining": remaining,
        }
        if complete_snapshot:
            state["discovery_batch_id"] = ""
            state["discovery_complete"] = True
        job.scan_state = state
        if remaining:
            job.next_scan_at = utc_now() + timedelta(seconds=1)
        db.commit()

    def _scan_remote(
        self,
        db,
        job: AutoScanJob,
        source: DataSource,
        space_id: str,
        *,
        scan_run: AutoScanRun | None = None,
    ) -> None:
        config = resolved_source_config(source)
        host = str(config.get("host", ""))
        port = int(config.get("port") or (22 if job.scan_type == "sftp" else 21))
        username = str(config.get("username", ""))
        password = str(config.get("password", ""))
        private_key = str(config.get("private_key") or "")
        remote_path = job.path or str(config.get("path", "."))
        if not host:
            raise ValueError("数据源缺少 FTP/SFTP 主机")
        batch_type = f"source_{job.scan_type}_scan"
        supports_bulk_manifest = hasattr(db, "scalar") and hasattr(db, "add")
        batch = (
            self._active_source_batch(
                db,
                space_id=space_id,
                job_id=job.id,
                batch_type=batch_type,
            )
            if supports_bulk_manifest
            else None
        )
        existing_items = (
            self._source_batch_items(db, batch.id)
            if batch is not None and supports_bulk_manifest
            else []
        )
        if job.scan_type == "sftp":
            try:
                import paramiko
            except ImportError as error:
                raise RuntimeError("SFTP 扫描需要 paramiko") from error
            transport = paramiko.Transport((host, port))
            transport.connect(
                username=username,
                password=password if not private_key else None,
                pkey=load_sftp_private_key(private_key) if private_key else None,
            )
            client = paramiko.SFTPClient.from_transport(transport)
            try:
                candidates: list[
                    tuple[str, str, int | None, float | None]
                ] = []

                def walk_sftp(path: str) -> None:
                    if self._is_cancelled(job.id):
                        return
                    for attr in client.listdir_attr(path):
                        name = attr.filename
                        full_path = posixpath.join(path, name)
                        if attr.st_mode and stat.S_ISDIR(attr.st_mode):
                            if job.recursive:
                                walk_sftp(full_path)
                            continue
                        if self._allowed_filename(name, job.file_pattern):
                            candidates.append(
                                (
                                    name,
                                    full_path,
                                    int(getattr(attr, "st_size", 0) or 0),
                                    float(getattr(attr, "st_mtime", 0) or 0) or None,
                                )
                            )

                all_items = list(existing_items)
                if not all_items:
                    walk_sftp(remote_path)
                if supports_bulk_manifest and not existing_items:
                    batch = create_bulk_batch(
                        db,
                        batch_type=batch_type,
                        space_id=space_id,
                        created_by="system:auto-scan",
                        source_type=job.scan_type,
                        source_id=job.id,
                        target_type=(
                            "dataset" if job.dataset_id else "routes"
                        ),
                        target_id=job.dataset_id or job.source_id,
                        config={"item_kind": "source_file"},
                    )
                    append_bulk_items(
                        db,
                        batch,
                        [
                            {
                                "kind": "source_file",
                                "idempotency_key": (
                                    f"{job.scan_type}:"
                                    + hashlib.sha256(
                                        full_path.encode("utf-8")
                                    ).hexdigest()
                                ),
                                "position": index,
                                "source_kind": job.scan_type,
                                "source_id": source.id,
                                "source_object": full_path,
                                "filename": filename,
                                "file_path": full_path,
                                "file_size": int(size or 0),
                                "status": "queued",
                                "upload_complete": True,
                                "approval_state": "not_required",
                                "item_metadata": {
                                    "size_known": size is not None,
                                    "modified": modified,
                                },
                            }
                            for index, (
                                filename,
                                full_path,
                                size,
                                modified,
                            ) in enumerate(candidates, start=1)
                        ],
                    )
                    db.commit()
                    all_items = self._source_batch_items(db, batch.id)
                if supports_bulk_manifest:
                    candidates = [
                        (
                            item.filename,
                            item.source_object,
                            (
                                int(item.file_size)
                                if (item.item_metadata or {}).get(
                                    "size_known",
                                    True,
                                )
                                else None
                            ),
                            (
                                float(item.item_metadata["modified"])
                                if (item.item_metadata or {}).get(
                                    "modified"
                                )
                                not in (None, "")
                                else None
                            ),
                            item,
                        )
                        for item in all_items
                        if item.status in {"queued", "waiting_capacity"}
                    ]
                else:
                    candidates = [
                        (*entry, None) for entry in candidates
                    ]
                processed = 0
                attempted = 0
                visited = 0
                active_source_objects = {
                    item.source_object for item in all_items
                }
                complete_snapshot = True
                previous_seen = dict((job.scan_state or {}).get("seen", {}))
                for filename, full_path, size, modified, bulk_item in candidates:
                    if self._is_cancelled(job.id):
                        return
                    item_key = f"sftp:{host}:{full_path}"
                    active_source_objects.add(full_path)
                    visited += 1
                    if size is not None and size > MAX_UPLOAD_BYTES:
                        attempted += 1
                        job.last_error = self._oversized_file_error(filename, size)
                        if bulk_item is not None:
                            self._finish_source_item(
                                db,
                                bulk_item,
                                status="failed",
                                error=job.last_error,
                                error_type="validation",
                            )
                        self._record_event(
                            db,
                            scan_run,
                            item_type="file",
                            item_name=filename,
                            source_identity=full_path,
                            change_type="failed",
                            status="failed",
                            message=job.last_error,
                        )
                        db.commit()
                        continue
                    if (
                        size is not None
                        and modified is not None
                        and self._metadata_unchanged(
                            job,
                            item_key,
                            size=size,
                            modified_ns=int(modified * 1_000_000_000),
                        )
                        and self._already_seen(
                            job,
                            item_key,
                            previous_seen.get(item_key, ""),
                        )
                    ):
                        if bulk_item is not None:
                            self._finish_source_item(
                                db,
                                bulk_item,
                                status="skipped",
                                error="远端文件元数据未变化",
                            )
                        self._record_event(
                            db,
                            scan_run,
                            item_type="file",
                            item_name=filename,
                            source_identity=full_path,
                            change_type="unchanged",
                            status="skipped",
                        )
                        db.commit()
                        continue
                    try:
                        with client.open(full_path, "rb") as handle:
                            content = self._read_limited_stream(
                                handle,
                                filename=filename,
                            )
                    except Exception as error:
                        attempted += 1
                        job.last_error = (
                            str(error)
                            if isinstance(
                                error,
                                SourceSizeLimitExceeded,
                            )
                            else f"{filename}: {type(error).__name__}: {error}"
                        )
                        if bulk_item is not None:
                            self._finish_source_item(
                                db,
                                bulk_item,
                                status="failed",
                                error=job.last_error,
                                error_type="transient",
                            )
                        self._record_event(
                            db,
                            scan_run,
                            item_type="file",
                            item_name=filename,
                            source_identity=full_path,
                            change_type="failed",
                            status="failed",
                            message=job.last_error,
                        )
                        db.commit()
                        continue
                    digest = hashlib.sha256(content).hexdigest()
                    if self._already_seen(job, item_key, digest):
                        self._mark_file_metadata(
                            job,
                            item_key,
                            size=size or len(content),
                            modified_ns=int((modified or 0) * 1_000_000_000),
                            digest=digest,
                        )
                        if bulk_item is not None:
                            self._finish_source_item(
                                db,
                                bulk_item,
                                status="skipped",
                                error="远端文件摘要未变化",
                                digest=digest,
                            )
                        continue
                    previous_identity = self._renamed_from(
                        previous_seen,
                        item_key=item_key,
                        digest=digest,
                    )
                    change_type = (
                        "renamed"
                        if previous_identity
                        else "modified"
                        if item_key in previous_seen
                        else "added"
                    )
                    job.last_run_id = None
                    succeeded = self._ingest_file(
                        db,
                        job,
                        filename=filename,
                        content=content,
                        space_id=space_id,
                        source_object=full_path,
                        source_context={
                            "kind": "sftp",
                            "path": full_path,
                            "scan_run_id": (
                                scan_run.id if scan_run is not None else ""
                            ),
                            "defer_version_snapshot": scan_run is not None,
                        },
                    )
                    succeeded = self._succeeded_from_persisted_run(
                        db,
                        job,
                        succeeded,
                    )
                    attempted += 1
                    confirmation_pending = self._header_confirmation_pending(
                        job,
                        full_path,
                    )
                    self._record_event(
                        db,
                        scan_run,
                        item_type="file",
                        item_name=filename,
                        source_identity=full_path,
                        previous_source_identity=previous_identity.rsplit(":", 1)[-1]
                        if previous_identity
                        else "",
                        change_type=(
                            change_type
                            if succeeded or confirmation_pending
                            else "failed"
                        ),
                        status=(
                            "succeeded"
                            if succeeded
                            else "requires_confirmation"
                            if confirmation_pending
                            else "failed"
                        ),
                        ingestion_run_id=job.last_run_id,
                        message=job.last_error if not succeeded else "",
                        details={"digest": digest},
                    )
                    if succeeded:
                        self._mark_seen(job, item_key, digest)
                        self._mark_file_metadata(
                            job,
                            item_key,
                            size=size or len(content),
                            modified_ns=int((modified or 0) * 1_000_000_000),
                            digest=digest,
                        )
                        db.commit()
                        processed += 1
                        if bulk_item is not None:
                            self._finish_source_item(
                                db,
                                bulk_item,
                                status="succeeded",
                                digest=digest,
                            )
                    elif confirmation_pending:
                        if bulk_item is not None:
                            self._finish_source_item(
                                db,
                                bulk_item,
                                status="skipped",
                                error=job.last_error,
                                error_type="validation",
                                digest=digest,
                            )
                    elif bulk_item is not None:
                        self._finish_source_item(
                            db,
                            bulk_item,
                            status="failed",
                            error=job.last_error or "远端文件入库失败",
                            error_type="transient",
                            digest=digest,
                        )
                    if attempted >= AUTO_SCAN_MAX_FILES_PER_RUN:
                        complete_snapshot = False
                        break
                if supports_bulk_manifest:
                    db.flush()
                    remaining = sum(
                        item.status in {"queued", "waiting_capacity"}
                        for item in all_items
                    )
                    complete_snapshot = remaining == 0
                    if complete_snapshot and not self._is_cancelled(job.id):
                        self._reconcile_missing_objects(
                            db,
                            job,
                            active_source_objects=active_source_objects,
                            item_type="file",
                            scan_run=scan_run,
                            space_id=space_id,
                        )
                        refresh_batch_state(db, batch)
                    else:
                        refresh_batch_state(
                            db,
                            batch,
                            status_reason="等待远端文件批次完成",
                        )
                    if remaining:
                        job.next_scan_at = utc_now() + timedelta(seconds=1)
                    state = dict(job.scan_state or {})
                    state["queue"] = {
                        "discovered": len(all_items),
                        "processed": max(0, len(all_items) - remaining),
                        "failed": sum(item.status == "failed" for item in all_items),
                        "remaining": remaining,
                    }
                    job.scan_state = state
                    db.commit()
                    return
                if supports_bulk_manifest:
                    db.flush()
                    remaining = sum(
                        item.status in {"queued", "waiting_capacity"}
                        for item in all_items
                    )
                    complete_snapshot = remaining == 0
                    if complete_snapshot and not self._is_cancelled(job.id):
                        self._reconcile_missing_objects(
                            db,
                            job,
                            active_source_objects=active_source_objects,
                            item_type="file",
                            scan_run=scan_run,
                            space_id=space_id,
                        )
                        refresh_batch_state(db, batch)
                    else:
                        refresh_batch_state(
                            db,
                            batch,
                            status_reason="等待远端文件批次完成",
                        )
                    if remaining:
                        job.next_scan_at = utc_now() + timedelta(seconds=1)
                    state = dict(job.scan_state or {})
                    state["queue"] = {
                        "discovered": len(all_items),
                        "processed": max(0, len(all_items) - remaining),
                        "failed": sum(item.status == "failed" for item in all_items),
                        "remaining": remaining,
                    }
                    job.scan_state = state
                    db.commit()
                    return
                if complete_snapshot and not self._is_cancelled(job.id):
                    self._reconcile_missing_objects(
                        db,
                        job,
                        active_source_objects=active_source_objects,
                        item_type="file",
                        scan_run=scan_run,
                        space_id=space_id,
                    )
                self._set_remote_queue_state(
                    job,
                    discovered=len(candidates),
                    processed=visited,
                    failed=max(0, attempted - processed),
                )
            finally:
                client.close()
                transport.close()
        else:
            ftp = FTP_TLS() if config.get("use_tls") else FTP()
            ftp.connect(host, port, timeout=30)
            ftp.login(username or "anonymous", password or "")
            if isinstance(ftp, FTP_TLS):
                ftp.prot_p()
            try:
                candidates: list[tuple[str, str, int | None, float | None]] = []

                def walk_ftp(path: str) -> None:
                    if self._is_cancelled(job.id):
                        return
                    try:
                        entries = list(ftp.mlsd(path))
                    except Exception as error:
                        if job.recursive:
                            raise RuntimeError(
                                "当前 FTP 服务器不支持递归目录扫描"
                            ) from error
                        entries = [
                            (Path(item).name, {"type": "file"})
                            for item in ftp.nlst(path)
                        ]
                    for name, facts in entries:
                        if name in {".", ".."}:
                            continue
                        full_path = posixpath.join(path, name)
                        if facts.get("type") == "dir":
                            if job.recursive:
                                walk_ftp(full_path)
                            continue
                        if self._allowed_filename(name, job.file_pattern):
                            candidates.append(
                                (
                                    name,
                                    full_path,
                                    self._remote_int(facts.get("size")),
                                    self._ftp_modified(facts.get("modify")),
                                )
                            )

                all_items = list(existing_items)
                if not all_items:
                    walk_ftp(remote_path)
                if supports_bulk_manifest and not existing_items:
                    batch = create_bulk_batch(
                        db,
                        batch_type=batch_type,
                        space_id=space_id,
                        created_by="system:auto-scan",
                        source_type=job.scan_type,
                        source_id=job.id,
                        target_type=(
                            "dataset" if job.dataset_id else "routes"
                        ),
                        target_id=job.dataset_id or job.source_id,
                        config={"item_kind": "source_file"},
                    )
                    append_bulk_items(
                        db,
                        batch,
                        [
                            {
                                "kind": "source_file",
                                "idempotency_key": (
                                    f"{job.scan_type}:"
                                    + hashlib.sha256(
                                        full_path.encode("utf-8")
                                    ).hexdigest()
                                ),
                                "position": index,
                                "source_kind": job.scan_type,
                                "source_id": source.id,
                                "source_object": full_path,
                                "filename": filename,
                                "file_path": full_path,
                                "file_size": int(size or 0),
                                "status": "queued",
                                "upload_complete": True,
                                "approval_state": "not_required",
                                "item_metadata": {
                                    "size_known": size is not None,
                                    "modified": modified,
                                },
                            }
                            for index, (
                                filename,
                                full_path,
                                size,
                                modified,
                            ) in enumerate(candidates, start=1)
                        ],
                    )
                    db.commit()
                    all_items = self._source_batch_items(db, batch.id)
                if supports_bulk_manifest:
                    candidates = [
                        (
                            item.filename,
                            item.source_object,
                            (
                                int(item.file_size)
                                if (item.item_metadata or {}).get(
                                    "size_known",
                                    True,
                                )
                                else None
                            ),
                            (
                                float(item.item_metadata["modified"])
                                if (item.item_metadata or {}).get(
                                    "modified"
                                )
                                not in (None, "")
                                else None
                            ),
                            item,
                        )
                        for item in all_items
                        if item.status in {"queued", "waiting_capacity"}
                    ]
                else:
                    candidates = [(*entry, None) for entry in candidates]
                processed = 0
                attempted = 0
                visited = 0
                active_source_objects = {
                    item.source_object for item in all_items
                }
                complete_snapshot = True
                previous_seen = dict((job.scan_state or {}).get("seen", {}))
                for filename, full_path, size, modified, bulk_item in candidates:
                    if self._is_cancelled(job.id):
                        return
                    item_key = f"ftp:{host}:{full_path}"
                    active_source_objects.add(full_path)
                    visited += 1
                    if size is not None and size > MAX_UPLOAD_BYTES:
                        attempted += 1
                        job.last_error = self._oversized_file_error(filename, size)
                        if bulk_item is not None:
                            self._finish_source_item(
                                db,
                                bulk_item,
                                status="failed",
                                error=job.last_error,
                                error_type="validation",
                            )
                        self._record_event(
                            db,
                            scan_run,
                            item_type="file",
                            item_name=filename,
                            source_identity=full_path,
                            change_type="failed",
                            status="failed",
                            message=job.last_error,
                        )
                        db.commit()
                        continue
                    if (
                        size is not None
                        and modified is not None
                        and self._metadata_unchanged(
                            job,
                            item_key,
                            size=size,
                            modified_ns=int(modified * 1_000_000_000),
                        )
                        and self._already_seen(
                            job,
                            item_key,
                            previous_seen.get(item_key, ""),
                        )
                    ):
                        if bulk_item is not None:
                            self._finish_source_item(
                                db,
                                bulk_item,
                                status="skipped",
                                error="远端文件元数据未变化",
                            )
                        self._record_event(
                            db,
                            scan_run,
                            item_type="file",
                            item_name=filename,
                            source_identity=full_path,
                            change_type="unchanged",
                            status="skipped",
                        )
                        db.commit()
                        continue
                    try:
                        content = self._read_limited_ftp(
                            ftp,
                            full_path,
                            filename=filename,
                        )
                    except Exception as error:
                        attempted += 1
                        job.last_error = (
                            str(error)
                            if isinstance(
                                error,
                                SourceSizeLimitExceeded,
                            )
                            else f"{filename}: {type(error).__name__}: {error}"
                        )
                        if bulk_item is not None:
                            self._finish_source_item(
                                db,
                                bulk_item,
                                status="failed",
                                error=job.last_error,
                                error_type="transient",
                            )
                        self._record_event(
                            db,
                            scan_run,
                            item_type="file",
                            item_name=filename,
                            source_identity=full_path,
                            change_type="failed",
                            status="failed",
                            message=job.last_error,
                        )
                        db.commit()
                        continue
                    digest = hashlib.sha256(content).hexdigest()
                    if self._already_seen(job, item_key, digest):
                        self._mark_file_metadata(
                            job,
                            item_key,
                            size=size or len(content),
                            modified_ns=int((modified or 0) * 1_000_000_000),
                            digest=digest,
                        )
                        if bulk_item is not None:
                            self._finish_source_item(
                                db,
                                bulk_item,
                                status="skipped",
                                error="远端文件摘要未变化",
                                digest=digest,
                            )
                        continue
                    previous_identity = self._renamed_from(
                        previous_seen,
                        item_key=item_key,
                        digest=digest,
                    )
                    change_type = (
                        "renamed"
                        if previous_identity
                        else "modified"
                        if item_key in previous_seen
                        else "added"
                    )
                    job.last_run_id = None
                    succeeded = self._ingest_file(
                        db,
                        job,
                        filename=filename,
                        content=content,
                        space_id=space_id,
                        source_object=full_path,
                        source_context={
                            "kind": "ftp",
                            "path": full_path,
                            "scan_run_id": (
                                scan_run.id if scan_run is not None else ""
                            ),
                            "defer_version_snapshot": scan_run is not None,
                        },
                    )
                    succeeded = self._succeeded_from_persisted_run(
                        db,
                        job,
                        succeeded,
                    )
                    attempted += 1
                    confirmation_pending = self._header_confirmation_pending(
                        job,
                        full_path,
                    )
                    self._record_event(
                        db,
                        scan_run,
                        item_type="file",
                        item_name=filename,
                        source_identity=full_path,
                        previous_source_identity=previous_identity.rsplit(":", 1)[-1]
                        if previous_identity
                        else "",
                        change_type=(
                            change_type
                            if succeeded or confirmation_pending
                            else "failed"
                        ),
                        status=(
                            "succeeded"
                            if succeeded
                            else "requires_confirmation"
                            if confirmation_pending
                            else "failed"
                        ),
                        ingestion_run_id=job.last_run_id,
                        message=job.last_error if not succeeded else "",
                        details={"digest": digest},
                    )
                    if succeeded:
                        self._mark_seen(job, item_key, digest)
                        self._mark_file_metadata(
                            job,
                            item_key,
                            size=size or len(content),
                            modified_ns=int((modified or 0) * 1_000_000_000),
                            digest=digest,
                        )
                        db.commit()
                        processed += 1
                        if bulk_item is not None:
                            self._finish_source_item(
                                db,
                                bulk_item,
                                status="succeeded",
                                digest=digest,
                            )
                    elif confirmation_pending:
                        if bulk_item is not None:
                            self._finish_source_item(
                                db,
                                bulk_item,
                                status="skipped",
                                error=job.last_error,
                                error_type="validation",
                                digest=digest,
                            )
                    elif bulk_item is not None:
                        self._finish_source_item(
                            db,
                            bulk_item,
                            status="failed",
                            error=job.last_error or "远端文件入库失败",
                            error_type="transient",
                            digest=digest,
                        )
                    if attempted >= AUTO_SCAN_MAX_FILES_PER_RUN:
                        complete_snapshot = False
                        break
                if complete_snapshot and not self._is_cancelled(job.id):
                    self._reconcile_missing_objects(
                        db,
                        job,
                        active_source_objects=active_source_objects,
                        item_type="file",
                        scan_run=scan_run,
                        space_id=space_id,
                    )
                self._set_remote_queue_state(
                    job,
                    discovered=len(candidates),
                    processed=visited,
                    failed=max(0, attempted - processed),
                )
            finally:
                ftp.quit()

    def _scan_database(
        self,
        db,
        job: AutoScanJob,
        source: DataSource,
        space_id: str,
        *,
        scan_run: AutoScanRun | None = None,
    ) -> None:
        config = resolved_source_config(source)
        source_type = source.source_type
        if source_type not in {"mysql", "postgres", "postgresql"}:
            raise ValueError("数据库扫描需要 MySQL 或 PostgreSQL 数据源")
        table_names = configured_table_names(config)
        if not table_names and job.routing_mode != "routes":
            raise ValueError("请选择要同步的数据库表")
        job.scan_state = {
            **(job.scan_state or {}),
            "unchanged": False,
        }
        state = dict(job.scan_state or {})
        table_cursors = dict(state.get("table_cursors") or {})
        last_full_snapshots = dict(state.get("last_full_snapshots") or {})
        source_url = database_url(source_type, config)
        source_engine_options: dict[str, Any] = {
            "pool_pre_ping": True,
        }
        if source_url.startswith("sqlite"):
            source_engine_options["connect_args"] = {"check_same_thread": False}
        else:
            source_engine_options.update(
                {
                    "pool_size": 2,
                    "max_overflow": 1,
                    "pool_timeout": 30,
                    "pool_recycle": 1800,
                    "pool_use_lifo": True,
                }
            )
            if source_url.startswith("mysql"):
                source_engine_options["connect_args"] = {
                    "connect_timeout": min(
                        30,
                        DATABASE_SOURCE_QUERY_TIMEOUT_SECONDS,
                    ),
                    "read_timeout": DATABASE_SOURCE_QUERY_TIMEOUT_SECONDS,
                    "write_timeout": DATABASE_SOURCE_QUERY_TIMEOUT_SECONDS,
                }
            elif source_url.startswith("postgresql"):
                source_engine_options["connect_args"] = {
                    "connect_timeout": min(
                        30,
                        DATABASE_SOURCE_QUERY_TIMEOUT_SECONDS,
                    ),
                    "options": (
                        "-c statement_timeout="
                        f"{DATABASE_SOURCE_QUERY_TIMEOUT_SECONDS * 1000}"
                    ),
                }
        engine = create_engine(source_url, **source_engine_options)
        snapshots: list[dict[str, Any]] = []
        schema_name = str(config.get("schema_name") or "").strip()
        available_tables: set[str] = set()
        bulk_batch: BulkBatch | None = None
        bulk_items: dict[str, BulkBatchItem] = {}
        outcomes: dict[str, tuple[str, str, dict[str, Any]]] = {}
        try:
            with engine.connect() as connection:
                inspector = sqlalchemy_inspect(engine)
                available_tables = {
                    *inspector.get_table_names(schema=schema_name or None),
                    *inspector.get_view_names(schema=schema_name or None),
                }
                if not table_names and job.routing_mode == "routes":
                    table_names = sorted(
                        available_tables,
                        key=lambda value: str(value).casefold(),
                    )
                if not table_names:
                    raise ValueError("数据库中未发现可同步的表或视图")
                previous_batch = self._active_source_batch(
                    db,
                    space_id=space_id,
                    job_id=job.id,
                    batch_type="source_database_scan",
                )
                if previous_batch is not None:
                    previous_batch.cancel_requested = True
                    previous_batch.summary = {
                        **(previous_batch.summary or {}),
                        "status_reason": "扫描代次已开始新的发现",
                    }
                    refresh_batch_state(
                        db,
                        previous_batch,
                        status_reason="已被新的完整发现代次取代",
                    )
                bulk_batch = create_bulk_batch(
                    db,
                    batch_type="source_database_scan",
                    space_id=space_id,
                    created_by="system:auto-scan",
                    source_type=source_type,
                    source_id=job.id,
                    target_type="dataset" if job.dataset_id else "routes",
                    target_id=job.dataset_id or job.source_id,
                    config={
                        "item_kind": "source_database_table",
                        "schema_name": schema_name,
                    },
                )
                append_bulk_items(
                    db,
                    bulk_batch,
                    [
                        {
                            "kind": "source_database_table",
                            "idempotency_key": (
                                "database:"
                                + hashlib.sha256(
                                    f"{schema_name}.{table_name}".encode(
                                        "utf-8"
                                    )
                                ).hexdigest()
                            ),
                            "position": index,
                            "source_kind": "database",
                            "source_id": source.id,
                            "source_object": (
                                f"{schema_name}.{table_name}"
                                if schema_name
                                else table_name
                            ),
                            "filename": table_name,
                            "status": "queued",
                            "upload_complete": True,
                            "approval_state": "not_required",
                            "item_metadata": {
                                "schema_name": schema_name,
                                "table_name": table_name,
                            },
                        }
                        for index, table_name in enumerate(table_names, start=1)
                    ],
                )
                db.commit()
                bulk_items = {
                    item.source_object: item
                    for item in self._source_batch_items(db, bulk_batch.id)
                }
                terminal_item_statuses = {
                    "succeeded",
                    "failed",
                    "cancelled",
                    "skipped",
                }
                finished_source_objects = {
                    source_object
                    for source_object, item in bulk_items.items()
                    if item.status in terminal_item_statuses
                }
                for table_name in table_names:
                    if self._is_cancelled(job.id):
                        return
                    source_object = (
                        f"{schema_name}.{table_name}" if schema_name else table_name
                    )
                    if source_object in finished_source_objects:
                        continue
                    if table_name not in available_tables:
                        snapshots.append(
                            {
                                "table_name": table_name,
                                "source_object": (
                                    f"{schema_name}.{table_name}"
                                    if schema_name
                                    else table_name
                                ),
                                "missing": True,
                                "error": "源端表或视图已不存在",
                            }
                        )
                        continue
                    try:
                        primary_keys = [
                            str(item)
                            for item in (
                                inspector.get_pk_constraint(
                                    table_name,
                                    schema=schema_name or None,
                                )
                                or {}
                            ).get("constrained_columns", [])
                        ]
                        columns = [
                            {
                                "name": str(item["name"]),
                                "type": str(item.get("type") or ""),
                                "nullable": bool(item.get("nullable", True)),
                                "primary_key": str(item["name"]) in primary_keys,
                            }
                            for item in inspector.get_columns(
                                table_name,
                                schema=schema_name or None,
                            )
                        ]
                        schema_fingerprint = hashlib.sha256(
                            json.dumps(
                                {
                                    "columns": columns,
                                    "primary_keys": primary_keys,
                                },
                                ensure_ascii=False,
                                sort_keys=True,
                                default=str,
                            ).encode("utf-8")
                        ).hexdigest()[:24]
                        if source_object in bulk_items:
                            bulk_items[source_object].item_metadata = {
                                **dict(
                                    bulk_items[source_object].item_metadata
                                    or {}
                                ),
                                "schema_fingerprint": schema_fingerprint,
                                "columns": [
                                    str(item["name"]) for item in columns
                                ],
                                "primary_keys": primary_keys,
                            }
                        configured_sync_mode = (
                            str(config.get("sync_mode") or "full").strip().lower()
                        )
                        watermark_column = str(
                            config.get("watermark_column") or ""
                        ).strip()
                        if job.routing_mode == "routes":
                            target_context = resolve_scan_target(
                                db,
                                job=job,
                                file_type="csv",
                                filename=f"{source_object}.csv",
                                table_name=source_object,
                            )
                        else:
                            if not job.dataset_id:
                                raise LookupError("数据库同步目标数据集不存在")
                            target_context = {
                                "dataset_id": job.dataset_id,
                                "template_code": job.template_code,
                                "target_table_id": job.target_table_id or "",
                                "matching_strategy": (
                                    "fixed"
                                    if job.target_table_id
                                    else "schema_match"
                                ),
                                "reason": "扫描任务目标配置",
                            }
                        target_dataset = db.get(
                            Dataset,
                            target_context["dataset_id"],
                        )
                        if target_dataset is None:
                            raise LookupError("数据库同步目标数据集不存在")
                        prior_table: DatasetTable | None = None
                        mapped = dict(
                            state.get("source_tables") or {}
                        ).get(source_object)
                        if isinstance(mapped, dict) and mapped.get("table_id"):
                            prior_table = db.get(
                                DatasetTable,
                                str(mapped["table_id"]),
                            )
                        if prior_table is None:
                            prior_table = next(
                                (
                                    item
                                    for item in tables_for_dataset(
                                        db,
                                        target_dataset.id,
                                        create_default=False,
                                    )
                                    if str(
                                        (item.source_metadata or {}).get(
                                            "source_identity"
                                        )
                                        or ""
                                    )
                                    == (
                                        f"{source.id}\0{source_object}\0"
                                    )
                                ),
                                None,
                            )
                        cursor_key = (
                            f"{prior_table.id}:{source_object}"
                            if prior_table is not None
                            else source_object
                        )
                        last_full_at = (
                            last_full_snapshots.get(cursor_key)
                            or last_full_snapshots.get(source_object)
                        )
                        full_due = self._full_snapshot_due(last_full_at)
                        incremental = bool(
                            configured_sync_mode == "incremental"
                            and watermark_column
                            and primary_keys
                            and not full_due
                        )
                        cursor = (
                            str(table_cursors.get(cursor_key) or "")
                            or str(table_cursors.get(source_object) or "")
                            or str(config.get("initial_cursor") or "")
                        )
                        query_config = {
                            **config,
                            "table_name": table_name,
                            "sync_mode": ("incremental" if incremental else "full"),
                            "watermark_column": watermark_column,
                            "initial_cursor": cursor,
                        }
                        query = (
                            database_incremental_query(
                                engine,
                                query_config,
                                cursor=cursor,
                            )
                            if incremental
                            else database_source_query(engine, query_config)
                        )
                        if not incremental and primary_keys:
                            quote = engine.dialect.identifier_preparer.quote
                            query = (
                                f"{query} ORDER BY "
                                + ", ".join(quote(item) for item in primary_keys)
                            )
                        if not query.lower().startswith("select"):
                            raise ValueError("数据库扫描只允许配置 SELECT 查询")
                        column_names = sorted(
                            str(column["name"]) for column in columns
                        )
                        snapshots.append(
                            {
                                "table_name": table_name,
                                "source_object": source_object,
                                "dataset_id": target_context["dataset_id"],
                                "template_code": target_context[
                                    "template_code"
                                ],
                                "target_table_id": target_context[
                                    "target_table_id"
                                ],
                                "matching_strategy": target_context[
                                    "matching_strategy"
                                ],
                                "prior_table_id": (
                                    prior_table.id
                                    if prior_table is not None
                                    else ""
                                ),
                                "cursor_key": cursor_key,
                                "columns": columns,
                                "primary_keys": primary_keys,
                                "column_names": column_names,
                                "query": query,
                                "needs_read": True,
                                "incremental": incremental,
                                "watermark_column": watermark_column,
                                "cursor_before": cursor,
                            }
                        )
                    except Exception as error:
                        snapshots.append(
                            {
                                "table_name": table_name,
                                "source_object": source_object,
                                "error": f"{type(error).__name__}: {error}",
                            }
                        )
        finally:
            pass

        base_dataset = db.get(Dataset, job.dataset_id) if job.dataset_id else None
        if job.routing_mode != "routes" and base_dataset is None:
            raise LookupError("数据库同步模板数据集不存在")

        def cleanup_staged_files() -> None:
            for item in snapshots:
                staged = item.pop("content_path", None)
                if staged:
                    Path(str(staged)).unlink(missing_ok=True)

        def cancel_database_batch() -> None:
            cleanup_staged_files()
            for bulk_item in bulk_items.values():
                if bulk_item.status in {
                    "queued",
                    "waiting_capacity",
                    "running",
                }:
                    self._finish_source_item(
                        db,
                        bulk_item,
                        status="cancelled",
                        error="扫描任务已取消",
                        error_type="cancelled",
                    )
            if bulk_batch is not None:
                bulk_batch.cancel_requested = True
                refresh_batch_state(
                    db,
                    bulk_batch,
                    status_reason="扫描任务已取消",
                )
                db.commit()
            engine.dispose()

        active_source_objects: set[str] = set(finished_source_objects)
        terminal_item_statuses = {
            "succeeded",
            "failed",
            "cancelled",
            "skipped",
        }

        def finish_database_item(
            source_object: str,
            *,
            status: str,
            error: str = "",
            error_type: str = "",
            checkpoint: dict[str, Any] | None = None,
        ) -> None:
            outcomes[source_object] = (
                status,
                error,
                dict(checkpoint or {}),
            )
            item = bulk_items.get(source_object)
            if item is not None and item.status not in terminal_item_statuses:
                self._finish_source_item(
                    db,
                    item,
                    status=status,
                    error=error,
                    error_type=error_type,
                    digest=str((checkpoint or {}).get("digest") or ""),
                )
                if checkpoint:
                    item.checkpoint = {
                        **(item.checkpoint or {}),
                        **checkpoint,
                    }
            db.commit()

        state = dict(job.scan_state or {})
        table_schemas = dict(state.get("table_schemas") or {})
        routed_dataset_ids = set(state.get("route_dataset_ids") or [])
        reconcile_allowed = True
        if scan_run is not None:
            scan_run.discovered_count = len(table_names)
        for snapshot in snapshots:
            if self._is_cancelled(job.id):
                cancel_database_batch()
                return
            source_object = str(snapshot["source_object"])
            is_missing = bool(snapshot.get("missing"))
            bulk_item = bulk_items.get(source_object)
            if (
                bulk_item is not None
                and bulk_item.status in terminal_item_statuses
            ):
                active_source_objects.add(source_object)
                continue
            if bulk_item is not None:
                bulk_item.status = "running"
                bulk_item.started_at = bulk_item.started_at or utc_now()
                bulk_item.heartbeat_at = utc_now()
                if bulk_batch is not None and bulk_batch.status == "queued":
                    bulk_batch.status = "running"
                    bulk_batch.started_at = bulk_batch.started_at or utc_now()
                db.commit()
            if not is_missing:
                active_source_objects.add(source_object)
            if snapshot.get("error"):
                if not is_missing:
                    reconcile_allowed = False
                finish_database_item(
                    source_object,
                    status="failed",
                    error=str(snapshot["error"]),
                    error_type="validation" if is_missing else "transient",
                )
                self._record_event(
                    db,
                    scan_run,
                    item_type="table",
                    item_name=str(snapshot["table_name"]),
                    source_identity=source_object,
                    change_type="failed",
                    status="failed",
                    message=str(snapshot["error"]),
                )
                continue
            if snapshot.get("needs_read"):
                try:
                    materialized = _materialize_database_table(
                        engine,
                        query=str(snapshot["query"]),
                        column_names=list(snapshot["column_names"]),
                        watermark_column=str(
                            snapshot.get("watermark_column") or ""
                        ),
                        cursor=str(snapshot.get("cursor_before") or ""),
                        incremental=bool(snapshot.get("incremental")),
                        cancel_check=lambda: self._is_cancelled(job.id),
                    )
                except InterruptedError:
                    cancel_database_batch()
                    return
                except Exception as error:
                    reconcile_allowed = False
                    message = f"{type(error).__name__}: {error}"
                    finish_database_item(
                        source_object,
                        status="failed",
                        error=message,
                        error_type="transient",
                    )
                    self._record_event(
                        db,
                        scan_run,
                        item_type="table",
                        item_name=str(snapshot["table_name"]),
                        source_identity=source_object,
                        change_type="failed",
                        status="failed",
                        message=message,
                    )
                    continue
                snapshot.update(materialized)
                snapshot["needs_read"] = False
            staged_path = snapshot.pop("content_path", None)
            content = (
                Path(str(staged_path)).read_bytes()
                if staged_path
                else bytes(snapshot.get("content") or b"")
            )
            if staged_path:
                Path(str(staged_path)).unlink(missing_ok=True)
            preview_rows = list(snapshot.get("preview_rows") or [])
            row_count = int(snapshot.get("row_count") or 0)
            first_row = dict(
                snapshot.get("first_row")
                or (preview_rows[0] if preview_rows else {})
            )
            digest = str(
                snapshot.get("digest")
                or hashlib.sha256(content).hexdigest()
            )
            columns = list(snapshot["columns"])
            primary_keys = list(snapshot["primary_keys"])
            incremental = bool(snapshot.get("incremental"))
            if incremental:
                reconcile_allowed = False
            watermark_column = str(snapshot.get("watermark_column") or "")
            cursor_before = str(snapshot.get("cursor_before") or "")
            cursor_after = str(snapshot.get("cursor_after") or "")
            dataset_id = str(snapshot.get("dataset_id") or job.dataset_id or "")
            template_code = str(snapshot.get("template_code") or job.template_code)
            dataset = db.get(Dataset, dataset_id)
            if dataset is None:
                raise LookupError("数据库同步目标数据集不存在")
            if job.routing_mode == "routes":
                routed_dataset_ids.add(dataset_id)
            if template_code == "auto":
                template_code = "tabular_standard"
            column_names = sorted(str(column["name"]) for column in columns)
            table_inspection = {
                "file_type": "csv",
                "media_type": "text/csv",
                "columns": column_names,
                "rows": preview_rows,
                "metadata": {},
                "warnings": [],
            }
            table, table_action, table_match_reason = (
                match_or_create_dataset_table(
                    db,
                    dataset=dataset,
                    inspection=table_inspection,
                    filename=f"{source_object}.csv",
                    template_code=template_code,
                    source_object=source_object,
                    source_id=source.id,
                    explicit_table_id=(
                        str(snapshot.get("target_table_id") or "")
                        or None
                    ),
                    ambiguous_policy="first",
                    source_kind_override="database_table",
                    reuse_existing_source=True,
                )
            )
            dataset = lock_dataset_for_write(db, dataset.id) or dataset
            if not list(table.upsert_keys or []) and primary_keys:
                usable_keys = [
                    key
                    for key in primary_keys
                    if not row_count or key in first_row
                ]
                if usable_keys:
                    table.upsert_keys = usable_keys
                    db.commit()
            cursor_key = str(
                snapshot.get("cursor_key")
                or f"{table.id}:{source_object}"
            )
            cursor_key = f"{table.id}:{source_object}"
            current_state = dict(job.scan_state or {})
            table_ids = list(current_state.get("table_ids") or [])
            if table.id not in table_ids:
                table_ids.append(table.id)
            source_table_maps = dict(
                current_state.get("source_table_maps") or {}
            )
            source_table_maps[source_object] = [
                {
                    "dataset_id": dataset.id,
                    "table_id": table.id,
                    "table_name": table.display_name,
                    "source_object": source_object,
                    "table_action": table_action,
                    "table_match_reason": table_match_reason,
                }
            ]
            source_tables = dict(current_state.get("source_tables") or {})
            source_tables[source_object] = {
                "dataset_id": dataset.id,
                "table_id": table.id,
                "table_name": table.display_name,
                "schema_signature": table.schema_signature,
                "table_action": table_action,
                "last_seen_at": utc_now().isoformat(),
            }
            current_state.update(
                {
                    "table_ids": table_ids,
                    "source_table_maps": source_table_maps,
                    "source_tables": source_tables,
                }
            )
            job.scan_state = current_state
            previous_schema_key = str(
                snapshot.get("cursor_key") or source_object
            )
            previous = (
                table_schemas.get(previous_schema_key)
                if isinstance(
                    table_schemas.get(previous_schema_key),
                    dict,
                )
                else table_schemas.get(source_object)
                if isinstance(table_schemas.get(source_object), dict)
                else {}
            )
            previous_columns = {str(item) for item in previous.get("columns", [])}
            previous_pks = [str(item) for item in previous.get("primary_keys", [])]
            removed_columns = (
                sorted(previous_columns - set(column_names)) if previous_columns else []
            )
            schema_changed = bool(
                previous_columns and previous_columns != set(column_names)
            ) or bool(previous_pks and previous_pks != primary_keys)
            if schema_changed:
                requires_remapping = bool(
                    removed_columns or (previous_pks and previous_pks != primary_keys)
                )
                message = (
                    "数据库表字段或主键发生变化，需要重新确认字段映射。"
                    if requires_remapping
                    else "数据库表新增字段，已标记数据集契约需要复核。"
                )
                self._record_event(
                    db,
                    scan_run,
                    item_type="table",
                    item_name=str(snapshot["table_name"]),
                    source_identity=source_object,
                    change_type="schema_changed",
                    status="warning",
                    table_id=table.id,
                    table_name=table.display_name,
                    table_action=table_action,
                    message=message,
                    details={
                        "removed_columns": removed_columns,
                        "primary_keys_before": previous_pks,
                        "primary_keys_after": primary_keys,
                        "table_id": table.id,
                    },
                )
                metadata = dict(table.source_metadata or {})
                metadata.update(
                    {
                        "schema_review_required": requires_remapping,
                        "schema_warning": message,
                    }
                )
                table.source_metadata = metadata
            table_schemas[cursor_key] = {
                "columns": column_names,
                "primary_keys": primary_keys,
            }
            current = dict(job.scan_state or {})
            current["table_schemas"] = table_schemas
            if schema_changed:
                schema_review = dict(
                    current.get("schema_review_required") or {}
                )
                schema_review[cursor_key] = bool(
                    removed_columns
                    or (previous_pks and previous_pks != primary_keys)
                )
                current["schema_review_required"] = schema_review
            job.scan_state = current
            db.commit()
            item_key = f"database:{job.id}:{table.id}:{source_object}"
            if row_count == 0:
                if incremental:
                    self._record_event(
                        db,
                        scan_run,
                        item_type="table",
                        item_name=str(snapshot["table_name"]),
                        source_identity=source_object,
                        change_type="unchanged",
                        status="skipped",
                    )
                    db.commit()
                    finish_database_item(
                        source_object,
                        status="skipped",
                        error="增量同步无新增数据",
                        checkpoint={
                            "incremental": True,
                            "cursor_after": cursor_after,
                        },
                    )
                    continue
                empty_digest = hashlib.sha256(
                    f"[]:{source_object}".encode("utf-8")
                ).hexdigest()
                if self._already_seen(job, item_key, empty_digest):
                    self._record_event(
                        db,
                        scan_run,
                        item_type="table",
                        item_name=str(snapshot["table_name"]),
                        source_identity=source_object,
                        change_type="unchanged",
                        status="skipped",
                    )
                    finish_database_item(
                        source_object,
                        status="skipped",
                        error="表快照未变化",
                        checkpoint={"digest": empty_digest},
                    )
                    continue
                self._clear_source_object_snapshot(
                    db,
                    job,
                    source_id=source.id,
                    source_object=source_object,
                    dataset_id=dataset.id,
                    space_id=space_id,
                    scan_run=scan_run,
                )
                existed_before = item_key in (job.scan_state or {}).get(
                    "seen",
                    {},
                )
                self._mark_seen(job, item_key, empty_digest)
                self._record_event(
                    db,
                    scan_run,
                    item_type="table",
                    item_name=str(snapshot["table_name"]),
                    source_identity=source_object,
                    change_type="modified" if existed_before else "added",
                    status="succeeded",
                )
                db.commit()
                finish_database_item(
                    source_object,
                    status="succeeded",
                    checkpoint={"row_count": 0, "digest": empty_digest},
                )
                continue
            if not incremental and (
                self._already_seen(job, item_key, digest)
                or self._latest_database_digest_matches(
                    db,
                    job,
                    source_object=source_object,
                    digest=digest,
                    dataset_id=dataset_id,
                    table_id=table.id,
                )
            ):
                self._mark_seen(job, item_key, digest)
                job.scan_state = {
                    **dict(job.scan_state or {}),
                    "unchanged": True,
                }
                self._record_event(
                    db,
                    scan_run,
                    item_type="table",
                    item_name=str(snapshot["table_name"]),
                    source_identity=source_object,
                    change_type="unchanged",
                    status="skipped",
                    ingestion_run_id=job.last_run_id,
                )
                db.commit()
                finish_database_item(
                    source_object,
                    status="skipped",
                    error="表快照未变化",
                    checkpoint={"digest": digest},
                )
                continue
            filename = f"{job.id}_{int(time.time())}.csv"
            seen_before = dict((job.scan_state or {}).get("seen", {}))
            previous_identity = self._renamed_from(
                seen_before,
                item_key=item_key,
                digest=digest,
            )
            change_type = (
                "modified"
                if incremental
                else "renamed"
                if previous_identity
                else "modified"
                if item_key in seen_before
                else "added"
            )
            run = self._ingest(
                db,
                job,
                filename=filename,
                content=content,
                space_id=space_id,
                dataset_id=dataset_id,
                table_id=table.id,
                matching_strategy="fixed",
                template_code=template_code,
                source_object=source_object,
                source_context={
                    "kind": "database",
                    "table_name": source_object,
                    "schema_name": schema_name,
                    "primary_key_fields": primary_keys,
                    "dedupe_scope": source_object,
                    "table_digest": digest,
                    "columns": columns,
                    "incremental": incremental,
                    "watermark_column": watermark_column,
                    "cursor_before": cursor_before,
                    "cursor_after": cursor_after,
                    "scan_run_id": scan_run.id if scan_run is not None else "",
                    "defer_version_snapshot": scan_run is not None,
                },
                replace_source_object=not incremental,
                dedupe_existing_file=False,
            )
            self._record_event(
                db,
                scan_run,
                item_type="table",
                item_name=str(snapshot["table_name"]),
                source_identity=source_object,
                previous_source_identity=previous_identity.rsplit(":", 1)[-1]
                if previous_identity
                else "",
                change_type=change_type if run.status == "success" else "failed",
                status="succeeded" if run.status == "success" else "failed",
                ingestion_run_id=run.id,
                table_id=table.id,
                table_name=table.display_name,
                table_action=table_action,
                message=run.error_message,
                details={"digest": digest, "columns": columns},
            )
            if run.status == "success":
                self._mark_seen(job, item_key, digest)
                current_state = dict(job.scan_state or {})
                if incremental:
                    current_state["table_cursors"] = {
                        **dict(current_state.get("table_cursors") or {}),
                        cursor_key: cursor_after,
                    }
                else:
                    current_state["last_full_snapshots"] = {
                        **dict(current_state.get("last_full_snapshots") or {}),
                        cursor_key: utc_now().isoformat(),
                    }
                    current_state["table_cursors"] = {
                        **dict(current_state.get("table_cursors") or {}),
                        cursor_key: cursor_after if watermark_column else "",
                    }
                current_state["unchanged"] = False
                source_tables = dict(
                    current_state.get("source_tables") or {}
                )
                source_tables[source_object] = {
                    **dict(source_tables.get(source_object) or {}),
                    "dataset_id": dataset_id,
                    "table_id": table.id,
                    "table_name": table.display_name,
                    "schema_signature": table.schema_signature,
                    "table_action": table_action,
                    "last_seen_at": utc_now().isoformat(),
                }
                current_state["source_tables"] = source_tables
                job.scan_state = current_state
                db.commit()
                finish_database_item(
                    source_object,
                    status="succeeded",
                    checkpoint={
                        "digest": digest,
                        "row_count": row_count,
                        "incremental": incremental,
                        "cursor_before": cursor_before,
                        "cursor_after": cursor_after,
                        "table_id": table.id,
                    },
                )
            else:
                finish_database_item(
                    source_object,
                    status="failed",
                    error=run.error_message or f"入库状态：{run.status}",
                    error_type="transient",
                    checkpoint={
                        "digest": digest,
                        "row_count": row_count,
                    },
                )
        job.scan_state = {
            **(job.scan_state or {}),
            "route_dataset_ids": sorted(routed_dataset_ids),
        }
        if reconcile_allowed and not self._is_cancelled(job.id):
            self._reconcile_missing_objects(
                db,
                job,
                active_source_objects=active_source_objects,
                item_type="table",
                scan_run=scan_run,
                space_id=space_id,
            )
        if bulk_batch is not None:
            for source_object, bulk_item in bulk_items.items():
                status, error, checkpoint = outcomes.get(
                    source_object,
                    ("failed", "表读取未产生可提交结果", {}),
                )
                if bulk_item.status in {"queued", "waiting_capacity"}:
                    self._finish_source_item(
                        db,
                        bulk_item,
                        status=status,
                        error=error,
                        error_type=(
                            "transient"
                            if status == "failed"
                            else ""
                        ),
                    )
                    if checkpoint:
                        bulk_item.checkpoint = {
                            **(bulk_item.checkpoint or {}),
                            **checkpoint,
                        }
            refresh_batch_state(
                db,
                bulk_batch,
                status_reason=(
                    "存在失败表项"
                    if any(
                        outcome[0] == "failed"
                        for outcome in outcomes.values()
                    )
                    else ""
                ),
            )
            db.commit()
        engine.dispose()
        cleanup_staged_files()

    def _scan_api(
        self,
        db,
        job: AutoScanJob,
        source: DataSource,
        space_id: str,
        *,
        scan_run: AutoScanRun | None = None,
    ) -> None:
        config = resolved_source_config(source)
        if self._is_cancelled(job.id):
            return
        state = dict(job.scan_state or {})
        api_state = dict(state.get("api") or {})
        previous_etag = str(api_state.get("etag") or "")
        previous_last_modified = str(api_state.get("last_modified") or "")
        continuation_page = int(api_state.get("continuation_page") or 0)
        continuation_url = str(api_state.get("continuation_url") or "")
        starting_new_generation = continuation_page <= 0
        generation = int(api_state.get("generation") or 0) + (
            1 if starting_new_generation else 0
        )
        active_page_objects = {
            str(value)
            for value in (
                api_state.get("active_page_objects") or []
                if not starting_new_generation
                else []
            )
            if str(value).strip()
        }
        if starting_new_generation:
            api_state = {
                "generation": generation,
                "active_page_objects": [],
                "schema_digest": str(api_state.get("schema_digest") or ""),
            }
        request_config = {
            **config,
            "continuation_page": continuation_page
            or int(config.get("start_page") or 1),
        }
        if continuation_url:
            request_config["continuation_url"] = continuation_url
        conditional_headers = dict(config.get("headers") or {})
        if starting_new_generation and previous_etag:
            conditional_headers["If-None-Match"] = previous_etag
            request_config["if_none_match"] = previous_etag
        if starting_new_generation and previous_last_modified:
            conditional_headers["If-Modified-Since"] = previous_last_modified
            request_config["if_modified_since"] = previous_last_modified
        request_config["headers"] = conditional_headers
        api_url = str(config.get("url") or source.name)
        completed = False
        for page in iter_api_source_pages(
            request_config,
            source_name=source.name,
        ):
            if self._is_cancelled(job.id):
                return
            filename = str(page.get("filename") or f"{source.name}.csv")
            content = bytes(page.get("content") or b"")
            page_number = int(page.get("page_number") or 1)
            response_metadata = dict(page.get("metadata") or {})
            for metadata_key in ("etag", "last_modified", "final_url"):
                if (
                    response_metadata.get(metadata_key)
                    and not api_state.get(metadata_key)
                ):
                    api_state[metadata_key] = response_metadata[metadata_key]
            item_key = f"api:{source.id}:{api_url}:page:{page_number}"
            source_object = f"{api_url}#page={page_number:06d}"
            digest = hashlib.sha256(content).hexdigest()
            if response_metadata.get("not_modified"):
                api_state.update(
                    {
                        "etag": response_metadata.get("etag", ""),
                        "last_modified": response_metadata.get(
                            "last_modified",
                            "",
                        ),
                        "has_more": False,
                        "completed": True,
                        "completed_at": utc_now().isoformat(),
                    }
                )
                state = dict(job.scan_state or {})
                state["api"] = api_state
                job.scan_state = state
                self._record_event(
                    db,
                    scan_run,
                    item_type="api",
                    item_name=source.name,
                    source_identity=api_url,
                    change_type="unchanged",
                    status="skipped",
                    message="ETag 或 Last-Modified 未变化。",
                )
                db.commit()
                return
            previous_schema = str(api_state.get("schema_digest") or "")
            current_schema = str(
                response_metadata.get("schema_digest") or ""
            )
            if (
                previous_schema
                and current_schema
                and previous_schema != current_schema
            ):
                self._record_event(
                    db,
                    scan_run,
                    item_type="api",
                    item_name=source.name,
                    source_identity=source_object,
                    change_type="schema_changed",
                    status="warning",
                    message="API 返回字段结构发生变化，需要复核数据集契约。",
                    details={
                        "schema_digest_before": previous_schema,
                        "schema_digest_after": current_schema,
                    },
                )
            row_count = int(page.get("row_count") or 0)
            succeeded = True
            if row_count > 0:
                if self._already_seen(job, item_key, digest):
                    active_page_objects.add(source_object)
                    self._record_event(
                        db,
                        scan_run,
                        item_type="api",
                        item_name=source.name,
                        source_identity=source_object,
                        change_type="unchanged",
                        status="skipped",
                    )
                else:
                    job.last_run_id = None
                    succeeded = self._ingest_file(
                        db,
                        job,
                        filename=filename,
                        content=content,
                        space_id=space_id,
                        source_object=source_object,
                        source_context={
                            "kind": "api",
                            "url": api_url,
                            "page_number": page_number,
                            "page_digest": response_metadata.get(
                                "page_digest",
                                "",
                            ),
                            "scan_run_id": (
                                scan_run.id if scan_run is not None else ""
                            ),
                            "defer_version_snapshot": scan_run is not None,
                        },
                    )
                    succeeded = self._succeeded_from_persisted_run(
                        db,
                        job,
                        succeeded,
                    )
                    confirmation_pending = self._header_confirmation_pending(
                        job,
                        source_object,
                    )
                    self._record_event(
                        db,
                        scan_run,
                        item_type="api",
                        item_name=source.name,
                        source_identity=source_object,
                        change_type=(
                            "modified"
                            if succeeded or confirmation_pending
                            else "failed"
                        ),
                        status=(
                            "succeeded"
                            if succeeded
                            else "requires_confirmation"
                            if confirmation_pending
                            else "failed"
                        ),
                        ingestion_run_id=job.last_run_id,
                        message=job.last_error if not succeeded else "",
                        details=response_metadata,
                    )
                    if succeeded:
                        self._mark_seen(job, item_key, digest)
                        active_page_objects.add(source_object)
            elif page_number == 1:
                self._record_event(
                    db,
                    scan_run,
                    item_type="api",
                    item_name=source.name,
                    source_identity=source_object,
                    change_type="modified",
                    status="succeeded",
                    message="接口正常返回空数据。",
                )
            if not succeeded:
                api_state.update(
                    {
                        "generation": generation,
                        "continuation_page": page_number,
                        "continuation_url": continuation_url or api_url,
                        "active_page_objects": sorted(active_page_objects),
                        "has_more": True,
                        "completed": False,
                    }
                )
                state = dict(job.scan_state or {})
                state["api"] = api_state
                job.scan_state = state
                db.commit()
                return
            completed = bool(page.get("completed"))
            api_state.update(
                {
                    "generation": generation,
                    "active_page_objects": sorted(active_page_objects),
                    "schema_digest": current_schema
                    or api_state.get("schema_digest", ""),
                    "last_page_number": page_number,
                    "has_more": not completed,
                    "completed": completed,
                }
            )
            if not completed:
                api_state["continuation_page"] = int(
                    page.get("continuation_page") or page_number + 1
                )
                api_state["continuation_url"] = str(
                    page.get("continuation_url") or continuation_url or api_url
                )
            else:
                api_state.pop("continuation_page", None)
                api_state.pop("continuation_url", None)
                api_state["completed_at"] = utc_now().isoformat()
            state = dict(job.scan_state or {})
            state["api"] = api_state
            job.scan_state = state
            if not completed and bool(page.get("has_more")):
                job.next_scan_at = utc_now() + timedelta(seconds=1)
            db.commit()
            if not completed and bool(page.get("has_more")):
                return
        if completed:
            self._reconcile_missing_objects(
                db,
                job,
                active_source_objects=active_page_objects,
                item_type="api",
                scan_run=scan_run,
                space_id=space_id,
            )
            api_state = {
                **dict((job.scan_state or {}).get("api") or {}),
                "etag": str(
                    (job.scan_state or {})
                    .get("api", {})
                    .get("etag", "")
        ),
                "last_modified": str(
                    (job.scan_state or {})
                    .get("api", {})
                    .get("last_modified", "")
        ),
                "has_more": False,
                "completed": True,
                "completed_at": utc_now().isoformat(),
            }
            api_state.pop("continuation_page", None)
            api_state.pop("continuation_url", None)
            state = dict(job.scan_state or {})
            state["api"] = api_state
            job.scan_state = state
            db.commit()

    async def retry_event(
        self,
        scan_run_id: str,
        event_id: str,
        space_id: str,
        *,
        parse_plan: dict[str, Any] | None = None,
        sheet_plans: dict[str, dict[str, Any]] | list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        return await asyncio.to_thread(
            self._retry_event_sync,
            scan_run_id,
            event_id,
            space_id,
            parse_plan,
            sheet_plans,
        )

    def _retry_event_sync(
        self,
        scan_run_id: str,
        event_id: str,
        space_id: str,
        parse_plan: dict[str, Any] | None,
        sheet_plans: dict[str, dict[str, Any]] | list[dict[str, Any]] | None,
    ) -> dict[str, Any]:
        db = session_for_space(space_id)
        try:
            event = db.get(AutoScanEvent, event_id)
            scan_run = db.get(AutoScanRun, scan_run_id)
            if event is None or scan_run is None or event.scan_run_id != scan_run.id:
                raise LookupError("扫描事件不存在")
            if event.item_type != "file":
                raise ValueError("单项重试目前只支持文件扫描项")
            if event.status not in {
                "failed",
                "requires_confirmation",
                "retry_queued",
            }:
                raise ValueError("只有失败或等待确认的扫描项可以重试")
            job = db.get(AutoScanJob, scan_run.job_id)
            source = db.get(DataSource, scan_run.source_id)
            if job is None or source is None:
                raise LookupError("扫描任务或数据源不存在")
            filename = Path(event.item_name).name
            source_identity = event.source_identity
            content = b""
            source_context: dict[str, Any] = {}
            size: int | None = None
            modified_ns: int | None = None
            if job.scan_type == "local":
                allowed_roots = [
                    Path(item).expanduser().resolve()
                    for item in MCP_ALLOWED_ROOTS
                    if item
                ]
                path = Path(source_identity).expanduser().resolve()
                if not any(path.is_relative_to(root) for root in allowed_roots):
                    raise PermissionError("重试文件不在允许扫描范围内")
                if not path.is_file():
                    raise FileNotFoundError("源文件已不存在")
                if not self._file_is_stable(path):
                    raise ValueError("源文件仍在写入，请稍后重试")
                stat = path.stat()
                size = stat.st_size
                modified_ns = stat.st_mtime_ns
                content = self._read_local_file(path, filename=filename)
                source_context = {"kind": "file", "path": str(path)}
            elif job.scan_type == "sftp":
                import paramiko

                config = resolved_source_config(source)
                transport = paramiko.Transport(
                    (
                        str(config.get("host") or ""),
                        int(config.get("port") or 22),
                    )
                )
                private_key = str(config.get("private_key") or "")
                transport.connect(
                    username=str(config.get("username") or ""),
                    password=(
                        None if private_key else str(config.get("password") or "")
                    ),
                    pkey=load_sftp_private_key(private_key) if private_key else None,
                )
                client = paramiko.SFTPClient.from_transport(transport)
                try:
                    attr = client.stat(source_identity)
                    size = int(getattr(attr, "st_size", 0) or 0)
                    if size > MAX_UPLOAD_BYTES:
                        raise SourceSizeLimitExceeded(
                            self._oversized_file_error(filename, size)
                        )
                    modified_ns = int(
                        float(getattr(attr, "st_mtime", 0) or 0) * 1_000_000_000
                    )
                    with client.open(source_identity, "rb") as handle:
                        content = self._read_limited_stream(
                            handle,
                            filename=filename,
                        )
                finally:
                    client.close()
                    transport.close()
                source_context = {"kind": "sftp", "path": source_identity}
            elif job.scan_type == "ftp":
                config = resolved_source_config(source)
                ftp = FTP_TLS() if config.get("use_tls") else FTP()
                ftp.connect(
                    str(config.get("host") or ""),
                    int(config.get("port") or 21),
                    timeout=30,
                )
                ftp.login(
                    str(config.get("username") or "anonymous"),
                    str(config.get("password") or ""),
                )
                if isinstance(ftp, FTP_TLS):
                    ftp.prot_p()
                try:
                    content = self._read_limited_ftp(
                        ftp,
                        source_identity,
                        filename=filename,
                    )
                finally:
                    ftp.quit()
                size = len(content)
                source_context = {"kind": "ftp", "path": source_identity}
            else:
                raise ValueError("该数据源不支持单项文件重试")

            source_context["scan_run_id"] = (
                scan_run.id if scan_run is not None else ""
            )
            job.last_run_id = None
            succeeded = self._ingest_file(
                db,
                job,
                filename=filename,
                content=content,
                space_id=space_id,
                source_object=source_identity,
                source_context=source_context,
                parse_plan=parse_plan,
                sheet_plans=sheet_plans,
            )
            succeeded = self._succeeded_from_persisted_run(
                db,
                job,
                succeeded,
            )
            retry_count = int((event.details or {}).get("retry_count") or 0) + 1
            event.details = {
                **(event.details or {}),
                "retry_count": retry_count,
                "retried_at": utc_now().isoformat(),
            }
            event.ingestion_run_id = job.last_run_id
            pending = self._header_confirmation_pending(job, source_identity)
            if succeeded:
                event.status = "succeeded"
                event.message = ""
                item_key = (
                    f"local:{source_identity}"
                    if job.scan_type == "local"
                    else f"{job.scan_type}:{resolved_source_config(source).get('host')}:{source_identity}"
                )
                digest = hashlib.sha256(content).hexdigest()
                self._mark_seen(job, item_key, digest)
                if size is not None and modified_ns is not None:
                    self._mark_file_metadata(
                        job,
                        item_key,
                        size=size,
                        modified_ns=modified_ns,
                        digest=digest,
                    )
            elif pending:
                event.status = "requires_confirmation"
                event.message = job.last_error
            else:
                event.status = "failed"
                event.message = job.last_error
            if not self._has_pending_confirmations(job) and succeeded:
                job.last_error = ""
                if job.status == "paused":
                    job.status = "ready"
                    job.next_scan_at = utc_now()
            job.updated_at = utc_now()
            db.commit()
            return {
                "event": {
                    "id": event.id,
                    "status": event.status,
                    "message": event.message,
                    "ingestion_run_id": event.ingestion_run_id,
                    "details": event.details,
                },
                "job_status": job.status,
                "scan_state": job.scan_state,
            }
        finally:
            db.close()

    @staticmethod
    def _has_pending_confirmations(job: AutoScanJob) -> bool:
        return bool(dict((job.scan_state or {}).get("pending_confirmations") or {}))

    @staticmethod
    def _succeeded_from_persisted_run(db, job: AutoScanJob, succeeded: bool) -> bool:
        if succeeded or not job.last_run_id:
            return succeeded
        run = db.get(IngestionRun, job.last_run_id)
        return bool(run is not None and run.status == "success")

    def _operation_batch_id(
        self,
        db,
        *,
        source_context: dict[str, Any] | None,
        dataset_id: str,
    ) -> str:
        scan_run_id = str((source_context or {}).get("scan_run_id") or "")
        if not scan_run_id or not dataset_id:
            return ""
        batch_id = hashlib.sha256(
            f"auto-scan:{scan_run_id}:{dataset_id}".encode("utf-8")
        ).hexdigest()[:32]
        batch = db.get(IngestionBatch, batch_id)
        if batch is not None:
            if batch.dataset_id != dataset_id:
                raise ValueError("自动扫描批次不属于当前数据集")
            batch.status = "queued"
            batch.completed_at = None
            return batch_id
        db.add(
            IngestionBatch(
                id=batch_id,
                dataset_id=dataset_id,
                original_name=f"Auto scan {scan_run_id[:12]}",
                file_sha256="",
                file_size=0,
                source="auto_scan",
                raw_snapshot_format="scan",
                status="queued",
            )
        )
        db.flush()
        return batch_id

    def _ingest(
        self,
        db,
        job: AutoScanJob,
        *,
        filename: str,
        content: bytes,
        space_id: str,
        dataset_id: str,
        template_code: str,
        source_object: str = "",
        source_context: dict[str, Any] | None = None,
        table_id: str = "",
        matching_strategy: str = "schema_match",
        replace_source_object: bool = True,
        dedupe_existing_file: bool = True,
    ) -> IngestionRun:
        if not dataset_id:
            raise ValueError("扫描任务没有可用目标数据集")
        source_context = dict(source_context or {})
        source_context.setdefault(
            "dedupe_scope",
            source_object or filename,
        )
        sheet_plans = source_context.get("sheet_plans")
        structured_snapshot = source_context.get("structured_profile")
        structured_profile_config = (
            structured_snapshot.get("config")
            if isinstance(structured_snapshot, dict)
            and isinstance(structured_snapshot.get("config"), dict)
            else None
        )
        from .structured_ingestion import structured_format

        structured_file = bool(structured_format(filename))
        if structured_file:
            from .structured_profile import StructuredParseProfileSpec
            from .structured_segments import (
                sample_segment_rows,
                stage_structured_file,
            )

            profile_spec = StructuredParseProfileSpec.from_value(
                structured_profile_config or {}
            ).for_format(structured_format(filename))
            work_parent = (STORAGE_DIR / "structured-work").resolve()
            work_parent.mkdir(parents=True, exist_ok=True)
            work_key = hashlib.sha256(
                (
                    f"{job.id}\0{content_fingerprint(content)}\0"
                    f"{profile_spec.checksum or profile_spec.compute_checksum()}"
                ).encode("utf-8")
            ).hexdigest()[:32]
            bundle = stage_structured_file(
                filename,
                content,
                profile=profile_spec,
                source_context=source_context,
                work_dir=(work_parent / work_key / "segments").resolve(),
                allowed_parent=work_parent,
                segment_rows=STRUCTURED_SEGMENT_ROWS,
                segment_bytes=STRUCTURED_SEGMENT_BYTES,
            )
            structured_metadata = dict(bundle.metadata)
            inspection = {
                "filename": filename,
                "file_type": "structured",
                "media_type": "application/octet-stream",
                "size": len(content),
                "recommended_pipeline": "structured_standard",
                "preview_type": "table",
                "columns": list(structured_metadata.get("columns") or []),
                "rows": sample_segment_rows(bundle.segments, limit=20),
                "metadata": structured_metadata,
                "warnings": list(
                    structured_metadata.get("warnings") or []
                ),
                "parse_plan": {
                    "record_path": str(
                        structured_metadata.get("record_path") or ""
                    ),
                    "structured_profile": profile_spec.to_dict(),
                },
            }
            source_context["structured_work_dir"] = str(bundle.work_dir)
            source_context["parse_plan"] = dict(inspection["parse_plan"])
        else:
            inspection = inspect_file(
                filename,
                content,
                sheet_plans=sheet_plans,
                structured_profile=structured_profile_config,
            )
        if template_code == "auto":
            template_code = inspection["recommended_pipeline"]
        dataset = db.get(Dataset, dataset_id)
        if dataset is None:
            raise ValueError("扫描任务目标数据集不存在")
        resolved_table: DatasetTable | None = None
        table_action = "reuse"
        table_match_reason = ""
        report_graph_pipeline = template_code == "report_graph_standard"
        if report_graph_pipeline:
            table_action = "specialized"
            table_match_reason = "报文图谱使用独立专用存储"
        elif table_id:
            resolved_table = next(
                (
                    table
                    for table in tables_for_dataset(
                        db,
                        dataset.id,
                        create_default=False,
                    )
                    if table.id == table_id
                ),
                None,
            )
            if resolved_table is None:
                raise ValueError("扫描目标表不存在或不属于目标数据集")
            if matching_strategy != "fixed":
                resolved_table, table_action, table_match_reason = (
                    match_or_create_dataset_table(
                        db,
                        dataset=dataset,
                        inspection=inspection,
                        filename=filename,
                        template_code=template_code,
                        source_object=source_object,
                        source_id=job.source_id,
                        explicit_table_id=resolved_table.id,
                        ambiguous_policy="first",
                        reuse_existing_source=True,
                    )
                )
            else:
                table_match_reason = "扫描任务或路由固定目标表"
        else:
            resolved_table, table_action, table_match_reason = (
                match_or_create_dataset_table(
                    db,
                    dataset=dataset,
                    inspection=inspection,
                    filename=filename,
                    template_code=template_code,
                    source_object=source_object,
                    source_id=job.source_id,
                    ambiguous_policy="first",
                    source_kind_override=source_context.get("kind") or "",
                    reuse_existing_source=True,
                )
            )
        source_context = {
            **source_context,
            "source_kind": "auto_scan",
            "scan_job_id": job.id,
            "table_id": resolved_table.id if resolved_table is not None else "",
            "table_name": (
                resolved_table.display_name if resolved_table is not None else ""
            ),
            "table_action": table_action,
            "table_match_reason": table_match_reason,
            "replace_source_object": bool(replace_source_object),
        }
        if isinstance(structured_snapshot, dict):
            source_context["structured_profile"] = {
                **structured_snapshot,
                "schema_snapshot": {
                    "field_schema": list(
                        (inspection.get("metadata") or {}).get("field_schema")
                        or []
                    ),
                    "schema_version": str(
                        (inspection.get("metadata") or {}).get("schema_version")
                        or ""
                    ),
                    "source": "full_scan",
                },
            }
        plan_value = (
            source_context.get("parse_plan")
            if isinstance(source_context.get("parse_plan"), dict)
            else inspection.get("parse_plan")
            if isinstance(inspection.get("parse_plan"), dict)
            else None
        )
        dedupe_fingerprint = ingestion_dedupe_fingerprint(
            content,
            parse_plans=plan_value,
        )
        duplicate = (
            find_duplicate_ingestion_run(
                db,
                dataset_id=dataset_id,
                fingerprint=content_fingerprint(content),
                table_id=resolved_table.id if resolved_table is not None else "",
                template_code=template_code,
                dedupe_fingerprint=dedupe_fingerprint,
                source_id=job.source_id,
                source_object=source_object,
            )
            if dedupe_existing_file
            else None
        )
        if duplicate is not None and duplicate.status in {"queued", "running"}:
            reference_time = duplicate.started_at or duplicate.created_at
            stale_after_seconds = max(300, BULK_BATCH_LEASE_SECONDS * 2)
            if (
                reference_time is not None
                and (utc_now() - reference_time).total_seconds()
                >= stale_after_seconds
            ):
                duplicate.status = "failed"
                duplicate.finished_at = utc_now()
                duplicate.error_message = (
                    "上次入库执行已中断，自动扫描重新执行。"
                )
                db.commit()
                duplicate = None
        if duplicate is not None:
            job.last_run_id = duplicate.id
            job.scan_state = {
                **(job.scan_state or {}),
                "unchanged": True,
            }
            db.commit()
            return duplicate
        current_table_run = (
            db.get(IngestionRun, resolved_table.current_run_id)
            if resolved_table is not None and resolved_table.current_run_id
            else None
        )
        if (
            resolved_table is not None
            and (
                bool(
                    (resolved_table.source_metadata or {}).get("manual_override")
                )
                or (
                    current_table_run is not None
                    and str(
                        current_table_run.operation_type or "ingest"
                    )
                    in {
                        "edit",
                        "replace",
                        "delete",
                        "permanent_delete",
                        "restore",
                        "restore_table",
                        "delete_table",
                    }
                )
            )
        ):
            raise ValueError(
                "检测到版本管理中的人工修改，自动扫描已暂停覆盖；"
                "请先确认保留人工版本或接受源端更新。"
            )
        run = create_ingestion_run(
            db,
            filename=filename,
            content=content,
            dataset_id=dataset_id,
            table_id=resolved_table.id if resolved_table is not None else "",
            batch_id=self._operation_batch_id(
                db,
                source_context=source_context,
                dataset_id=dataset_id,
            ),
            template_code=template_code,
            source_id=job.source_id,
            space_id=space_id,
            source_object=source_object,
            resource_key=f"source:{job.source_id}:{source_object}",
            member_key="snapshot",
            source_context=source_context,
            inspection_override=inspection,
            dedupe_fingerprint=dedupe_fingerprint,
            structured_profile_id=(
                str(structured_snapshot.get("profile_id") or "")
                if isinstance(structured_snapshot, dict)
                else ""
            ),
            structured_profile_version=(
                int(structured_snapshot.get("profile_version") or 0)
                if isinstance(structured_snapshot, dict)
                else 0
            ),
            schema_snapshot=(
                dict(source_context.get("structured_profile", {}).get("schema_snapshot") or {})
                if isinstance(source_context.get("structured_profile"), dict)
                else {}
            ),
        )
        # Release the SQLite read transaction opened by create/refresh before
        # the pipeline worker writes from its own session.
        db.commit()
        snapshot_fingerprints = run_pipeline(run.id, space_id)
        db.refresh(run)
        job.last_run_id = run.id
        if run.status == "success":
            structured_snapshot = source_context.get("structured_profile")
            if (
                isinstance(structured_snapshot, dict)
                and isinstance(run.schema_snapshot, dict)
                and run.schema_snapshot
            ):
                persisted_snapshot = {
                    **structured_snapshot,
                    "schema_snapshot": dict(run.schema_snapshot),
                }
                job.schema_snapshot = persisted_snapshot
                route_id = str(source_context.get("route_id") or "")
                if route_id:
                    from .models import DataSourceRoute

                    route = db.get(DataSourceRoute, route_id)
                    if route is not None:
                        route.schema_snapshot = persisted_snapshot
            if (
                resolved_table is not None
                and replace_source_object
                and snapshot_fingerprints is not None
            ):
                self._replace_source_object_records(
                    db,
                    job,
                    dataset_id=dataset_id,
                    table_id=resolved_table.id,
                    source_object=run.source_object,
                    fingerprints=snapshot_fingerprints,
                )
            job.processed_count += 1
            if resolved_table is not None:
                self._mark_publication_pending(
                    db,
                    dataset_id or job.dataset_id,
                    resolved_table.id,
                )
                state = dict(job.scan_state or {})
                source_tables = dict(state.get("source_tables") or {})
                source_tables[run.source_object or source_object or filename] = {
                    "dataset_id": dataset_id,
                    "table_id": resolved_table.id,
                    "table_name": resolved_table.display_name,
                    "schema_signature": resolved_table.schema_signature,
                    "table_action": table_action,
                    "last_seen_at": utc_now().isoformat(),
                }
                source_table_key = run.source_object or source_object or filename
                source_table_maps = dict(
                    state.get("source_table_maps") or {}
                )
                table_ids = list(state.get("table_ids") or [])
                if resolved_table.id not in table_ids:
                    table_ids.append(resolved_table.id)
                source_table_maps[source_table_key] = [
                    {
                        "dataset_id": dataset_id,
                        "table_id": resolved_table.id,
                        "table_name": resolved_table.display_name,
                        "sheet_name": "",
                        "table_action": table_action,
                        "table_match_reason": table_match_reason,
                    }
                ]
                state["source_table_maps"] = source_table_maps
                state["source_tables"] = source_tables
                state["table_ids"] = table_ids
                job.scan_state = state
        elif run.error_message:
            job.last_error = job.last_error or run.error_message
        db.commit()
        return run

    def _ingest_file(
        self,
        db,
        job: AutoScanJob,
        *,
        filename: str,
        content: bytes,
        space_id: str,
        source_object: str = "",
        source_context: dict[str, Any] | None = None,
        replace_source_object: bool = True,
        dedupe_existing_file: bool = True,
        parse_plan: dict[str, Any] | None = None,
        sheet_plans: dict[str, dict[str, Any]] | list[dict[str, Any]] | None = None,
    ) -> bool:
        if len(content) > MAX_UPLOAD_BYTES:
            job.last_error = self._oversized_file_error(filename, len(content))
            return False
        source_context = dict(source_context or {})
        source_context.setdefault("source_kind", "auto_scan")
        source_context.setdefault("scan_job_id", job.id)
        source_context.setdefault(
            "dedupe_scope",
            source_object or filename,
        )
        if parse_plan is not None:
            source_context["parse_plan"] = dict(parse_plan)
            sheet_name = str(parse_plan.get("sheet_name") or filename)
            sheet_plans = {**dict(sheet_plans or {}), sheet_name: parse_plan}
        if sheet_plans is not None:
            source_context["sheet_plans"] = (
                dict(sheet_plans)
                if isinstance(sheet_plans, dict)
                else [dict(item) for item in sheet_plans]
            )
        from .structured_ingestion import structured_format

        if structured_format(filename):
            file_type, media_type = detect_file_type(filename, content)
            inspection = {
                "filename": filename,
                "file_type": file_type,
                "media_type": media_type,
                "size": len(content),
                "recommended_pipeline": "structured_standard",
                "preview_type": "table",
                "columns": [],
                "rows": [],
                "metadata": {
                    "format": structured_format(filename),
                },
                "warnings": [],
                "parse_plan": {},
            }
        else:
            inspection = inspect_file(
                filename,
                content,
                sheet_plans=sheet_plans,
            )
        requires_header_confirmation = bool(
            inspection.get("requires_header_confirmation")
            or any(
                isinstance(sheet, dict)
                and bool(sheet.get("requires_header_confirmation"))
                for sheet in inspection.get("sheets", [])
            )
        )
        if requires_header_confirmation:
            job.last_error = (
                f"{filename}: 表头识别不可靠，自动扫描已暂停该文件。"
                "请先人工确认表头解析方案后再入库。"
            )
            self._mark_header_confirmation(
                job,
                source_object=source_object or filename,
                filename=filename,
                inspection=inspection,
            )
            db.commit()
            return False
        self._clear_header_confirmation(
            job,
            source_object=source_object or filename,
        )
        target = resolve_scan_target(
            db,
            job=job,
            file_type=str(inspection["file_type"]),
            filename=filename,
            table_name=str((source_context or {}).get("table_name") or ""),
        )
        dataset_id = target["dataset_id"]
        template_code = target["template_code"]
        inspection_file_type = str(inspection.get("file_type") or "")
        if (
            inspection_file_type == "structured"
            or template_code == "structured_standard"
        ):
            from .structured_profile_service import (
                profile_snapshot_payload,
                resolve_structured_profile,
            )

            snapshot = target.get("schema_snapshot")
            snapshot = snapshot if isinstance(snapshot, dict) else {}
            snapshot_config = snapshot.get("config")
            profile_id = str(
                target.get("structured_profile_id")
                or snapshot.get("profile_id")
                or ""
            )
            profile_version = int(
                target.get("structured_profile_version")
                or snapshot.get("profile_version")
                or 0
            )
            (
                resolved_profile_id,
                resolved_profile_version,
                checksum,
                spec,
            ) = resolve_structured_profile(
                db,
                profile_id=profile_id,
                version=profile_version,
                inline_profile=(
                    snapshot_config
                    if isinstance(snapshot_config, dict)
                    else None
                ),
            )
            persisted_schema_snapshot = snapshot.get("schema_snapshot")
            if not isinstance(persisted_schema_snapshot, dict):
                persisted_schema_snapshot = {}
            resolved_parse_plan = dict(
                inspection.get("parse_plan") or {}
            )
            incoming_format = structured_format(filename)
            persisted_format = str(
                persisted_schema_snapshot.get("format") or ""
            ).strip().lower()
            if (
                not resolved_parse_plan.get("record_path")
                and persisted_schema_snapshot.get("record_path")
                and persisted_format
                and persisted_format == incoming_format
            ):
                resolved_parse_plan = {
                    "record_path": persisted_schema_snapshot["record_path"],
                    "structured_profile": spec.to_dict(),
                }
            source_context = {
                **source_context,
                "structured_profile": {
                    **profile_snapshot_payload(
                        profile_id=resolved_profile_id,
                        profile_version=resolved_profile_version,
                        checksum=checksum,
                        spec=spec,
                    ),
                    "schema_snapshot": persisted_schema_snapshot,
                },
                "parse_plan": resolved_parse_plan,
            }
        if target.get("route_id"):
            source_context["route_id"] = str(target["route_id"])
        if job.routing_mode == "routes":
            state = dict(job.scan_state or {})
            route_dataset_ids = list(state.get("route_dataset_ids") or [])
            if dataset_id not in route_dataset_ids:
                route_dataset_ids.append(dataset_id)
            state["route_dataset_ids"] = route_dataset_ids
            job.scan_state = state
        if inspection["file_type"] != "excel":
            run = self._ingest(
                db,
                job,
                filename=filename,
                content=content,
                space_id=space_id,
                dataset_id=dataset_id,
                template_code=template_code,
                source_object=source_object,
                source_context=source_context,
                table_id=target["target_table_id"],
                matching_strategy=target["matching_strategy"],
                replace_source_object=replace_source_object,
                dedupe_existing_file=dedupe_existing_file,
            )
            return run.status == "success"
        source_context.pop("defer_version_snapshot", None)

        base_dataset = db.get(Dataset, dataset_id)
        if base_dataset is None:
            raise LookupError("Excel Sheet 命名基准数据集不存在")
        if template_code == "auto":
            template_code = inspection["recommended_pipeline"]
        operation_batch_id = self._operation_batch_id(
            db,
            source_context=source_context,
            dataset_id=dataset_id,
        )
        plans = prepare_excel_sheet_runs(
            db,
            base_dataset=base_dataset,
            filename=filename,
            content=content,
            batch_id=operation_batch_id,
            template_code=template_code,
            source_id=job.source_id,
            space_id=space_id,
            source_object=source_object,
            source_context=source_context,
            inspection=inspection,
            replace_source_object=replace_source_object,
            reuse_existing_source_tables=True,
        )
        all_succeeded = True
        scanned_tables: list[dict[str, Any]] = []
        previous_source_table_maps = dict(
            (job.scan_state or {}).get("source_table_maps") or {}
        )
        workbook_key = source_object or filename
        previous_tables = list(
            previous_source_table_maps.get(workbook_key) or []
        )
        operation_batch = (
            db.get(IngestionBatch, operation_batch_id)
            if operation_batch_id
            else None
        )
        planned_table_ids = {
            plan.table.id
            for plan in plans
            if plan.table is not None
        }
        for previous_table in previous_tables:
            if not isinstance(previous_table, dict):
                continue
            previous_table_id = str(
                previous_table.get("table_id") or ""
            )
            if not previous_table_id or previous_table_id in planned_table_ids:
                continue
            removed_table = db.get(DatasetTable, previous_table_id)
            if removed_table is None:
                continue
            mark_source_mounts_stale(
                source_space_id=space_id,
                dataset_id=removed_table.dataset_id,
                source_object=workbook_key,
                actor="auto-scan",
                table_id=removed_table.id,
            )
            before_count = removed_table.record_count
            if table_uses_physical_storage(db, removed_table):
                delete_dedicated_source_records(
                    db.connection(),
                    removed_table.physical_table,
                    source_id=job.source_id,
                    source_object=workbook_key,
                )
            else:
                db.query(DatasetRecord).filter(
                    *shared_record_conditions(
                        dataset_id=removed_table.dataset_id,
                        table=removed_table,
                    ),
                    DatasetRecord.source_id == job.source_id,
                    DatasetRecord.source_object == workbook_key,
                ).delete(synchronize_session=False)
            remaining_count = self._refresh_table_record_count(
                db,
                removed_table,
            )
            if before_count != remaining_count:
                self._record_automatic_table_version(
                    db,
                    table=removed_table,
                    action="sheet_removed",
                    source_object=workbook_key,
                    details={
                        "deleted_count": max(
                            0,
                            before_count - remaining_count,
                        )
                    },
                    operation_batch=operation_batch,
                )
        if operation_batch is not None:
            refresh_ingestion_batch_status(db, operation_batch.id)
        for plan in plans:
            run = plan.run
            if not plan.duplicate:
                db.commit()
                snapshot_fingerprints = run_pipeline(run.id, space_id)
                db.refresh(run)
                if (
                    run.status == "success"
                    and replace_source_object
                    and snapshot_fingerprints is not None
                ):
                    self._replace_source_object_records(
                        db,
                        job,
                        dataset_id=plan.dataset.id,
                        table_id=plan.table.id if plan.table else "",
                        source_object=run.source_object,
                        fingerprints=snapshot_fingerprints,
                    )
            if plan.table is not None:
                scanned_tables.append(
                    {
                        "dataset_id": plan.dataset.id,
                        "table_id": plan.table.id,
                        "table_name": plan.table.display_name,
                        "sheet_name": str(
                            (plan.table.source_metadata or {}).get(
                                "sheet_name"
                            )
                            or ""
                        ),
                    }
                )
            job.last_run_id = run.id
            if run.status == "success":
                job.processed_count += 1
                self._mark_publication_pending(
                    db,
                    plan.dataset.id,
                    plan.table.id if plan.table else "",
                )
            else:
                all_succeeded = False
                if run.error_message:
                    job.last_error = job.last_error or run.error_message
        state = dict(job.scan_state or {})
        source_table_maps = dict(state.get("source_table_maps") or {})
        source_table_maps[source_object or filename] = scanned_tables
        source_tables = dict(state.get("source_tables") or {})
        table_ids = list(state.get("table_ids") or [])
        for item in scanned_tables:
            if item["table_id"] not in table_ids:
                table_ids.append(item["table_id"])
        for item in scanned_tables:
            source_tables[
                f"{source_object or filename} / {item.get('sheet_name') or item['table_name']}"
            ] = {
                **item,
                "schema_signature": "",
                "last_seen_at": utc_now().isoformat(),
            }
        job.scan_state = {
            **state,
            "unchanged": False,
            "source_table_maps": source_table_maps,
            "source_tables": source_tables,
            "table_ids": table_ids,
            "sheet_table_ids": [
                item["table_id"] for item in scanned_tables
            ],
        }
        db.commit()
        return all_succeeded

    @staticmethod
    def _oversized_file_error(filename: str, size: int) -> str:
        return (
            f"{filename}: 文件大小 {size} 字节超过上限 "
            f"{MAX_UPLOAD_BYTES} 字节，已拒绝读取和入库。"
        )

    @staticmethod
    def _read_local_file(path: Path, *, filename: str = "") -> bytes:
        size = path.stat().st_size
        if size > MAX_UPLOAD_BYTES:
            raise SourceSizeLimitExceeded(
                AutoScanScheduler._oversized_file_error(
                    filename or path.name,
                    size,
                )
            )
        chunks: list[bytes] = []
        total = 0
        with path.open("rb") as handle:
            while chunk := handle.read(READ_CHUNK_BYTES):
                total += len(chunk)
                if total > MAX_UPLOAD_BYTES:
                    raise SourceSizeLimitExceeded(
                        AutoScanScheduler._oversized_file_error(
                            filename or path.name,
                            total,
                        )
                    )
                chunks.append(chunk)
        return b"".join(chunks)

    @staticmethod
    def _read_limited_stream(handle, *, filename: str) -> bytes:
        chunks: list[bytes] = []
        total = 0
        while chunk := handle.read(READ_CHUNK_BYTES):
            total += len(chunk)
            if total > MAX_UPLOAD_BYTES:
                raise SourceSizeLimitExceeded(
                    AutoScanScheduler._oversized_file_error(filename, total)
                )
            chunks.append(chunk)
        return b"".join(chunks)

    @staticmethod
    def _read_limited_ftp(
        ftp: FTP | FTP_TLS,
        path: str,
        *,
        filename: str,
    ) -> bytes:
        chunks: list[bytes] = []
        total = 0

        def collect(chunk: bytes) -> None:
            nonlocal total
            total += len(chunk)
            if total > MAX_UPLOAD_BYTES:
                raise SourceSizeLimitExceeded(
                    AutoScanScheduler._oversized_file_error(filename, total)
                )
            chunks.append(chunk)

        ftp.retrbinary(f"RETR {path}", collect)
        return b"".join(chunks)

    @staticmethod
    def _mark_header_confirmation(
        job: AutoScanJob,
        *,
        source_object: str,
        filename: str,
        inspection: dict[str, Any],
    ) -> None:
        state = dict(job.scan_state or {})
        pending = dict(state.get("pending_confirmations") or {})
        pending[source_object] = {
            "filename": filename,
            "header_candidates": inspection.get("header_candidates") or [],
            "recommended_header_row": inspection.get("recommended_header_row"),
            "header_confidence": inspection.get("header_confidence"),
            "warnings": inspection.get("warnings") or [],
        }
        state["pending_confirmations"] = pending
        job.scan_state = state

    @staticmethod
    def _clear_header_confirmation(job: AutoScanJob, *, source_object: str) -> None:
        state = dict(job.scan_state or {})
        pending = dict(state.get("pending_confirmations") or {})
        if source_object not in pending:
            return
        pending.pop(source_object, None)
        state["pending_confirmations"] = pending
        job.scan_state = state

    @staticmethod
    def _header_confirmation_pending(job: AutoScanJob, source_object: str) -> bool:
        return source_object in dict(
            (job.scan_state or {}).get("pending_confirmations") or {}
        )

    @staticmethod
    def _refresh_dataset_record_count(db, dataset: Dataset) -> None:
        recalculate_dataset_record_count(
            db,
            dataset,
            create_default=False,
        )

    @staticmethod
    def _refresh_table_record_count(
        db,
        table: DatasetTable,
    ) -> int:
        if table_uses_physical_storage(db, table):
            table.record_count = count_dedicated_records(
                db.connection(),
                table.physical_table,
            )
        else:
            table.record_count = int(
                db.scalar(
                    select(func.count(DatasetRecord.id)).where(
                        *shared_record_conditions(
                            dataset_id=table.dataset_id,
                            table=table,
                        ),
                        DatasetRecord.is_deleted.is_(False),
                    )
                )
                or 0
            )
        dataset = db.get(Dataset, table.dataset_id)
        if dataset is not None:
            AutoScanScheduler._refresh_dataset_record_count(db, dataset)
        return table.record_count

    def _replace_source_object_records(
        self,
        db,
        job: AutoScanJob,
        *,
        dataset_id: str = "",
        table_id: str = "",
        source_object: str,
        fingerprints: set[str],
    ) -> None:
        if table_id:
            table = db.get(DatasetTable, table_id)
            if table is not None:
                if table_uses_physical_storage(db, table):
                    delete_dedicated_source_records(
                        db.connection(),
                        table.physical_table,
                        source_id=job.source_id,
                        source_object=source_object,
                        keep_fingerprints=fingerprints,
                    )
                else:
                    stale_ids = [
                        record_id
                        for record_id, fingerprint in db.execute(
                            select(
                                DatasetRecord.id,
                                DatasetRecord.fingerprint,
                            ).where(
                                *shared_record_conditions(
                                    dataset_id=table.dataset_id,
                                    table=table,
                                ),
                                DatasetRecord.source_id == job.source_id,
                                DatasetRecord.source_object == source_object,
                            )
                        ).all()
                        if fingerprint not in fingerprints
                    ]
                    if stale_ids:
                        db.query(DatasetRecord).filter(
                            DatasetRecord.id.in_(stale_ids)
                        ).delete(synchronize_session=False)
                self._refresh_table_record_count(db, table)
                return
        dataset = db.get(Dataset, dataset_id or job.dataset_id)
        if dataset is None:
            return
        if dataset.physical_table:
            delete_dedicated_source_records(
                db.connection(),
                dataset.physical_table,
                source_id=job.source_id,
                source_object=source_object,
                keep_fingerprints=fingerprints,
            )
        else:
            stale_ids = [
                record.id
                for record in db.query(
                    DatasetRecord.id,
                    DatasetRecord.fingerprint,
                )
                .filter(
                    DatasetRecord.dataset_id == dataset.id,
                    DatasetRecord.source_id == job.source_id,
                    DatasetRecord.source_object == source_object,
                )
                .all()
                if record.fingerprint not in fingerprints
            ]
            if stale_ids:
                db.query(DatasetRecord).filter(DatasetRecord.id.in_(stale_ids)).delete(
                    synchronize_session=False
                )
        self._refresh_dataset_record_count(db, dataset)

    def _reconcile_missing_objects(
        self,
        db,
        job: AutoScanJob,
        *,
        active_source_objects: set[str],
        item_type: str,
        scan_run: AutoScanRun | None,
        space_id: str,
    ) -> None:
        state = dict(job.scan_state or {})
        tracked_by_type = dict(state.get("tracked_objects") or {})
        tracked = {
            str(item) for item in tracked_by_type.get(item_type, []) if str(item)
        }
        missing_counts = dict(state.get("missing_objects") or {})
        pending_confirmations = dict(state.get("pending_confirmations") or {})
        missing = sorted((tracked | active_source_objects) - active_source_objects)
        for source_object in active_source_objects:
            missing_counts.pop(source_object, None)
        for source_object in missing:
            count = int(missing_counts.get(source_object) or 0) + 1
            missing_counts[source_object] = count
            if count < 2:
                self._record_event(
                    db,
                    scan_run,
                    item_type=item_type,
                    item_name=source_object,
                    source_identity=source_object,
                    change_type="deleted",
                    status="missing",
                    message="首次发现源对象缺失，等待下一次完整扫描确认。",
                )
                continue
            self._delete_source_object_records(
                db,
                job,
                source_object=source_object,
                space_id=space_id,
                scan_run=scan_run,
            )
            pending_confirmations.pop(source_object, None)
            missing_counts.pop(source_object, None)
            tracked.discard(source_object)
            self._record_event(
                db,
                scan_run,
                item_type=item_type,
                item_name=source_object,
                source_identity=source_object,
                change_type="deleted",
                status="deleted",
                message="连续两次完整扫描确认源对象已删除，相关来源记录已清理。",
            )
        tracked_by_type[item_type] = sorted(tracked | active_source_objects)
        state["tracked_objects"] = tracked_by_type
        state["missing_objects"] = missing_counts
        state["pending_confirmations"] = pending_confirmations
        job.scan_state = state
        db.commit()

    @staticmethod
    def _record_automatic_table_version(
        db,
        *,
        table: DatasetTable,
        action: str,
        source_object: str,
        details: dict[str, Any] | None = None,
        operation_batch: IngestionBatch | None = None,
    ) -> IngestionRun:
        now = utc_now()
        previous = (
            db.get(IngestionRun, table.current_run_id)
            if table.current_run_id
            else None
        )
        fingerprint = hashlib.sha256(
            f"{action}\0{table.id}\0{source_object}\0{now.isoformat()}".encode(
                "utf-8"
            )
        ).hexdigest()
        owns_batch = operation_batch is None
        batch = operation_batch
        if batch is None:
            batch = IngestionBatch(
                dataset_id=table.dataset_id,
                original_name=source_object or action,
                file_sha256=fingerprint,
                source="auto_scan",
                resource_key=(
                    previous.resource_key if previous is not None else ""
                ),
                member_key=(
                    previous.member_key if previous is not None else ""
                ),
                raw_snapshot_format="",
                status="running",
                created_at=now,
            )
            db.add(batch)
            db.flush()
        elif batch.dataset_id != table.dataset_id:
            raise ValueError("自动扫描批次不能跨数据集共享")
        run = IngestionRun(
            dataset_id=table.dataset_id,
            table_id=table.id,
            batch_id=batch.id,
            source_id=previous.source_id if previous is not None else None,
            template_code=(
                previous.template_code
                if previous is not None
                else "tabular_standard"
            ),
            pipeline_signature=(
                previous.pipeline_signature
                if previous is not None
                else "auto_scan"
            ),
            status="success",
            original_name=source_object or action,
            file_type=previous.file_type if previous is not None else "unknown",
            media_type=previous.media_type if previous is not None else "",
            source_object=source_object,
            source_context={
                "kind": "auto_scan",
                "action": action,
                "source_object": source_object,
            },
            fingerprint=fingerprint,
            dedupe_fingerprint=fingerprint,
            resource_key=(
                previous.resource_key if previous is not None else ""
            ),
            member_key=previous.member_key if previous is not None else "",
            source_path=previous.source_path if previous is not None else "",
            fetched_count=0,
            inserted_count=0,
            updated_count=0,
            duplicate_count=0,
            deleted_count=int((details or {}).get("deleted_count") or 0),
            error_count=0,
            operation_type=action,
            change_reason="自动扫描来源快照同步",
            quality_metadata={
                "automatic_action": action,
                "source_object": source_object,
                "details": details or {},
            },
            started_at=now,
            finished_at=now,
            created_at=now,
        )
        db.add(run)
        db.flush()
        activate_dataset_version(db, run, content_changed=True)
        create_version_snapshot(
            db,
            table=table,
            run=run,
            outcomes=[],
        )
        if owns_batch:
            batch.status = "success"
            batch.completed_at = now
        return run

    def _delete_source_object_records(
        self,
        db,
        job: AutoScanJob,
        *,
        source_object: str,
        space_id: str,
        scan_run: AutoScanRun | None = None,
    ) -> None:
        state = job.scan_state or {}
        table_map = dict(state.get("source_table_maps") or {})
        target_tables: dict[str, str] = {}
        for item in table_map.get(source_object, []) or []:
            if isinstance(item, dict) and item.get("table_id"):
                target_tables[str(item["table_id"])] = str(
                    item.get("dataset_id") or job.dataset_id or ""
                )
        for key, item in dict(state.get("source_tables") or {}).items():
            if not isinstance(item, dict):
                continue
            if key == source_object or key.startswith(f"{source_object} / "):
                table_id = str(item.get("table_id") or "")
                if table_id:
                    target_tables[table_id] = str(
                        item.get("dataset_id") or job.dataset_id or ""
                    )
        if target_tables:
            operation_batches: dict[str, IngestionBatch] = {}
            for table_id, dataset_id in target_tables.items():
                table = db.get(DatasetTable, table_id)
                if table is None:
                    continue
                before_count = int(table.record_count or 0)
                batch = operation_batches.get(table.dataset_id)
                if batch is None:
                    now = utc_now()
                    operation_batch_id = self._operation_batch_id(
                        db,
                        source_context={
                            "scan_run_id": (
                                scan_run.id if scan_run is not None else ""
                            )
                        },
                        dataset_id=table.dataset_id,
                    )
                    batch = (
                        db.get(IngestionBatch, operation_batch_id)
                        if operation_batch_id
                        else None
                    )
                    if batch is None:
                        batch_fingerprint = hashlib.sha256(
                            (
                                "source_deleted\0"
                                f"{job.id}\0{source_object}\0{now.isoformat()}"
                            ).encode("utf-8")
                        ).hexdigest()
                        batch = IngestionBatch(
                            dataset_id=table.dataset_id,
                            original_name=(
                                f"source_deleted: {source_object}"[:255]
                            ),
                            file_sha256=batch_fingerprint,
                            source="auto_scan",
                            raw_snapshot_format="source_deleted",
                            status="running",
                            created_at=now,
                        )
                        db.add(batch)
                        db.flush()
                    operation_batches[table.dataset_id] = batch
                mark_source_mounts_stale(
                    source_space_id=space_id,
                    dataset_id=table.dataset_id,
                    source_object=source_object,
                    actor="auto-scan",
                    table_id=table.id,
                )
                if table_uses_physical_storage(db, table):
                    delete_dedicated_source_records(
                        db.connection(),
                        table.physical_table,
                        source_id=job.source_id,
                        source_object=source_object,
                    )
                else:
                    db.query(DatasetRecord).filter(
                        *shared_record_conditions(
                            dataset_id=table.dataset_id,
                            table=table,
                        ),
                        DatasetRecord.source_id == job.source_id,
                        DatasetRecord.source_object == source_object,
                    ).delete(synchronize_session=False)
                remaining_count = self._refresh_table_record_count(db, table)
                self._record_automatic_table_version(
                    db,
                    table=table,
                    action="source_deleted",
                    source_object=source_object,
                    details={
                        "deleted_count": max(
                            0,
                            before_count - remaining_count,
                        )
                    },
                    operation_batch=batch,
                )
            for batch in operation_batches.values():
                refresh_ingestion_batch_status(db, batch.id)
            return
        dataset_ids = [job.dataset_id] if job.dataset_id else []
        for key in (
            "sheet_dataset_ids",
            "table_dataset_ids",
            "route_dataset_ids",
        ):
            for dataset_id in state.get(key, []):
                if isinstance(dataset_id, str) and dataset_id not in dataset_ids:
                    dataset_ids.append(dataset_id)
        for dataset_id in dataset_ids:
            dataset = db.get(Dataset, dataset_id)
            if dataset is None:
                continue
            mark_source_mounts_stale(
                source_space_id=space_id,
                dataset_id=dataset.id,
                source_object=source_object,
                actor="auto-scan",
            )
            if dataset.physical_table:
                delete_dedicated_source_records(
                    db.connection(),
                    dataset.physical_table,
                    source_id=job.source_id,
                    source_object=source_object,
                )
            else:
                db.query(DatasetRecord).filter(
                    DatasetRecord.dataset_id == dataset_id,
                    DatasetRecord.source_id == job.source_id,
                    DatasetRecord.source_object == source_object,
                ).delete(synchronize_session=False)
            self._refresh_dataset_record_count(db, dataset)

    @staticmethod
    def _is_temporary_file(filename: str) -> bool:
        lower = filename.casefold()
        return lower.startswith("~$") or lower.endswith(
            (".tmp", ".part", ".crdownload")
        )

    @staticmethod
    def _file_is_stable(path: Path) -> bool:
        before = path.stat()
        time.sleep(max(0.0, AUTO_SCAN_FILE_STABILITY_SECONDS))
        after = path.stat()
        return (
            before.st_size == after.st_size and before.st_mtime_ns == after.st_mtime_ns
        )

    @staticmethod
    def _metadata_unchanged(
        job: AutoScanJob,
        item_key: str,
        *,
        size: int,
        modified_ns: int,
    ) -> bool:
        state = job.scan_state or {}
        metadata = (state.get("file_metadata") or {}).get(item_key)
        if not isinstance(metadata, dict):
            return False
        try:
            unchanged = int(metadata.get("size") or -1) == int(size) and int(
                metadata.get("modified_ns") or -1
            ) == int(modified_ns)
            checked_at = datetime.fromisoformat(
                str(metadata.get("hash_checked_at") or "")
            )
        except (TypeError, ValueError):
            return False
        if not unchanged:
            return False
        return (utc_now() - checked_at).total_seconds() < max(
            0, AUTO_SCAN_FULL_HASH_INTERVAL_SECONDS
        )

    @staticmethod
    def _mark_file_metadata(
        job: AutoScanJob,
        item_key: str,
        *,
        size: int,
        modified_ns: int,
        digest: str,
    ) -> None:
        state = dict(job.scan_state or {})
        all_metadata = dict(state.get("file_metadata") or {})
        all_metadata[item_key] = {
            "size": int(size),
            "modified_ns": int(modified_ns),
            "digest": digest,
            "hash_checked_at": utc_now().isoformat(),
        }
        if len(all_metadata) > 5000:
            all_metadata = dict(list(all_metadata.items())[-5000:])
        state["file_metadata"] = all_metadata
        job.scan_state = state

    @staticmethod
    def _renamed_from(
        seen: dict[str, str],
        *,
        item_key: str,
        digest: str,
    ) -> str:
        prefix = item_key.split(":", 1)[0] + ":"
        for previous_key, previous_digest in seen.items():
            if (
                previous_key != item_key
                and previous_key.startswith(prefix)
                and previous_digest == digest
            ):
                return previous_key
        return ""

    @staticmethod
    def _remote_int(value: Any) -> int | None:
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _full_snapshot_due(last_full_at: Any) -> bool:
        if not last_full_at:
            return True
        try:
            parsed = datetime.fromisoformat(str(last_full_at))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=UTC)
        except (TypeError, ValueError):
            return True
        return (utc_now() - parsed).total_seconds() >= max(
            0,
            AUTO_SCAN_DATABASE_FULL_SNAPSHOT_INTERVAL_SECONDS,
        )

    @staticmethod
    def _ftp_modified(value: Any) -> float | None:
        text = str(value or "").strip()
        if not text:
            return None
        for fmt in ("%Y%m%d%H%M%S", "%Y%m%d%H%M%S.%f"):
            try:
                return datetime.strptime(text, fmt).replace(tzinfo=UTC).timestamp()
            except ValueError:
                continue
        return None

    def _clear_source_object_snapshot(
        self,
        db,
        job: AutoScanJob,
        *,
        source_id: str,
        source_object: str,
        dataset_id: str | None = None,
        space_id: str,
        scan_run: AutoScanRun | None = None,
    ) -> None:
        state = job.scan_state or {}
        table_ids: set[str] = set()
        for item in dict(state.get("source_table_maps") or {}).get(
            source_object,
            [],
        ) or []:
            if isinstance(item, dict) and item.get("table_id"):
                table_ids.add(str(item["table_id"]))
        for key, item in dict(state.get("source_tables") or {}).items():
            if (
                isinstance(item, dict)
                and item.get("table_id")
                and (
                    key == source_object
                    or key.startswith(f"{source_object} / ")
                )
            ):
                table_ids.add(str(item["table_id"]))
        if table_ids:
            operation_batches: dict[str, IngestionBatch] = {}
            for table_id in table_ids:
                table = db.get(DatasetTable, table_id)
                if table is None:
                    continue
                mark_source_mounts_stale(
                    source_space_id=space_id,
                    dataset_id=table.dataset_id,
                    source_object=source_object,
                    actor="auto-scan",
                    table_id=table.id,
                )
                before = (
                    count_dedicated_records(
                        db.connection(),
                        table.physical_table,
                    )
                    if table_uses_physical_storage(db, table)
                    else int(
                        db.scalar(
                            select(func.count(DatasetRecord.id)).where(
                                *shared_record_conditions(
                                    dataset_id=table.dataset_id,
                                    table=table,
                                ),
                                DatasetRecord.source_id == source_id,
                                DatasetRecord.source_object == source_object,
                            )
                        )
                        or 0
                    )
                )
                if table_uses_physical_storage(db, table):
                    delete_dedicated_source_records(
                        db.connection(),
                        table.physical_table,
                        source_id=source_id,
                        source_object=source_object,
                    )
                else:
                    db.query(DatasetRecord).filter(
                        *shared_record_conditions(
                            dataset_id=table.dataset_id,
                            table=table,
                        ),
                        DatasetRecord.source_id == source_id,
                        DatasetRecord.source_object == source_object,
                    ).delete(synchronize_session=False)
                remaining = self._refresh_table_record_count(db, table)
                if before != remaining:
                    operation_batch = operation_batches.get(table.dataset_id)
                    if operation_batch is None:
                        operation_batch_id = self._operation_batch_id(
                            db,
                            source_context={
                                "scan_run_id": (
                                    scan_run.id
                                    if scan_run is not None
                                    else ""
                                )
                            },
                            dataset_id=table.dataset_id,
                        )
                        operation_batch = (
                            db.get(IngestionBatch, operation_batch_id)
                            if operation_batch_id
                            else None
                        )
                        if operation_batch is not None:
                            operation_batches[table.dataset_id] = operation_batch
                    self._record_automatic_table_version(
                        db,
                        table=table,
                        action="source_cleared",
                        source_object=source_object,
                        details={"deleted_count": before - remaining},
                        operation_batch=operation_batch,
                    )
            for batch in operation_batches.values():
                refresh_ingestion_batch_status(db, batch.id)
            return
        target_dataset_id = dataset_id or job.dataset_id
        dataset = db.get(Dataset, target_dataset_id) if target_dataset_id else None
        if dataset is None:
            return
        mark_source_mounts_stale(
            source_space_id=space_id,
            dataset_id=dataset.id,
            source_object=source_object,
            actor="auto-scan",
        )
        if dataset.physical_table:
            delete_dedicated_source_records(
                db.connection(),
                dataset.physical_table,
                source_id=source_id,
                source_object=source_object,
            )
        else:
            db.query(DatasetRecord).filter(
                DatasetRecord.dataset_id == target_dataset_id,
                DatasetRecord.source_id == source_id,
                DatasetRecord.source_object == source_object,
            ).delete(synchronize_session=False)
        self._refresh_dataset_record_count(db, dataset)

    def _prune_missing_source_records(
        self,
        db,
        job: AutoScanJob,
        *,
        source_id: str,
        active_source_objects: set[str],
    ) -> None:
        state = job.scan_state or {}
        table_ids: set[str] = set()
        for entries in dict(state.get("source_table_maps") or {}).values():
            for item in entries or []:
                if isinstance(item, dict) and item.get("table_id"):
                    table_ids.add(str(item["table_id"]))
        for entry in dict(state.get("source_tables") or {}).values():
            if isinstance(entry, dict) and entry.get("table_id"):
                table_ids.add(str(entry["table_id"]))
        if table_ids:
            for table_id in table_ids:
                table = db.get(DatasetTable, table_id)
                if table is None:
                    continue
                before = table.record_count
                if table_uses_physical_storage(db, table):
                    prune_dedicated_source_records(
                        db.connection(),
                        table.physical_table,
                        source_id=source_id,
                        active_source_objects=active_source_objects,
                    )
                else:
                    query = db.query(DatasetRecord).filter(
                        *shared_record_conditions(
                            dataset_id=table.dataset_id,
                            table=table,
                        ),
                        DatasetRecord.source_id == source_id,
                    )
                    if active_source_objects:
                        query = query.filter(
                            DatasetRecord.source_object.notin_(
                                active_source_objects
                            )
                        )
                    query.delete(synchronize_session=False)
                remaining = self._refresh_table_record_count(db, table)
                if remaining != before:
                    self._record_automatic_table_version(
                        db,
                        table=table,
                        action="source_pruned",
                        source_object="*",
                        details={"deleted_count": max(0, before - remaining)},
                    )
            return
        dataset_ids = [job.dataset_id] if job.dataset_id else []
        for dataset_id in [
            *((job.scan_state or {}).get("sheet_dataset_ids", []) or []),
            *((job.scan_state or {}).get("route_dataset_ids", []) or []),
        ]:
            if isinstance(dataset_id, str) and dataset_id not in dataset_ids:
                dataset_ids.append(dataset_id)
        for dataset_id in dataset_ids:
            dataset = db.get(Dataset, dataset_id)
            if dataset is None:
                continue
            if dataset.physical_table:
                prune_dedicated_source_records(
                    db.connection(),
                    dataset.physical_table,
                    source_id=source_id,
                    active_source_objects=active_source_objects,
                )
            else:
                query = db.query(DatasetRecord).filter(
                    DatasetRecord.dataset_id == dataset_id,
                    DatasetRecord.source_id == source_id,
                )
                if active_source_objects:
                    query = query.filter(
                        DatasetRecord.source_object.notin_(active_source_objects)
                    )
                query.delete(synchronize_session=False)
            self._refresh_dataset_record_count(db, dataset)

    @staticmethod
    def _allowed_filename(filename: str, pattern: str) -> bool:
        return Path(filename).suffix.lower() in SUPPORTED_SUFFIXES and fnmatch.fnmatch(
            filename, pattern or "*"
        )

    @staticmethod
    def _set_remote_queue_state(
        job: AutoScanJob,
        *,
        discovered: int,
        processed: int,
        failed: int = 0,
    ) -> None:
        remaining = max(0, discovered - processed)
        state = dict(job.scan_state or {})
        state["queue"] = {
            "discovered": discovered,
            "processed": processed,
            "remaining": remaining,
            "failed": failed,
        }
        job.scan_state = state
        if remaining:
            job.next_scan_at = utc_now() + timedelta(seconds=1)

    @staticmethod
    def _already_seen(job: AutoScanJob, item_key: str, digest: str) -> bool:
        seen = (job.scan_state or {}).get("seen", {})
        return seen.get(item_key) == digest

    @staticmethod
    def _latest_database_digest_matches(
        db,
        job: AutoScanJob,
        *,
        source_object: str,
        digest: str,
        dataset_id: str | None = None,
        table_id: str = "",
    ) -> bool:
        target_dataset_id = dataset_id or job.dataset_id
        dataset = db.get(Dataset, target_dataset_id) if target_dataset_id else None
        if dataset is None or int(dataset.record_count or 0) <= 0:
            return False
        latest_run_rows = ordered_models(
            db,
            select(IngestionRun).where(
                IngestionRun.dataset_id == target_dataset_id,
                IngestionRun.source_id == job.source_id,
                IngestionRun.source_object == source_object,
                IngestionRun.status == "success",
                *(
                    [IngestionRun.table_id == table_id]
                    if table_id
                    else []
                ),
            ),
            model=IngestionRun,
            order_by=(IngestionRun.created_at.desc(),),
            limit=1,
        )
        latest_run = latest_run_rows[0] if latest_run_rows else None
        return bool(
            latest_run
            and str((latest_run.source_context or {}).get("table_digest") or "")
            == digest
        )

    @staticmethod
    def _mark_seen(job: AutoScanJob, item_key: str, digest: str) -> None:
        state = dict(job.scan_state or {})
        seen = dict(state.get("seen", {}))
        seen[item_key] = digest
        if len(seen) > 2000:
            seen = dict(list(seen.items())[-2000:])
        state["seen"] = seen
        job.scan_state = state


auto_scan_scheduler = AutoScanScheduler()
