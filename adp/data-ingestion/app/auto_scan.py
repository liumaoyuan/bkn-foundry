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
import threading
import time
from datetime import UTC, datetime, timedelta
from ftplib import FTP, FTP_TLS
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from croniter import croniter
from sqlalchemy import create_engine, func, inspect as sqlalchemy_inspect, or_, select, text

from .config import (
    AUTO_SCAN_DATABASE_FULL_SNAPSHOT_INTERVAL_SECONDS,
    AUTO_SCAN_FILE_STABILITY_SECONDS,
    AUTO_SCAN_FULL_HASH_INTERVAL_SECONDS,
    AUTO_SCAN_ENABLED,
    AUTO_SCAN_MAX_FILES_PER_RUN,
    AUTO_SCAN_TICK_SECONDS,
    MAX_UPLOAD_BYTES,
    MCP_ALLOWED_ROOTS,
)
from .database import (
    list_data_spaces,
    session_for_space,
)
from .data_source_service import resolved_source_config
from .dataset_service import (
    ensure_database_table_dataset,
    prepare_excel_sheet_runs,
)
from .file_inspector import inspect_file
from .ingestion_service import (
    content_fingerprint,
    create_ingestion_run,
    find_duplicate_ingestion_run,
)
from .instance_mount_service import mark_source_object_mounts_stale
from .models import (
    AutoScanJob,
    AutoScanEvent,
    AutoScanRun,
    DataSource,
    Dataset,
    DatasetPublication,
    DatasetRecord,
    IngestionRun,
    utc_now,
)
from .pipeline import run_pipeline
from .record_storage import (
    count_dedicated_records,
    delete_dedicated_source_records,
    lock_dataset_for_write,
    prune_dedicated_source_records,
)
from .source_connectors import (
    configured_table_names,
    database_incremental_query,
    database_source_query,
    database_url,
    load_sftp_private_key,
    request_api_source,
)
from .source_routing import route_scan_file


logger = logging.getLogger(__name__)
SUPPORTED_SUFFIXES = {
    ".csv",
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
        self._job_events: dict[str, tuple[threading.Event, threading.Event]] = {}
        self._cancel_requested: set[str] = set()
        self._event_lock = threading.Lock()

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
                db.query(AutoScanRun).filter(
                    AutoScanRun.status == "running"
                ).update(
                    {
                        AutoScanRun.status: "failed",
                        AutoScanRun.error_message: "服务重启导致扫描执行中断",
                        AutoScanRun.finished_at: utc_now(),
                    },
                    synchronize_session=False,
                )
                db.query(AutoScanJob).filter(
                    AutoScanJob.status == "running"
                ).update(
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
                await self.scan_due_jobs()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Automatic scan cycle failed")
            await asyncio.sleep(AUTO_SCAN_TICK_SECONDS)

    async def scan_due_jobs(self) -> int:
        job_refs: list[tuple[str, str]] = []
        for space in list_data_spaces():
            try:
                job_refs.extend(
                    (space.id, job_id)
                    for job_id in self._claim_due_jobs(space.id)
                )
            except Exception:
                logger.exception("Unable to scan data space %s", space.id)
        for space_id, job_id in job_refs:
            await asyncio.to_thread(self._scan_job_sync, job_id, space_id)
        return len(job_refs)

    def _claim_due_jobs(self, space_id: str) -> list[str]:
        db = session_for_space(space_id)
        try:
            now = utc_now()
            jobs = db.scalars(
                select(AutoScanJob)
                .where(
                    AutoScanJob.enabled.is_(True),
                    AutoScanJob.status != "running",
                    or_(
                        AutoScanJob.next_scan_at.is_(None),
                        AutoScanJob.next_scan_at <= now,
                    ),
                )
                .order_by(AutoScanJob.next_scan_at.asc())
                .limit(5)
            ).all()
            job_ids = [job.id for job in jobs]
            for job in jobs:
                job.status = "running"
                job.last_scan_at = now
                job.next_scan_at = next_scan_at(job, now)
            db.commit()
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
        # Manual "ingest this source" drains one 20-file batch at a time.
        # The limit prevents a source that changes on every read from looping forever.
        max_passes = 100 if drain else 1
        for _ in range(max_passes):
            db = session_for_space(space_id)
            try:
                job = db.get(AutoScanJob, job_id)
                if job is None:
                    raise LookupError("扫描任务不存在")
                if job.status == "running":
                    raise RuntimeError("扫描任务正在运行")
                job.status = "running"
                job.last_scan_at = utc_now()
                job.next_scan_at = next_scan_at(job, utc_now())
                db.commit()
            finally:
                db.close()
            await asyncio.to_thread(self._scan_job_sync, job_id, space_id)
            if not drain:
                break
            db = session_for_space(space_id)
            try:
                job = db.get(AutoScanJob, job_id)
                if job is None:
                    raise LookupError("扫描任务不存在")
                if job.last_error:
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

    async def cancel_job(self, job_id: str, timeout: float = 30.0) -> bool:
        with self._event_lock:
            self._cancel_requested.add(job_id)
            events = self._job_events.get(job_id)
            if events:
                events[0].set()
        if not events:
            return True
        finished = await asyncio.to_thread(events[1].wait, timeout)
        with self._event_lock:
            self._cancel_requested.discard(job_id)
        return bool(finished)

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
        scan_run = AutoScanRun(
            job_id=job.id,
            source_id=job.source_id,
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
    def _mark_publication_pending(db, dataset_id: str) -> None:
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
        previous_source_identity: str = "",
        message: str = "",
        details: dict[str, Any] | None = None,
    ) -> AutoScanEvent | None:
        if scan_run is None:
            return None
        event = AutoScanEvent(
            scan_run_id=scan_run.id,
            item_type=item_type,
            item_name=Path(item_name).name or item_name,
            source_identity=source_identity[:512],
            previous_source_identity=previous_source_identity[:512],
            change_type=change_type,
            status=status,
            ingestion_run_id=ingestion_run_id,
            message=message[:4000],
            details=details or {},
        )
        db.add(event)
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
        scan_run.error_message = error[:4000]
        scan_run.finished_at = utc_now()
        db.commit()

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
            job.status = "ready"
            job.updated_at = utc_now()
            db.commit()
            self._finish_scan_run(
                db,
                scan_run,
                status=(
                    "cancelled"
                    if self._is_cancelled(job_id)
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
            Path(item).expanduser().resolve()
            for item in MCP_ALLOWED_ROOTS
            if item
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
        iterator = root.rglob(job.file_pattern) if job.recursive else root.glob(job.file_pattern)
        candidates = [
            resolved_path
            for path in iterator
            if path.is_file()
            and path.suffix.lower() in SUPPORTED_SUFFIXES
            and not self._is_temporary_file(path.name)
            and (resolved_path := path.resolve()).is_relative_to(root)
            and any(resolved_path.is_relative_to(item) for item in allowed_roots)
        ]
        if scan_run is not None:
            scan_run.discovered_count = len(candidates)
        processed = 0
        attempted = 0
        visited = 0
        active_source_objects: set[str] = set()
        complete_snapshot = True
        previous_seen = dict((job.scan_state or {}).get("seen", {}))
        for resolved_path in sorted(candidates, key=lambda item: str(item)):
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
                continue
            try:
                stable = self._file_is_stable(resolved_path)
            except OSError as error:
                attempted += 1
                job.last_error = (
                    f"{resolved_path.name}: {type(error).__name__}: {error}"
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
                content = resolved_path.read_bytes()
            except OSError as error:
                attempted += 1
                job.last_error = (
                    f"{resolved_path.name}: {type(error).__name__}: {error}"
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
            succeeded = self._ingest_file(
                db,
                job,
                filename=resolved_path.name,
                content=content,
                space_id=space_id,
                source_object=source_object,
                source_context={"kind": "file", "path": str(resolved_path)},
            )
            attempted += 1
            run_id = job.last_run_id
            self._record_event(
                db,
                scan_run,
                item_type="file",
                item_name=resolved_path.name,
                source_identity=source_object,
                previous_source_identity=previous_identity[
                    len("local:"):
                ],
                change_type=change_type if succeeded else "failed",
                status="succeeded" if succeeded else "failed",
                ingestion_run_id=run_id,
                message=job.last_error if not succeeded else "",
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
                processed += 1
                db.commit()
        if complete_snapshot and not self._is_cancelled(job.id):
            self._reconcile_missing_objects(
                db,
                job,
                active_source_objects=active_source_objects,
                item_type="file",
                scan_run=scan_run,
                space_id=space_id,
            )
        remaining = max(0, len(candidates) - visited)
        if scan_run is not None:
            scan_run.remaining_count = remaining
        state = dict(job.scan_state or {})
        state["queue"] = {
            "discovered": len(candidates),
            "processed": visited,
            "failed": max(0, attempted - processed),
            "remaining": remaining,
        }
        job.scan_state = state
        if remaining:
            job.next_scan_at = utc_now() + timedelta(seconds=1)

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
                candidates: list[tuple[str, str, int | None, float | None]] = []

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

                walk_sftp(remote_path)
                processed = 0
                attempted = 0
                visited = 0
                active_source_objects: set[str] = set()
                complete_snapshot = True
                previous_seen = dict((job.scan_state or {}).get("seen", {}))
                for filename, full_path, size, modified in candidates:
                    if self._is_cancelled(job.id):
                        return
                    item_key = f"sftp:{host}:{full_path}"
                    active_source_objects.add(full_path)
                    visited += 1
                    if size is not None and size > MAX_UPLOAD_BYTES:
                        attempted += 1
                        job.last_error = self._oversized_file_error(filename, size)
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
                        self._record_event(
                            db,
                            scan_run,
                            item_type="file",
                            item_name=filename,
                            source_identity=full_path,
                            change_type="unchanged",
                            status="skipped",
                        )
                        continue
                    try:
                        with client.open(full_path, "rb") as handle:
                            content = handle.read()
                    except Exception as error:
                        attempted += 1
                        job.last_error = (
                            f"{filename}: {type(error).__name__}: {error}"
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
                    succeeded = self._ingest_file(
                        db,
                        job,
                        filename=filename,
                        content=content,
                        space_id=space_id,
                        source_object=full_path,
                        source_context={"kind": "sftp", "path": full_path},
                    )
                    attempted += 1
                    self._record_event(
                        db,
                        scan_run,
                        item_type="file",
                        item_name=filename,
                        source_identity=full_path,
                        previous_source_identity=previous_identity.rsplit(
                            ":", 1
                        )[-1]
                        if previous_identity
                        else "",
                        change_type=change_type if succeeded else "failed",
                        status="succeeded" if succeeded else "failed",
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

                walk_ftp(remote_path)
                processed = 0
                attempted = 0
                visited = 0
                active_source_objects: set[str] = set()
                complete_snapshot = True
                previous_seen = dict((job.scan_state or {}).get("seen", {}))
                for filename, full_path, size, modified in candidates:
                    if self._is_cancelled(job.id):
                        return
                    item_key = f"ftp:{host}:{full_path}"
                    active_source_objects.add(full_path)
                    visited += 1
                    if size is not None and size > MAX_UPLOAD_BYTES:
                        attempted += 1
                        job.last_error = self._oversized_file_error(filename, size)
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
                        self._record_event(
                            db,
                            scan_run,
                            item_type="file",
                            item_name=filename,
                            source_identity=full_path,
                            change_type="unchanged",
                            status="skipped",
                        )
                        continue
                    try:
                        buffer = io.BytesIO()
                        ftp.retrbinary(f"RETR {full_path}", buffer.write)
                        content = buffer.getvalue()
                    except Exception as error:
                        attempted += 1
                        job.last_error = (
                            f"{filename}: {type(error).__name__}: {error}"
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
                    succeeded = self._ingest_file(
                        db,
                        job,
                        filename=filename,
                        content=content,
                        space_id=space_id,
                        source_object=full_path,
                        source_context={"kind": "ftp", "path": full_path},
                    )
                    attempted += 1
                    self._record_event(
                        db,
                        scan_run,
                        item_type="file",
                        item_name=filename,
                        source_identity=full_path,
                        previous_source_identity=previous_identity.rsplit(
                            ":", 1
                        )[-1]
                        if previous_identity
                        else "",
                        change_type=change_type if succeeded else "failed",
                        status="succeeded" if succeeded else "failed",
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
        if not table_names:
            raise ValueError("请选择要同步的数据库表")
        job.scan_state = {
            **(job.scan_state or {}),
            "unchanged": False,
        }
        state = dict(job.scan_state or {})
        table_cursors = dict(state.get("table_cursors") or {})
        last_full_snapshots = dict(state.get("last_full_snapshots") or {})
        engine = create_engine(
            database_url(source_type, config),
            pool_pre_ping=True,
        )
        snapshots: list[dict[str, Any]] = []
        schema_name = str(config.get("schema_name") or "").strip()
        available_tables: set[str] = set()
        try:
            with engine.connect() as connection:
                inspector = sqlalchemy_inspect(engine)
                available_tables = {
                    *inspector.get_table_names(schema=schema_name or None),
                    *inspector.get_view_names(schema=schema_name or None),
                }
                for table_name in table_names:
                    if self._is_cancelled(job.id):
                        return
                    source_object = (
                        f"{schema_name}.{table_name}"
                        if schema_name
                        else table_name
                    )
                    if table_name not in available_tables:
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
                        configured_sync_mode = str(
                            config.get("sync_mode") or "full"
                        ).strip().lower()
                        watermark_column = str(
                            config.get("watermark_column") or ""
                        ).strip()
                        last_full_at = last_full_snapshots.get(source_object)
                        full_due = self._full_snapshot_due(last_full_at)
                        incremental = bool(
                            configured_sync_mode == "incremental"
                            and watermark_column
                            and primary_keys
                            and not full_due
                        )
                        cursor = (
                            str(table_cursors.get(source_object) or "")
                            or str(config.get("initial_cursor") or "")
                        )
                        query_config = {
                            **config,
                            "table_name": table_name,
                            "sync_mode": (
                                "incremental" if incremental else "full"
                            ),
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
                        if not query.lower().startswith("select"):
                            raise ValueError("数据库扫描只允许配置 SELECT 查询")
                        result = connection.execute(text(query))
                        rows = [dict(row) for row in result.mappings().all()]
                        rows.sort(
                            key=lambda row: json.dumps(
                                row,
                                sort_keys=True,
                                default=str,
                                ensure_ascii=False,
                            )
                        )
                        snapshots.append(
                            {
                                "table_name": table_name,
                                "source_object": source_object,
                                "columns": columns,
                                "primary_keys": primary_keys,
                                "rows": rows,
                                "incremental": incremental,
                                "watermark_column": watermark_column,
                                "cursor_before": cursor,
                                "cursor_after": (
                                    _json_value(
                                        max(
                                            (
                                                row.get(watermark_column)
                                                for row in rows
                                                if row.get(watermark_column)
                                                not in (None, "")
                                            ),
                                            default=cursor,
                                        )
                                    )
                                    if incremental
                                    else ""
                                ),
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
            engine.dispose()

        base_dataset = db.get(Dataset, job.dataset_id) if job.dataset_id else None
        if job.routing_mode != "routes" and base_dataset is None:
            raise LookupError("数据库同步模板数据集不存在")
        active_source_objects: set[str] = set()
        state = dict(job.scan_state or {})
        table_schemas = dict(state.get("table_schemas") or {})
        routed_dataset_ids = set(state.get("route_dataset_ids") or [])
        if scan_run is not None:
            scan_run.discovered_count = len(table_names)
        for snapshot in snapshots:
            if self._is_cancelled(job.id):
                return
            source_object = str(snapshot["source_object"])
            active_source_objects.add(source_object)
            if snapshot.get("error"):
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
            rows = list(snapshot["rows"])
            columns = list(snapshot["columns"])
            primary_keys = list(snapshot["primary_keys"])
            incremental = bool(snapshot.get("incremental"))
            watermark_column = str(snapshot.get("watermark_column") or "")
            cursor_before = str(snapshot.get("cursor_before") or "")
            cursor_after = str(snapshot.get("cursor_after") or "")
            if job.routing_mode == "routes":
                dataset_id, template_code = route_scan_file(
                    db,
                    job=job,
                    file_type="csv",
                    filename=f"{source_object}.csv",
                    table_name=source_object,
                )
                routed_dataset_ids.add(dataset_id)
                dataset = db.get(Dataset, dataset_id)
                if dataset is None:
                    raise LookupError(f"路由目标数据集不存在：{dataset_id}")
            elif len(table_names) == 1:
                dataset = base_dataset
                if dataset is None:
                    raise LookupError("数据库同步模板数据集不存在")
                dataset_id = dataset.id
                template_code = job.template_code
            else:
                if base_dataset is None:
                    raise LookupError("数据库同步模板数据集不存在")
                dataset = ensure_database_table_dataset(
                    db,
                    base_dataset=base_dataset,
                    source_id=source.id,
                    schema_name=schema_name,
                    table_name=str(snapshot["table_name"]),
                )
                dataset_id = dataset.id
                template_code = job.template_code
            current_state = dict(job.scan_state or {})
            table_dataset_ids = list(current_state.get("table_dataset_ids") or [])
            if dataset.id not in table_dataset_ids:
                table_dataset_ids.append(dataset.id)
            current_state["table_dataset_ids"] = table_dataset_ids
            job.scan_state = current_state
            dataset = lock_dataset_for_write(db, dataset.id) or dataset
            if not list(dataset.upsert_keys or []) and primary_keys:
                usable_keys = [
                    key
                    for key in primary_keys
                    if not rows or key in rows[0]
                ]
                if usable_keys:
                    dataset.upsert_keys = usable_keys
                    db.commit()
            column_names = sorted(
                str(column["name"]) for column in columns
            )
            previous = (
                table_schemas.get(source_object)
                if isinstance(table_schemas.get(source_object), dict)
                else {}
            )
            previous_columns = {
                str(item) for item in previous.get("columns", [])
            }
            previous_pks = [
                str(item) for item in previous.get("primary_keys", [])
            ]
            removed_columns = sorted(
                previous_columns - set(column_names)
            ) if previous_columns else []
            schema_changed = bool(
                previous_columns and previous_columns != set(column_names)
            ) or bool(
                previous_pks and previous_pks != primary_keys
            )
            if schema_changed:
                requires_remapping = bool(
                    removed_columns or (
                        previous_pks and previous_pks != primary_keys
                    )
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
                    status="requires_confirmation" if requires_remapping else "warning",
                    message=message,
                    details={
                        "removed_columns": removed_columns,
                        "primary_keys_before": previous_pks,
                        "primary_keys_after": primary_keys,
                    },
                )
                metadata = dict(dataset.source_metadata or {})
                metadata.update(
                    {
                        "schema_review_required": requires_remapping,
                        "schema_warning": message,
                    }
                )
                dataset.source_metadata = metadata
                if requires_remapping:
                    job.last_error = job.last_error or message
                    db.commit()
                    continue
            table_schemas[source_object] = {
                "columns": column_names,
                "primary_keys": primary_keys,
            }
            current = dict(job.scan_state or {})
            current["table_schemas"] = table_schemas
            job.scan_state = current
            db.commit()
            item_key = f"database:{job.id}:{source_object}"
            if not rows:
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
                    continue
                self._clear_source_object_snapshot(
                    db,
                    job,
                    source_id=source.id,
                    source_object=source_object,
                    dataset_id=dataset.id,
                    space_id=space_id,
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
                continue
            buffer = io.StringIO(newline="")
            writer = csv.DictWriter(buffer, fieldnames=column_names)
            writer.writeheader()
            for row in rows:
                writer.writerow(
                    {
                        key: _json_value(row.get(key))
                        for key in column_names
                    }
                )
            content = buffer.getvalue().encode("utf-8-sig")
            digest = hashlib.sha256(content).hexdigest()
            if not incremental and (
                self._already_seen(job, item_key, digest)
                or self._latest_database_digest_matches(
                    db,
                    job,
                    source_object=source_object,
                    digest=digest,
                    dataset_id=dataset_id,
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
                message=run.error_message,
                details={"digest": digest, "columns": columns},
            )
            if run.status == "success":
                self._mark_seen(job, item_key, digest)
                current_state = dict(job.scan_state or {})
                if incremental:
                    current_state["table_cursors"] = {
                        **dict(current_state.get("table_cursors") or {}),
                        source_object: cursor_after,
                    }
                else:
                    current_state["last_full_snapshots"] = {
                        **dict(current_state.get("last_full_snapshots") or {}),
                        source_object: utc_now().isoformat(),
                    }
                    current_state["table_cursors"] = {
                        **dict(current_state.get("table_cursors") or {}),
                        source_object: (
                            _json_value(
                                max(
                                    (
                                        row.get(watermark_column)
                                        for row in rows
                                        if watermark_column
                                        and row.get(watermark_column)
                                        not in (None, "")
                                    ),
                                    default="",
                                )
                            )
                            if watermark_column
                            else ""
                        ),
                    }
                current_state["unchanged"] = False
                job.scan_state = current_state
                db.commit()
        job.scan_state = {
            **(job.scan_state or {}),
            "route_dataset_ids": sorted(routed_dataset_ids),
        }
        self._reconcile_missing_objects(
            db,
            job,
            active_source_objects=active_source_objects,
            item_type="table",
            scan_run=scan_run,
            space_id=space_id,
        )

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
        request_config = dict(config)
        conditional_headers = dict(config.get("headers") or {})
        if api_state.get("etag"):
            conditional_headers["If-None-Match"] = str(api_state["etag"])
        if api_state.get("last_modified"):
            conditional_headers["If-Modified-Since"] = str(
                api_state["last_modified"]
            )
        request_config["headers"] = conditional_headers
        response_metadata: dict[str, Any] = {}
        filename, content, row_count = request_api_source(
            request_config,
            source_name=source.name,
            response_metadata=response_metadata,
        )
        digest = hashlib.sha256(content).hexdigest()
        item_key = f"api:{source.id}:{config.get('url', '')}"
        source_object = str(config.get("url") or source.name)
        if response_metadata.get("not_modified"):
            self._record_event(
                db,
                scan_run,
                item_type="api",
                item_name=source.name,
                source_identity=source_object,
                change_type="unchanged",
                status="skipped",
                message="ETag 或 Last-Modified 未变化。",
            )
            return
        if self._already_seen(job, item_key, digest):
            self._record_event(
                db,
                scan_run,
                item_type="api",
                item_name=source.name,
                source_identity=source_object,
                change_type="unchanged",
                status="skipped",
            )
            return
        previous_schema = str(api_state.get("schema_digest") or "")
        current_schema = str(response_metadata.get("schema_digest") or "")
        if previous_schema and current_schema and previous_schema != current_schema:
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
        if row_count == 0:
            dataset_id, _template_code = route_scan_file(
                db,
                job=job,
                file_type="csv",
                filename=filename,
            )
            self._clear_source_object_snapshot(
                db,
                job,
                source_id=source.id,
                source_object=source_object,
                dataset_id=dataset_id,
                space_id=space_id,
            )
            self._mark_seen(job, item_key, digest)
            api_state.update(
                {
                    key: response_metadata[key]
                    for key in (
                        "etag",
                        "last_modified",
                        "final_url",
                        "schema_digest",
                    )
                    if response_metadata.get(key)
                }
            )
            state["api"] = api_state
            job.scan_state = state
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
            db.commit()
            return
        succeeded = self._ingest_file(
            db,
            job,
            filename=filename,
            content=content,
            space_id=space_id,
            source_object=source_object,
            source_context={"kind": "api", "url": str(config.get("url") or "")},
        )
        self._record_event(
            db,
            scan_run,
            item_type="api",
            item_name=source.name,
            source_identity=source_object,
            change_type="modified" if succeeded else "failed",
            status="succeeded" if succeeded else "failed",
            ingestion_run_id=job.last_run_id,
            message=job.last_error if not succeeded else "",
            details=response_metadata,
        )
        if succeeded:
            self._mark_seen(job, item_key, digest)
            api_state.update(
                {
                    key: response_metadata[key]
                    for key in (
                        "etag",
                        "last_modified",
                        "final_url",
                        "schema_digest",
                    )
                    if response_metadata.get(key)
                }
            )
            state = dict(job.scan_state or {})
            state["api"] = api_state
            job.scan_state = state
            db.commit()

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
        inspection = inspect_file(filename, content)
        if template_code == "auto":
            template_code = inspection["recommended_pipeline"]
        duplicate = (
            find_duplicate_ingestion_run(
                db,
                dataset_id=dataset_id,
                fingerprint=content_fingerprint(content),
                source_id=job.source_id,
                source_object=source_object,
            )
            if dedupe_existing_file
            else None
        )
        if duplicate is not None:
            job.last_run_id = duplicate.id
            job.scan_state = {
                **(job.scan_state or {}),
                "unchanged": True,
            }
            db.commit()
            return duplicate
        run = create_ingestion_run(
            db,
            filename=filename,
            content=content,
            dataset_id=dataset_id,
            template_code=template_code,
            source_id=job.source_id,
            space_id=space_id,
            source_object=source_object,
            source_context=source_context,
            inspection_override=inspection,
        )
        snapshot_fingerprints = run_pipeline(run.id, space_id)
        db.refresh(run)
        job.last_run_id = run.id
        if run.status == "success":
            if replace_source_object and snapshot_fingerprints is not None:
                self._replace_source_object_records(
                    db,
                    job,
                    dataset_id=dataset_id,
                    source_object=run.source_object,
                    fingerprints=snapshot_fingerprints,
                )
            job.processed_count += 1
            self._mark_publication_pending(db, dataset_id or job.dataset_id)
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
    ) -> bool:
        if len(content) > MAX_UPLOAD_BYTES:
            job.last_error = self._oversized_file_error(filename, len(content))
            return False
        source_context = dict(source_context or {})
        source_context.setdefault(
            "dedupe_scope",
            source_object or filename,
        )
        inspection = inspect_file(filename, content)
        if inspection.get("requires_header_confirmation"):
            job.last_error = (
                f"{filename}: 表头识别不可靠，自动扫描已暂停该文件。"
                "请先人工确认表头解析方案后再入库。"
            )
            db.commit()
            return False
        dataset_id, template_code = route_scan_file(
            db,
            job=job,
            file_type=str(inspection["file_type"]),
            filename=filename,
            table_name=str((source_context or {}).get("table_name") or ""),
        )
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
                replace_source_object=replace_source_object,
                dedupe_existing_file=dedupe_existing_file,
            )
            return run.status == "success"

        base_dataset = db.get(Dataset, dataset_id)
        if base_dataset is None:
            raise LookupError("Excel Sheet 命名基准数据集不存在")
        if template_code == "auto":
            template_code = inspection["recommended_pipeline"]
        plans = prepare_excel_sheet_runs(
            db,
            base_dataset=base_dataset,
            filename=filename,
            content=content,
            template_code=template_code,
            source_id=job.source_id,
            space_id=space_id,
            source_object=source_object,
            source_context=source_context,
            inspection=inspection,
        )
        all_succeeded = True
        for plan in plans:
            run = plan.run
            if not plan.duplicate:
                snapshot_fingerprints = run_pipeline(run.id, space_id)
                db.refresh(run)
                if run.status == "success" and replace_source_object and snapshot_fingerprints is not None:
                    self._replace_source_object_records(
                        db,
                        job,
                        dataset_id=plan.dataset.id,
                        source_object=run.source_object,
                        fingerprints=snapshot_fingerprints,
                    )
            job.last_run_id = run.id
            if run.status == "success":
                job.processed_count += 1
                self._mark_publication_pending(db, plan.dataset.id)
            else:
                all_succeeded = False
                if run.error_message:
                    job.last_error = job.last_error or run.error_message
        state = dict(job.scan_state or {})
        sheet_dataset_ids = list(state.get("sheet_dataset_ids") or [])
        for plan in plans:
            if plan.dataset.id not in sheet_dataset_ids:
                sheet_dataset_ids.append(plan.dataset.id)
        job.scan_state = {
            **state,
            "unchanged": False,
            "sheet_dataset_ids": sheet_dataset_ids,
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
    def _refresh_dataset_record_count(db, dataset: Dataset) -> None:
        if dataset.physical_table:
            dataset.record_count = count_dedicated_records(
                db.get_bind(),
                dataset.physical_table,
            )
            return
        dataset.record_count = int(
            db.scalar(
                select(func.count(DatasetRecord.id)).where(
                    DatasetRecord.dataset_id == dataset.id
                )
            )
            or 0
        )

    def _replace_source_object_records(
        self,
        db,
        job: AutoScanJob,
        *,
        dataset_id: str = "",
        source_object: str,
        fingerprints: set[str],
    ) -> None:
        dataset = db.get(Dataset, dataset_id or job.dataset_id)
        if dataset is None:
            return
        if dataset.physical_table:
            delete_dedicated_source_records(
                db.get_bind(),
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
                db.query(DatasetRecord).filter(
                    DatasetRecord.id.in_(stale_ids)
                ).delete(synchronize_session=False)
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
            str(item)
            for item in tracked_by_type.get(item_type, [])
            if str(item)
        }
        missing_counts = dict(state.get("missing_objects") or {})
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
            )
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
        job.scan_state = state
        db.commit()

    def _delete_source_object_records(
        self,
        db,
        job: AutoScanJob,
        *,
        source_object: str,
        space_id: str,
    ) -> None:
        state = job.scan_state or {}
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
            mark_source_object_mounts_stale(
                db,
                source_space_id=space_id,
                dataset_id=dataset.id,
                source_object=source_object,
                actor="auto-scan",
            )
            if dataset.physical_table:
                delete_dedicated_source_records(
                    db.get_bind(),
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
        return (
            lower.startswith("~$")
            or lower.endswith((".tmp", ".part", ".crdownload"))
        )

    @staticmethod
    def _file_is_stable(path: Path) -> bool:
        before = path.stat()
        time.sleep(max(0.0, AUTO_SCAN_FILE_STABILITY_SECONDS))
        after = path.stat()
        return (
            before.st_size == after.st_size
            and before.st_mtime_ns == after.st_mtime_ns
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
            unchanged = (
                int(metadata.get("size") or -1) == int(size)
                and int(metadata.get("modified_ns") or -1) == int(modified_ns)
            )
            checked_at = datetime.fromisoformat(
                str(metadata.get("hash_checked_at") or "")
            )
        except (TypeError, ValueError):
            return False
        if not unchanged:
            return False
        return (
            utc_now() - checked_at
        ).total_seconds() < max(0, AUTO_SCAN_FULL_HASH_INTERVAL_SECONDS)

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
        return (
            utc_now() - parsed
        ).total_seconds() >= max(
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
                return datetime.strptime(text, fmt).replace(
                    tzinfo=UTC
                ).timestamp()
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
    ) -> None:
        target_dataset_id = dataset_id or job.dataset_id
        dataset = db.get(Dataset, target_dataset_id) if target_dataset_id else None
        if dataset is None:
            return
        mark_source_object_mounts_stale(
            db,
            source_space_id=space_id,
            dataset_id=dataset.id,
            source_object=source_object,
            actor="auto-scan",
        )
        if dataset.physical_table:
            delete_dedicated_source_records(
                db.get_bind(),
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
                    db.get_bind(),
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
        return (
            Path(filename).suffix.lower() in SUPPORTED_SUFFIXES
            and fnmatch.fnmatch(filename, pattern or "*")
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
    ) -> bool:
        target_dataset_id = dataset_id or job.dataset_id
        dataset = db.get(Dataset, target_dataset_id) if target_dataset_id else None
        if dataset is None or int(dataset.record_count or 0) <= 0:
            return False
        latest_run = db.scalar(
            select(IngestionRun)
            .where(
                IngestionRun.dataset_id == target_dataset_id,
                IngestionRun.source_id == job.source_id,
                IngestionRun.source_object == source_object,
                IngestionRun.status == "success",
            )
            .order_by(IngestionRun.created_at.desc())
            .limit(1)
        )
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
