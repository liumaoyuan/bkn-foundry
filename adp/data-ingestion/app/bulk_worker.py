# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import asyncio
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
import hashlib
import logging
import mimetypes
from pathlib import Path
import random
import socket
import threading
import time
from typing import Any
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.exc import OperationalError

from .bulk_batch_service import (
    claim_ready_item,
    complete_bulk_item,
    fail_bulk_item,
    refresh_batch_state,
    renew_bulk_lease,
    wait_item_for_expansion,
)
from .bulk_upload_service import cleanup_bulk_staging, staging_usage_bytes
from .config import (
    BULK_BATCH_HEARTBEAT_SECONDS,
    BULK_BATCH_LEASE_SECONDS,
    BULK_BATCH_POLL_SECONDS,
    BULK_BATCH_STAGING_RETENTION_HOURS,
    BULK_BATCH_WORKERS,
    DB_PRESSURE_MONITOR_SECONDS,
    STORAGE_DIR,
    STRUCTURED_SEGMENT_BYTES,
    STRUCTURED_SEGMENT_ROWS,
)
from .database import list_data_spaces, session_for_space
from .models import (
    BulkBatch,
    BulkBatchItem,
    Dataset,
    DatasetExportTask,
    IngestionRun,
    utc_now,
)
from .publication_context import remembered_publication_context
from .report_graph.models import ExtractionRun
from .runtime_metrics import (
    increment,
    observe_ms,
    observe_throughput,
    pressure_active,
    set_gauge,
)
from .storage import storage


FILE_KINDS = {
    "file_ingestion",
    "excel_workbook",
}
REPORT_KINDS = {"report_extraction", "report_agent_extraction"}
EXPORT_KINDS = {"dataset_export"}
ALL_KINDS = FILE_KINDS | REPORT_KINDS | EXPORT_KINDS
_WORKER_ID = (
    f"bulk-{socket.gethostname()}-{threading.get_ident()}-{uuid4().hex[:8]}"
)
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _ClaimedItem:
    id: str
    batch_id: str
    space_id: str
    parent_item_id: str
    kind: str
    claim_token: str
    file_path: str
    filename: str
    source_object: str
    source_id: str
    target_dataset_id: str
    target_table_id: str
    target_graph_id: str
    template_code: str
    rule_profile_id: str
    structured_profile_id: str
    structured_profile_version: int
    schema_snapshot: dict[str, Any]
    table_type: str
    target_report_id: str
    ingestion_run_id: str
    extraction_run_id: str
    export_task_id: str
    checkpoint: dict[str, Any]
    metadata: dict[str, Any]
    created_by: str

    @classmethod
    def from_model(cls, item: BulkBatchItem, claim_token: str) -> "_ClaimedItem":
        return cls(
            id=item.id,
            batch_id=item.batch_id,
            space_id=item.space_id,
            parent_item_id=str(item.parent_item_id or ""),
            kind=item.item_kind,
            claim_token=claim_token,
            file_path=item.file_path or item.staging_path,
            filename=item.filename,
            source_object=item.source_object,
            source_id=item.source_id,
            target_dataset_id=str(item.target_dataset_id or ""),
            target_table_id=str(item.target_table_id or ""),
            target_graph_id=str(item.target_graph_id or ""),
            template_code=item.template_code,
            rule_profile_id=item.rule_profile_id,
            structured_profile_id=item.structured_profile_id,
            structured_profile_version=item.structured_profile_version,
            schema_snapshot=dict(item.schema_snapshot or {}),
            table_type=item.table_type,
            target_report_id=item.target_report_id,
            ingestion_run_id=str(item.ingestion_run_id or ""),
            extraction_run_id=str(item.extraction_run_id or ""),
            export_task_id=str(item.export_task_id or ""),
            checkpoint=dict(item.checkpoint or {}),
            metadata=dict(item.item_metadata or {}),
            created_by=item.created_by if hasattr(item, "created_by") else "",
        )


def _retryable_error(error: BaseException) -> bool:
    if isinstance(error, (TimeoutError, ConnectionError, OSError, OperationalError)):
        return True
    name = type(error).__name__.lower()
    message = str(error).lower()
    return any(
        marker in name or marker in message
        for marker in (
            "capacity",
            "timeout",
            "timed out",
            "temporar",
            "deadlock",
            "operationalerror",
            "connection reset",
            "connection refused",
            "can't connect to mysql",
            "lost connection",
            "server has gone away",
            "broken pipe",
            "database is locked",
            "too many connections",
        )
    )


def _log_worker_future(item_id: str, future: Future[Any]) -> None:
    try:
        future.result()
    except Exception:
        logger.exception("Bulk batch worker crashed item_id=%s", item_id)


def _deadlock_error(error: OperationalError) -> bool:
    original = getattr(error, "orig", None)
    code = getattr(original, "args", [None])[0]
    message = str(error).lower()
    return code in {1205, 1213} or "deadlock" in message or "lock wait timeout" in message


def _read_file(path: str) -> bytes:
    normalized = str(path or "").removeprefix("file://").strip()
    if not normalized:
        raise ValueError("批次项缺少可读取文件")
    file_path = Path(normalized)
    if not file_path.is_file():
        raise FileNotFoundError(f"批次暂存文件不存在：{file_path.name}")
    return file_path.read_bytes()


def _file_sha256(path: str) -> tuple[str, int]:
    normalized = str(path or "").removeprefix("file://").strip()
    file_path = Path(normalized)
    if not file_path.is_file():
        raise FileNotFoundError(f"批次暂存文件不存在：{file_path.name}")
    digest = hashlib.sha256()
    size = 0
    with file_path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            size += len(chunk)
            digest.update(chunk)
    return digest.hexdigest(), size


def _cancel_requested(space_id: str, item_id: str) -> bool:
    db = session_for_space(space_id)
    try:
        item = db.get(BulkBatchItem, item_id)
        if item is None:
            return True
        batch = db.get(BulkBatch, item.batch_id)
        return bool(
            batch is not None
            and (
                batch.cancel_requested
                or (item.checkpoint or {}).get("cancel_requested")
            )
        )
    finally:
        db.close()


def _run_existing_ingestion(item: _ClaimedItem) -> dict[str, Any]:
    from .pipeline import run_pipeline

    db = session_for_space(item.space_id)
    already_finished = False
    run = None
    try:
        run = db.get(IngestionRun, item.ingestion_run_id)
        if run is None:
            raise LookupError("批次关联的入库运行不存在")
        bulk_item = db.get(BulkBatchItem, item.id)
        if bulk_item is not None and bulk_item.ingestion_run_id != run.id:
            bulk_item.ingestion_run_id = run.id
        if run.status in {"success", "success_with_warnings"}:
            return {
                "ingestion_run_id": run.id,
                "status": run.status,
                "inserted_count": run.inserted_count,
                "updated_count": run.updated_count,
                "duplicate_count": run.duplicate_count,
                "error_count": run.error_count,
            }
        if run.status == "cancelled":
            raise _Cancelled(run.error_message or "入库任务已取消")
        if run.status == "running" and run.started_at is not None:
            age = (utc_now() - run.started_at).total_seconds()
            if age < max(30, BULK_BATCH_LEASE_SECONDS * 2):
                raise TimeoutError("入库运行仍由原执行器处理，稍后重试")
        source_uri = str(run.source_path or item.file_path or "").strip()
        local_source: Path | None = None
        if source_uri and not source_uri.startswith("s3://"):
            local_source = Path(source_uri.removeprefix("file://"))
            if not local_source.is_absolute():
                local_source = STORAGE_DIR / local_source
            local_source = local_source.resolve()
        if local_source is not None and local_source.is_file():
            if (
                "bulk-staging" in local_source.as_posix()
                or not str(run.source_path or "").strip()
            ):
                with local_source.open("rb") as stream:
                    run.source_path = storage.save_stream(
                        "raw",
                        run.id,
                        run.original_name or item.filename,
                        stream,
                        space_id=item.space_id,
                    )
        elif not source_uri or not storage.exists(source_uri):
            missing_name = (
                Path(source_uri).name if source_uri else item.filename
            )
            raise FileNotFoundError(f"原始文件不存在：{missing_name}")
        run.bulk_batch_id = item.batch_id
        run.bulk_item_id = item.id
        if (item.checkpoint or {}).get("cancel_requested"):
            run.cancel_requested = True
        db.commit()
        run_id = run.id
        dataset_id = run.dataset_id
    except Exception as error:
        if run is not None and run.status == "queued":
            run.status = "failed"
            run.cancel_requested = False
            run.finished_at = utc_now()
            run.error_message = f"{type(error).__name__}: {error}"[:4000]
            db.commit()
        raise
    finally:
        db.close()

    publication_context = remembered_publication_context(
        item.space_id,
        subject=str(item.metadata.get("owner_subject") or ""),
    )
    run_pipeline(
        run_id,
        item.space_id,
        publish_context=publication_context,
        auto_publish=False,
    )

    verify_db = session_for_space(item.space_id)
    try:
        run = verify_db.get(IngestionRun, run_id)
        if run is None:
            raise LookupError("入库运行完成后不存在")
        if run.status in {"success", "success_with_warnings"}:
            result = {
                "ingestion_run_id": run.id,
                "status": run.status,
                "inserted_count": run.inserted_count,
                "updated_count": run.updated_count,
                "duplicate_count": run.duplicate_count,
                "error_count": run.error_count,
            }
            if not item.parent_item_id:
                try:
                    candidate = Path(item.file_path).resolve()
                    if "bulk-staging" in str(candidate).replace("\\", "/"):
                        candidate.unlink(missing_ok=True)
                except OSError:
                    pass
            return result
        if run.status == "cancelled":
            if not (item.checkpoint or {}).get("manual_retry"):
                raise _Cancelled(run.error_message or "入库任务已取消")
            run.status = "queued"
            run.cancel_requested = False
            run.started_at = None
            run.finished_at = None
            run.error_message = ""
        elif run.status == "failed":
            error_message = run.error_message or "入库任务失败"
            retryable = _retryable_error(RuntimeError(error_message))
            run.cancel_requested = False
            run.status = "queued"
            run.started_at = None
            run.finished_at = None
            run.error_message = ""
            verify_db.commit()
            if retryable:
                raise TimeoutError(error_message)
            raise RuntimeError(error_message)
        raise RuntimeError(run.error_message or f"入库任务状态异常：{run.status}")
    finally:
        verify_db.close()
    if not item.parent_item_id:
        try:
            candidate = Path(item.file_path).resolve()
            if "bulk-staging" in str(candidate).replace("\\", "/"):
                candidate.unlink(missing_ok=True)
        except OSError:
            pass


class _Cancelled(RuntimeError):
    pass


def _create_or_reuse_ingestion(item: _ClaimedItem) -> tuple[str, bool]:
    from .dataset_table_service import (
        match_or_create_dataset_table,
        resolve_dataset_table,
    )
    from .ingestion_service import (
        content_fingerprint,
        create_ingestion_run,
        find_duplicate_ingestion_run,
        ingestion_dedupe_fingerprint,
    )
    from .file_inspector import inspect_file
    from .structured_ingestion import structured_format
    from .structured_segments import (
        sample_segment_rows,
        stage_structured_file,
    )
    from .structured_profile_service import (
        profile_snapshot_payload,
        resolve_structured_profile,
    )
    from .record_storage import lock_dataset_for_write

    structured_file = bool(structured_format(item.filename))
    if structured_file:
        content = b""
        file_sha256, file_size = _file_sha256(item.file_path)
    else:
        content = _read_file(item.file_path)
        file_sha256 = ""
        file_size = len(content)
    sheet_name = str(item.metadata.get("sheet_name") or "").strip()
    parse_plan = item.metadata.get("parse_plan")
    source_context = {
        "kind": item.metadata.get("source_kind") or "bulk_upload",
        "filename": item.filename,
        "sheet_name": sheet_name,
        "parse_plan": parse_plan if isinstance(parse_plan, dict) else {},
        "owner_subject": item.metadata.get("owner_subject") or "",
        "owner_is_admin": bool(item.metadata.get("owner_is_admin")),
    }
    if item.target_table_id:
        source_context["table_id"] = item.target_table_id

    db = session_for_space(item.space_id)
    try:
        lock_dataset_for_write(db, item.target_dataset_id)
        existing = db.scalar(
            select(IngestionRun).where(
                IngestionRun.bulk_batch_id == item.batch_id,
                IngestionRun.bulk_item_id == item.id,
            )
        )
        if existing is not None:
            bulk_item = db.get(BulkBatchItem, item.id)
            if bulk_item is not None:
                bulk_item.ingestion_run_id = existing.id
                db.commit()
            return existing.id, False
        structured_snapshot: dict[str, Any] | None = None
        effective_profile: dict[str, Any] | None = None
        if structured_file:
            inline_snapshot = item.metadata.get("structured_profile")
            inline_config = (
                inline_snapshot.get("config")
                if isinstance(inline_snapshot, dict)
                and isinstance(inline_snapshot.get("config"), dict)
                else inline_snapshot
                if isinstance(inline_snapshot, dict)
                else None
            )
            profile_id = item.structured_profile_id or (
                str(inline_snapshot.get("profile_id") or "")
                if isinstance(inline_snapshot, dict)
                else ""
            )
            profile_version = item.structured_profile_version or (
                int(inline_snapshot.get("profile_version") or 0)
                if isinstance(inline_snapshot, dict)
                else 0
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
                inline_profile=inline_config,
            )
            spec = spec.for_format(structured_format(item.filename))
            effective_profile = spec.to_dict()
            work_parent = (STORAGE_DIR / "structured-work").resolve()
            work_parent.mkdir(parents=True, exist_ok=True)
            work_dir = (work_parent / item.id / "segments").resolve()
            bundle = stage_structured_file(
                item.filename,
                Path(item.file_path),
                profile=spec,
                source_context={"parse_plan": source_context.get("parse_plan")},
                work_dir=work_dir,
                allowed_parent=work_parent,
                segment_rows=STRUCTURED_SEGMENT_ROWS,
                segment_bytes=STRUCTURED_SEGMENT_BYTES,
            )
            preview_rows = sample_segment_rows(
                bundle.segments,
                limit=20,
            )
            structured_metadata = dict(bundle.metadata)
            inspection = {
                "filename": item.filename,
                "file_type": "structured",
                "media_type": mimetypes.guess_type(item.filename)[0]
                or "application/octet-stream",
                "size": file_size,
                "recommended_pipeline": "structured_standard",
                "preview_type": "table",
                "columns": list(structured_metadata.get("columns") or []),
                "rows": preview_rows,
                "metadata": structured_metadata,
                "warnings": list(
                    structured_metadata.get("warnings") or []
                ),
                "parse_plan": {
                    "record_path": str(
                        structured_metadata.get("record_path") or ""
                    ),
                    "structured_profile": effective_profile,
                },
            }
            structured_snapshot = profile_snapshot_payload(
                profile_id=resolved_profile_id,
                profile_version=resolved_profile_version,
                checksum=checksum,
                spec=spec,
            )
            structured_snapshot["schema_snapshot"] = {
                "field_schema": list(
                    structured_metadata.get("field_schema")
                    or []
                ),
                "schema_version": str(
                    structured_metadata.get("schema_version")
                    or ""
                ),
                "source": "full_scan",
            }
            source_context["structured_profile"] = structured_snapshot
            source_context["structured_work_dir"] = str(bundle.work_dir)
            source_context["parse_plan"] = dict(
                inspection.get("parse_plan") or {}
            )
        else:
            inspection = inspect_file(
                item.filename,
                content,
                sheet_plans=(
                    {sheet_name or item.filename: parse_plan}
                    if isinstance(parse_plan, dict) and parse_plan
                    else None
                ),
            )
        if inspection.get("file_type") == "excel" and sheet_name:
            selected = next(
                (
                    sheet
                    for sheet in inspection.get("sheets") or []
                    if str(sheet.get("name") or "") == sheet_name
                ),
                None,
            )
            if selected is None:
                raise ValueError("批次指定的 Excel 工作表不存在")
            inspection = {
                **inspection,
                "columns": list(selected.get("columns") or []),
                "rows": list(selected.get("rows") or []),
                "metadata": selected.get("metadata") or {},
                "sheet_name": sheet_name,
            }
        fingerprint = file_sha256 or content_fingerprint(content)
        dedupe_plan = (
            source_context.get("parse_plan")
            if inspection.get("file_type") == "structured"
            else parse_plan
            if inspection.get("file_type") == "excel" and sheet_name
            else None
        )
        dedupe_fingerprint = (
            ingestion_dedupe_fingerprint(
                content,
                parse_plans=dedupe_plan,
                content_sha256=fingerprint,
            )
            if dedupe_plan
            else fingerprint
        )
        duplicate = find_duplicate_ingestion_run(
            db,
            dataset_id=item.target_dataset_id,
            fingerprint=fingerprint,
            template_code=item.template_code,
            dedupe_fingerprint=dedupe_fingerprint,
        )
        if duplicate is not None:
            return duplicate.id, True
        target_table = None
        if item.target_table_id:
            target_table, _tables, _error = resolve_dataset_table(
                db,
                dataset_id=item.target_dataset_id,
                table_id=item.target_table_id,
                create_default=False,
            )
            if target_table is None:
                raise ValueError("批次指定的目标表不存在或不属于目标数据集")
        elif structured_file:
            dataset = db.get(Dataset, item.target_dataset_id)
            if dataset is None:
                raise ValueError("目标数据集不存在")
            target_table, table_action, table_reason = (
                match_or_create_dataset_table(
                    db,
                    dataset=dataset,
                    inspection=inspection,
                    filename=item.filename,
                    template_code=item.template_code,
                    source_object=item.source_object or item.filename,
                    source_id=item.source_id or None,
                    explicit_table_id=item.target_table_id or None,
                    ambiguous_policy="first",
                    source_kind_override="bulk_upload",
                )
            )
            source_context.update(
                {
                    "table_id": target_table.id,
                    "table_name": target_table.display_name,
                    "table_action": table_action,
                    "table_match_reason": table_reason,
                }
            )
        run = create_ingestion_run(
            db,
            filename=item.filename,
            content=content,
            dataset_id=item.target_dataset_id,
            table_id=target_table.id if target_table is not None else "",
            template_code=item.template_code,
            source_id=item.source_id or None,
            space_id=item.space_id,
            source_object=item.source_object or item.filename,
            source_context=source_context,
            inspection_override=inspection,
            source_path_override=str(Path(item.file_path).resolve()),
            dedupe_fingerprint=dedupe_fingerprint,
            content_sha256=fingerprint,
            file_size_override=file_size,
            structured_profile_id=(
                str(structured_snapshot.get("profile_id") or "")
                if structured_snapshot
                else ""
            ),
            structured_profile_version=(
                int(structured_snapshot.get("profile_version") or 0)
                if structured_snapshot
                else 0
            ),
            schema_snapshot=(
                dict(structured_snapshot.get("schema_snapshot") or {})
                if structured_snapshot
                else {}
            ),
        )
        run.bulk_batch_id = item.batch_id
        run.bulk_item_id = item.id
        bulk_item = db.get(BulkBatchItem, item.id)
        if bulk_item is not None:
            bulk_item.ingestion_run_id = run.id
            if structured_snapshot is not None:
                bulk_item.structured_profile_id = str(
                    structured_snapshot.get("profile_id") or ""
                )
                bulk_item.structured_profile_version = int(
                    structured_snapshot.get("profile_version") or 0
                )
                bulk_item.schema_snapshot = dict(
                    structured_snapshot.get("schema_snapshot") or {}
                )
                bulk_item.item_metadata = {
                    **dict(bulk_item.item_metadata or {}),
                    "structured_profile": structured_snapshot,
                }
        db.commit()
        return run.id, False
    finally:
        db.close()


def _execute_ingestion(item: _ClaimedItem) -> dict[str, Any]:
    if (
        item.kind == "excel_workbook"
        or (
            not item.ingestion_run_id
            and not str(item.metadata.get("sheet_name") or "").strip()
            and Path(item.filename).suffix.lower() in {".xlsx", ".xlsm"}
        )
    ):
        return _expand_excel_workbook(item)
    if item.ingestion_run_id:
        run_id, duplicate = item.ingestion_run_id, False
    else:
        run_id, duplicate = _create_or_reuse_ingestion(item)
    if duplicate:
        if not item.parent_item_id:
            try:
                candidate = Path(item.file_path).resolve()
                if "bulk-staging" in str(candidate).replace("\\", "/"):
                    candidate.unlink(missing_ok=True)
            except OSError:
                pass
        return {
            "ingestion_run_id": run_id,
            "status": "duplicate",
            "duplicate": True,
        }
    item = _ClaimedItem(
        **{
            **item.__dict__,
            "ingestion_run_id": run_id,
            "kind": "file_ingestion",
        }
    )
    return _run_existing_ingestion(item)


def _expand_excel_workbook(item: _ClaimedItem) -> dict[str, Any]:
    from .bulk_batch_service import append_bulk_items
    from .file_inspector import inspect_file

    content = _read_file(item.file_path)
    inspection = inspect_file(
        item.filename,
        content,
        sheet_plans=item.metadata.get("sheet_plans"),
    )
    if inspection.get("file_type") != "excel":
        raise ValueError("当前文件不是 Excel 工作簿")
    requested = {
        str(value).strip()
        for value in (item.metadata.get("sheet_names") or [])
        if str(value).strip()
    }
    sheets = [
        sheet
        for sheet in inspection.get("sheets") or []
        if str(sheet.get("state") or "visible") == "visible"
        and (
            not requested
            or str(sheet.get("name") or "") in requested
        )
    ]
    if not sheets:
        raise ValueError("没有可入库的可见工作表")
    plan_map = item.metadata.get("sheet_plans") or {}
    db = session_for_space(item.space_id)
    try:
        batch = db.get(BulkBatch, item.batch_id)
        if batch is None:
            raise LookupError("批次不存在")
        children = []
        for index, sheet in enumerate(sheets, start=1):
            sheet_name = str(sheet.get("name") or "")
            parse_plan = (
                plan_map.get(sheet_name)
                if isinstance(plan_map, dict)
                else next(
                    (
                        entry
                        for entry in plan_map
                        if isinstance(entry, dict)
                        and str(entry.get("sheet_name") or "") == sheet_name
                    ),
                    {},
                )
                if isinstance(plan_map, list)
                else {}
            )
            children.append(
                {
                    "kind": "file_ingestion",
                    "idempotency_key": (
                        f"{item.id}:sheet:{index}:{sheet_name}"
                    )[:128],
                    "parent_item_id": item.id,
                    "position": index,
                    "source_kind": "upload",
                    "source_id": item.source_id,
                    "source_object": f"{item.source_object or item.filename}#{sheet_name}",
                    "filename": item.filename,
                    "file_path": item.file_path,
                    "staging_path": item.file_path,
                    "file_size": len(content),
                    "file_sha256": str(item.metadata.get("file_sha256") or ""),
                    "target_dataset_id": item.target_dataset_id,
                    "target_table_id": item.target_table_id or None,
                    "template_code": item.template_code,
                    "status": "queued",
                    "upload_complete": True,
                    "approval_state": "not_required",
                    "max_retries": 3,
                    "item_metadata": {
                        **item.metadata,
                        "sheet_name": sheet_name,
                        "parse_plan": parse_plan or {},
                    },
                }
            )
        append_bulk_items(db, batch, children)
        db.commit()
        return {
            "_wait_for_expansion": True,
            "sheet_count": len(children),
            "parent_item_id": item.id,
        }
    finally:
        db.close()


def _report_owner(item: _ClaimedItem):
    from .report_graph.security import Viewer

    raw = item.metadata.get("viewer") if isinstance(item.metadata.get("viewer"), dict) else {}
    return Viewer(
        subject=str(raw.get("subject") or item.created_by or "bulk-worker"),
        is_admin=bool(raw.get("is_admin")),
        trace_id=str(raw.get("trace_id") or ""),
        roles=frozenset(str(value).lower() for value in raw.get("roles") or []),
        permissions=frozenset(
            str(value).lower() for value in raw.get("permissions") or []
        ),
    )


def _report_rule_selection(item: _ClaimedItem, db):
    from .report_graph.rules import (
        RULE_MODE_NO_AGENT,
        RuleSelection,
        resolve_no_agent_rule_profile,
    )

    snapshot = (
        (item.checkpoint or {}).get("rule_snapshot")
        or (item.metadata or {}).get("rule_snapshot")
    )
    if isinstance(snapshot, dict) and snapshot.get("profile_id"):
        return RuleSelection(
            source=str(snapshot.get("source") or "user"),
            rule_profile_id=str(snapshot["profile_id"]),
            version=str(snapshot.get("version") or ""),
            checksum=str(snapshot.get("checksum") or ""),
            name=str(snapshot.get("name") or snapshot.get("profile_id") or ""),
            content=str(snapshot.get("content") or ""),
            priority=int(snapshot.get("priority") or 0),
            rule_format=str(snapshot.get("rule_format") or "natural_language"),
            metadata=dict(snapshot.get("metadata") or {}),
            rule_mode=str(snapshot.get("rule_mode") or RULE_MODE_NO_AGENT),
        )
    return resolve_no_agent_rule_profile(
        db,
        space_id=item.space_id,
        profile_id=item.rule_profile_id,
        table_type=item.table_type,
    )


def _agent_report_runners(item: _ClaimedItem, db, run, access_token: str):
    from .report_graph.model_adapter import (
        OpenAICompatibleEntityReranker,
        OpenAICompatibleStructuredRunner,
    )
    from .report_graph.rules import (
        RULE_MODE_AGENT,
        RuleSelection,
        resolve_rule_profile,
        rule_selection_prompt_content,
    )

    stage_status = dict(run.stage_status or {})
    rule_metadata = dict(stage_status.get("rule_profile") or {})
    mode = str(
        rule_metadata.get("rule_mode")
        or item.metadata.get("rule_mode")
        or RULE_MODE_AGENT
    )
    snapshot = (item.checkpoint or {}).get("rule_snapshot") or (
        item.metadata or {}
    ).get("rule_snapshot")
    if isinstance(snapshot, dict) and snapshot.get("source"):
        selection = RuleSelection(
            source=str(snapshot.get("source") or "default"),
            rule_profile_id=str(snapshot.get("profile_id") or ""),
            version=str(snapshot.get("version") or ""),
            checksum=str(snapshot.get("checksum") or ""),
            name=str(snapshot.get("name") or ""),
            content=str(snapshot.get("content") or ""),
            priority=int(snapshot.get("priority") or 0),
            rule_format=str(
                snapshot.get("rule_format") or "natural_language"
            ),
            metadata=dict(snapshot.get("metadata") or {}),
            rule_mode=str(snapshot.get("rule_mode") or mode),
        )
    else:
        selection = resolve_rule_profile(
            db,
            space_id=item.space_id,
            profile_id=item.rule_profile_id
            or str(rule_metadata.get("profile_id") or ""),
            mode=mode,
        )
    prompt_rules = rule_selection_prompt_content(selection)
    model_resolution = stage_status.get("model_resolution")
    resolution = (
        dict(model_resolution)
        if isinstance(model_resolution, dict)
        else {}
    )
    model_id = str(
        resolution.get("model_id")
        or item.metadata.get("model_id")
        or (
            run.model_version
            if run.model_version
            and not str(run.model_version).startswith("rules-")
            else ""
        )
        or ""
    )
    model_name = str(
        resolution.get("model_name")
        or item.metadata.get("model_name")
        or model_id
    )
    if not model_id and not model_name:
        return None, None
    return (
        OpenAICompatibleStructuredRunner(
            access_token=access_token,
            model_id=model_id,
            model_name=model_name,
            rules=prompt_rules,
        ),
        OpenAICompatibleEntityReranker(
            access_token=access_token,
            model_id=model_id,
            model_name=model_name,
            rules=prompt_rules,
        ),
    )


def _execute_report(item: _ClaimedItem) -> dict[str, Any]:
    from .report_graph.router import _run_background
    from .report_graph.rules import RULE_MODE_NO_AGENT
    from .report_graph.schemas import ReportIngestOptions
    from .report_graph.service import create_report_run

    db = session_for_space(item.space_id)
    try:
        run = db.get(ExtractionRun, item.extraction_run_id) if item.extraction_run_id else None
        if run is None:
            run = db.scalar(
                select(ExtractionRun).where(
                    ExtractionRun.bulk_batch_id == item.batch_id,
                    ExtractionRun.bulk_item_id == item.id,
                )
            )
        if run is None:
            if item.kind == "report_agent_extraction":
                raise ValueError("Agent 报文批次项缺少原抽取运行")
            content = _read_file(item.file_path)
            selection = _report_rule_selection(item, db)
            options = ReportIngestOptions(
                title=Path(item.filename).stem,
                graph_id=item.target_graph_id or "default",
                target_report_id=item.target_report_id,
                extraction_mode="rules",
                rule_profile_id=selection.rule_profile_id,
                rule_source=selection.source,
                rule_mode=RULE_MODE_NO_AGENT,
                table_type=item.table_type,
                rule_version=selection.version,
                rule_checksum=selection.checksum,
                rule_format=selection.rule_format,
                rule_adapter=str(selection.metadata.get("adapter") or ""),
                rule_application_mode=str(
                    selection.metadata.get("application_mode") or ""
                ),
                timezone=str(item.metadata.get("timezone") or "Asia/Shanghai"),
            )
            created = create_report_run(
                db,
                space_id=item.space_id,
                filename=item.filename,
                content=content,
                options=options,
                viewer=_report_owner(item),
                source_uri=item.file_path,
            )
            run = created.run
            run.bulk_batch_id = item.batch_id
            run.bulk_item_id = item.id
            stage_status = dict(run.stage_status or {})
            stage_status["bulk_batch"] = {
                "batch_id": item.batch_id,
                "item_id": item.id,
            }
            run.stage_status = stage_status
            db.commit()
        run_id = run.id
        graph_id = item.target_graph_id or batch_graph_id(db, run.report_id)
        timezone = run.timezone
        already_finished = run.status in {"success", "success_with_warnings"}
        extraction_mode = str(
            item.metadata.get("extraction_mode")
            or (
                "auto"
                if not str(run.model_version or "").startswith("rules-")
                else "rules"
            )
        )
        if run.status == "running" and run.started_at is not None:
            age = (utc_now() - run.started_at).total_seconds()
            if age < max(30, BULK_BATCH_LEASE_SECONDS * 2):
                raise TimeoutError("报文抽取仍由原执行器处理，稍后重试")
        if run.status in {"failed", "cancelled"}:
            run.status = "queued"
            run.current_stage = "queued"
            run.error_message = ""
            run.started_at = None
            run.finished_at = None
            run.retry_count += 1
            db.commit()
        if (item.checkpoint or {}).get("cancel_requested"):
            stage_status = dict(run.stage_status or {})
            stage_status["cancellation"] = {
                "requested": True,
                "reason": "批次已取消",
            }
            run.stage_status = stage_status
            db.commit()
    finally:
        db.close()

    if already_finished:
        if not item.parent_item_id:
            try:
                candidate = Path(item.file_path).resolve()
                if "bulk-staging" in str(candidate).replace("\\", "/"):
                    candidate.unlink(missing_ok=True)
            except OSError:
                pass
        return {
            "extraction_run_id": run_id,
            "status": "succeeded",
            "counts": {},
        }
    if (item.checkpoint or {}).get("cancel_requested"):
        raise _Cancelled("批次已取消")
    publication_context = remembered_publication_context(
        item.space_id,
        subject=_report_owner(item).subject,
    )
    model_runner = None
    reranker = None
    if extraction_mode == "auto":
        runner_db = session_for_space(item.space_id)
        try:
            runner_run = runner_db.get(ExtractionRun, run_id)
            if runner_run is None:
                raise LookupError("报文抽取运行不存在")
            model_runner, reranker = _agent_report_runners(
                item,
                runner_db,
                runner_run,
                publication_context.access_token
                if publication_context is not None
                else "",
            )
        finally:
            runner_db.close()
    _run_background(
        space_id=item.space_id,
        run_id=run_id,
        graph_id=graph_id or "",
        timezone=timezone,
        model_runner=model_runner,
        reranker=reranker,
        access_token=(
            publication_context.access_token
            if publication_context is not None
            else ""
        ),
    )
    verify_db = session_for_space(item.space_id)
    try:
        run = verify_db.get(ExtractionRun, run_id)
        if run is None:
            raise LookupError("报文抽取运行完成后不存在")
        if run.status in {"success", "success_with_warnings"}:
            if not item.parent_item_id:
                try:
                    candidate = Path(item.file_path).resolve()
                    if "bulk-staging" in str(candidate).replace("\\", "/"):
                        candidate.unlink(missing_ok=True)
                except OSError:
                    pass
            return {
                "extraction_run_id": run.id,
                "status": run.status,
                "counts": run.counts or {},
            }
        if run.status in {"cancelled", "cancelling"}:
            raise _Cancelled(run.error_message or "报文抽取已取消")
        raise RuntimeError(run.error_message or f"报文抽取状态异常：{run.status}")
    finally:
        verify_db.close()


def batch_graph_id(db, report_id: str) -> str:
    from .report_graph.models import Report

    report = db.get(Report, report_id)
    return str(report.graph_id or "") if report is not None else ""


def _execute_export(item: _ClaimedItem) -> dict[str, Any]:
    from .dataset_export_service import run_dataset_export_task

    if not item.export_task_id:
        raise ValueError("导出批次项缺少导出任务 ID")
    check_db = session_for_space(item.space_id)
    try:
        current = check_db.get(DatasetExportTask, item.export_task_id)
        if (
            current is not None
            and current.status == "running"
            and current.started_at is not None
        ):
            age = (utc_now() - current.started_at).total_seconds()
            if age < max(30, BULK_BATCH_LEASE_SECONDS * 2):
                raise TimeoutError("导出仍由原执行器处理，稍后重试")
    finally:
        check_db.close()
    run_dataset_export_task(item.export_task_id, item.space_id)
    db = session_for_space(item.space_id)
    try:
        task = db.get(DatasetExportTask, item.export_task_id)
        if task is None:
            raise LookupError("导出任务不存在")
        if task.status == "completed":
            return {
                "export_task_id": task.id,
                "file_name": task.file_name,
                "file_size": task.file_size,
                "exported_records": task.exported_records,
            }
        if task.status == "cancelled":
            raise _Cancelled(task.error_message or "导出已取消")
        raise RuntimeError(task.error_message or f"导出状态异常：{task.status}")
    finally:
        db.close()


def _publish_terminal_batch(space_id: str, batch_id: str) -> None:
    """Publish each affected table once after a durable bulk batch finishes."""

    from .auto_publish import auto_publish_completed_run

    db = session_for_space(space_id)
    try:
        batch = db.get(BulkBatch, batch_id)
        if batch is None or batch.status not in {
            "completed",
            "completed_with_errors",
        }:
            return
        if (batch.summary or {}).get("auto_publish_status") == "completed":
            return
        run_ids = list(
            db.scalars(
                select(IngestionRun.id)
                .join(
                    BulkBatchItem,
                    BulkBatchItem.ingestion_run_id == IngestionRun.id,
                )
                .where(
                    BulkBatchItem.batch_id == batch_id,
                    BulkBatchItem.status == "succeeded",
                    IngestionRun.status.in_(
                        ("success", "success_with_warnings")
                    ),
                    IngestionRun.table_id.is_not(None),
                    IngestionRun.table_id != "",
                )
                .order_by(IngestionRun.created_at.desc())
            ).all()
        )
        selected: dict[str, str] = {}
        for run_id in run_ids:
            run = db.get(IngestionRun, run_id)
            if run is not None and run.table_id:
                selected.setdefault(str(run.table_id), run.id)
    finally:
        db.close()

    if not selected:
        return
    failures = 0
    for run_id in selected.values():
        try:
            auto_publish_completed_run(run_id, space_id)
        except Exception:
            failures += 1
            increment("bulk_batch_publish_failures")
    db = session_for_space(space_id)
    try:
        batch = db.get(BulkBatch, batch_id)
        if batch is not None:
            batch.summary = {
                **(batch.summary or {}),
                "auto_publish_status": (
                    "failed" if failures else "completed"
                ),
                "published_table_count": len(selected) - failures,
            }
            db.commit()
    finally:
        db.close()


def _execute_claimed(item: _ClaimedItem) -> tuple[bool, dict[str, Any], str, str]:
    started = time.perf_counter()
    try:
        if _cancel_requested(item.space_id, item.id):
            raise _Cancelled("批次项在开始前已取消")
        if item.kind in FILE_KINDS:
            result = _execute_ingestion(item)
        elif item.kind in REPORT_KINDS:
            result = _execute_report(item)
        elif item.kind in EXPORT_KINDS:
            result = _execute_export(item)
        else:
            raise ValueError(f"不支持的批次项类型：{item.kind}")
        observe_ms(f"bulk_{item.kind}_duration_ms", (time.perf_counter() - started) * 1000)
        observe_throughput(f"bulk_{item.kind}_per_minute")
        return True, result, "", ""
    except _Cancelled as error:
        return False, {}, str(error), "cancelled"
    except Exception as error:
        message = f"{type(error).__name__}: {error}"
        observe_ms(f"bulk_{item.kind}_duration_ms", (time.perf_counter() - started) * 1000)
        return (
            False,
            {},
            message,
            "transient" if _retryable_error(error) else "permanent",
        )


class BulkBatchWorker:
    """Database-backed durable scheduler for all asynchronous bulk work."""

    def __init__(self) -> None:
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._executor = ThreadPoolExecutor(
            max_workers=max(1, BULK_BATCH_WORKERS),
            thread_name_prefix="bulk-batch",
        )
        self._active_lock = threading.Lock()
        self._active: dict[str, Future[None]] = {}
        self._last_cleanup = 0.0
        self._executor_closed = False

    @property
    def running(self) -> bool:
        return any(thread.is_alive() for thread in self._threads)

    def start(self) -> None:
        if self.running:
            return
        if self._executor_closed:
            self._executor = ThreadPoolExecutor(
                max_workers=max(1, BULK_BATCH_WORKERS),
                thread_name_prefix="bulk-batch",
            )
            self._executor_closed = False
        self._stop.clear()
        self._threads = [
            threading.Thread(
                target=self._run,
                name=f"bulk-batch-dispatcher-{index + 1}",
                daemon=True,
            )
            for index in range(max(1, BULK_BATCH_WORKERS))
        ]
        for thread in self._threads:
            thread.start()

    def stop(self, timeout: float = 15.0) -> None:
        self._stop.set()
        deadline = time.monotonic() + max(0.0, timeout)
        for thread in self._threads:
            thread.join(timeout=max(0.0, deadline - time.monotonic()))
        self._threads = []
        self._executor.shutdown(wait=False, cancel_futures=False)
        self._executor_closed = True

    def _cleanup_active(self) -> None:
        with self._active_lock:
            for item_id, future in list(self._active.items()):
                if future.done():
                    self._active.pop(item_id, None)

    def _available_slots(self) -> int:
        self._cleanup_active()
        with self._active_lock:
            return max(0, BULK_BATCH_WORKERS - len(self._active))

    def _dispatch_one(self) -> bool:
        if self._available_slots() <= 0 or pressure_active():
            return False
        for space in list_data_spaces():
            if str(space.status or "") != "ready":
                continue
            db = session_for_space(space.id)
            claimed: _ClaimedItem | None = None
            try:
                item = claim_ready_item(
                    db,
                    space_id=space.id,
                    worker_id=_WORKER_ID,
                    allowed_kinds=ALL_KINDS,
                )
                if item is not None:
                    claimed = _ClaimedItem.from_model(item, item.claim_token)
                db.commit()
            except Exception:
                db.rollback()
                raise
            finally:
                db.close()
            if claimed is not None:
                future = self._executor.submit(self._run_claimed, claimed)
                future.add_done_callback(
                    lambda completed_future, item_id=claimed.id: _log_worker_future(
                        item_id,
                        completed_future,
                    )
                )
                with self._active_lock:
                    self._active[claimed.id] = future
                return True
        return False

    def _run_claimed(self, item: _ClaimedItem) -> None:
        heartbeat_stop = threading.Event()
        heartbeat = threading.Thread(
            target=self._heartbeat_loop,
            args=(item, heartbeat_stop),
            name=f"bulk-heartbeat-{item.id[:8]}",
            daemon=True,
        )
        heartbeat.start()
        try:
            success, result, error, error_type = _execute_claimed(item)
        finally:
            heartbeat_stop.set()
            heartbeat.join(timeout=2)

        publish_terminal = self._commit_outcome(
            item,
            success=success,
            result=result,
            error=error,
            error_type=error_type,
        )
        self._cleanup_active()
        if publish_terminal:
            try:
                _publish_terminal_batch(item.space_id, item.batch_id)
            except Exception:
                increment("bulk_batch_publish_failures")

    @staticmethod
    def _commit_outcome(
        item: _ClaimedItem,
        *,
        success: bool,
        result: dict[str, Any],
        error: str,
        error_type: str,
    ) -> bool:
        for attempt in range(10):
            db = session_for_space(item.space_id)
            publish_terminal = False
            attempt_result = dict(result)
            try:
                if success:
                    if attempt_result.pop("_wait_for_expansion", False):
                        wait_item_for_expansion(
                            db,
                            item_id=item.id,
                            claim_token=item.claim_token,
                            batch_id=item.batch_id,
                            checkpoint={
                                "expanded": True,
                                "expanded_at": time.time(),
                                "result": attempt_result,
                            },
                            message="已保存动态展开清单，等待子项完成",
                        )
                    else:
                        completed = complete_bulk_item(
                            db,
                            item_id=item.id,
                            claim_token=item.claim_token,
                            batch_id=item.batch_id,
                            message="批次项执行完成",
                            checkpoint={
                                "completed_at": time.time(),
                                "result": attempt_result,
                            },
                            result=attempt_result,
                        )
                        if not completed:
                            increment("bulk_batch_stale_results_rejected")
                            logger.warning(
                                "Bulk batch result was rejected as stale item_id=%s batch_id=%s",
                                item.id,
                                item.batch_id,
                            )
                        else:
                            publish_terminal = True
                else:
                    fail_bulk_item(
                        db,
                        item_id=item.id,
                        claim_token=item.claim_token,
                        batch_id=item.batch_id,
                        error=error,
                        error_type=error_type or "permanent",
                    )
                db.commit()
                return publish_terminal
            except OperationalError as commit_error:
                db.rollback()
                if _deadlock_error(commit_error) and attempt < 9:
                    increment("bulk_batch_commit_deadlock_retries")
                    ceiling = min(2.0, 0.05 * (2**attempt))
                    time.sleep(random.uniform(0.02, ceiling))
                    continue
                raise
            except Exception:
                db.rollback()
                raise
            finally:
                db.close()
        raise RuntimeError("批次状态提交重试次数已耗尽")

    def _heartbeat_loop(self, item: _ClaimedItem, stop: threading.Event) -> None:
        while not stop.wait(BULK_BATCH_HEARTBEAT_SECONDS):
            try:
                db = session_for_space(item.space_id)
                try:
                    renewed = renew_bulk_lease(
                        db,
                        item_id=item.id,
                        claim_token=item.claim_token,
                        worker_id=_WORKER_ID,
                    )
                    db.commit()
                    if not renewed:
                        return
                    set_gauge(
                        "bulk_batch_scheduler_heartbeat_age_seconds",
                        0,
                    )
                finally:
                    db.close()
            except Exception:
                increment("bulk_batch_heartbeat_failures")

    def _run(self) -> None:
        set_gauge("bulk_batch_scheduler_workers", float(BULK_BATCH_WORKERS))
        while not self._stop.is_set():
            try:
                dispatched = 0
                while not self._stop.is_set() and self._dispatch_one():
                    dispatched += 1
                set_gauge(
                    "bulk_batch_scheduler_heartbeat_age_seconds",
                    0 if dispatched else BULK_BATCH_POLL_SECONDS,
                )
                now = time.monotonic()
                if now - self._last_cleanup >= max(
                    60.0,
                    DB_PRESSURE_MONITOR_SECONDS * 12,
                ):
                    cleanup_bulk_staging(
                        active_batch_ids=self._staging_protected_batch_ids()
                    )
                    from .structured_segments import (
                        cleanup_stale_structured_work,
                    )

                    cleanup_stale_structured_work(
                        STORAGE_DIR / "structured-work",
                        max_age_seconds=(
                            BULK_BATCH_STAGING_RETENTION_HOURS * 3600
                        ),
                    )
                    set_gauge(
                        "bulk_batch_staging_bytes",
                        float(staging_usage_bytes()),
                    )
                    self._last_cleanup = now
                with self._active_lock:
                    active_futures = list(self._active.values())
                if active_futures:
                    wait(
                        active_futures,
                        timeout=BULK_BATCH_POLL_SECONDS,
                        return_when=FIRST_COMPLETED,
                    )
                else:
                    self._stop.wait(BULK_BATCH_POLL_SECONDS)
            except Exception:
                increment("bulk_batch_scheduler_errors")
                self._stop.wait(max(1.0, BULK_BATCH_POLL_SECONDS * 2))

    @staticmethod
    def _staging_protected_batch_ids() -> set[str]:
        protected: set[str] = set()
        for space in list_data_spaces():
            if str(space.status or "") != "ready":
                continue
            db = None
            try:
                db = session_for_space(space.id)
                protected.update(
                    db.scalars(
                        select(BulkBatch.id).where(
                            BulkBatch.status.in_(
                                (
                                    "queued",
                                    "running",
                                    "waiting_capacity",
                                    "waiting_approval",
                                    "paused",
                                )
                            )
                        )
                    ).all()
                )
            except Exception:
                continue
            finally:
                if db is not None:
                    db.close()
        return protected


bulk_batch_worker = BulkBatchWorker()
