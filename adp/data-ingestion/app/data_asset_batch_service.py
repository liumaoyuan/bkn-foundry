from __future__ import annotations

import threading
from concurrent.futures import Future
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from .data_asset_service import MAX_REPORT_BATCH_FILES
from .models import utc_now
from .report_graph.models import (
    ExtractionRun,
    Report,
    ReportGraphCollection,
)
from .report_graph.rules import RULE_MODE_NO_AGENT, resolve_no_agent_rule_profile
from .report_graph.schemas import ReportIngestOptions
from .report_graph.security import Viewer, can_review_report
from .report_graph.service import create_report_run
from .task_executors import run_upload_parse, submit_report_extraction


_tracked_futures: dict[str, Future[Any]] = {}
_tracked_futures_lock = threading.Lock()


def validate_graph_id(db: Session, *, space_id: str, graph_id: str) -> None:
    exists = db.scalar(
        select(ReportGraphCollection.id).where(
            ReportGraphCollection.space_id == space_id,
            ReportGraphCollection.id == graph_id,
            ReportGraphCollection.status == "active",
        )
    )
    if exists is None:
        raise LookupError("目标图谱库不存在")


async def create_no_agent_report_run(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    filename: str,
    content: bytes,
    viewer: Viewer,
    batch_id: str,
    batch_index: int,
    batch_size: int,
    rule_profile_id: str = "",
    rule_selection=None,
    table_type: str = "",
    target_report_id: str = "",
):
    if rule_selection is None:
        rule_selection = resolve_no_agent_rule_profile(
            db,
            space_id=space_id,
            profile_id=rule_profile_id,
            table_type=table_type,
        )
    options = ReportIngestOptions(
        title=Path(filename).stem,
        graph_id=graph_id,
        target_report_id=target_report_id,
        extraction_mode="rules",
        rule_profile_id=rule_selection.rule_profile_id,
        rule_source=rule_selection.source,
        rule_mode=RULE_MODE_NO_AGENT,
        table_type=table_type,
        rule_version=rule_selection.version,
        rule_checksum=rule_selection.checksum,
        rule_format=rule_selection.rule_format,
        rule_adapter=str(rule_selection.metadata.get("adapter") or ""),
        rule_application_mode=str(
            rule_selection.metadata.get("application_mode") or ""
        ),
    )
    created = await run_upload_parse(
        create_report_run,
        db,
        space_id=space_id,
        filename=filename,
        content=content,
        options=options,
        viewer=viewer,
    )
    stage_status = dict(created.run.stage_status or {})
    stage_status["batch"] = {
        "batch_id": batch_id,
        "index": batch_index,
        "size": batch_size,
        "max_files": MAX_REPORT_BATCH_FILES,
    }
    created.run.stage_status = stage_status
    db.commit()
    return created


def submit_tracked_report_extraction(
    function,
    *,
    tracking_run_id: str,
    task_key: str = "",
    priority: int = 0,
    **kwargs: Any,
) -> Future[Any]:
    future = submit_report_extraction(
        function,
        task_key=task_key,
        priority=priority,
        **kwargs,
    )
    with _tracked_futures_lock:
        _tracked_futures[tracking_run_id] = future

    def release(_future: Future[Any]) -> None:
        with _tracked_futures_lock:
            if _tracked_futures.get(tracking_run_id) is _future:
                _tracked_futures.pop(tracking_run_id, None)

    future.add_done_callback(release)
    return future


def cancel_no_agent_task(
    db: Session,
    *,
    space_id: str,
    run_id: str,
    reason: str = "",
    viewer: Viewer | None = None,
) -> ExtractionRun:
    run = db.scalar(
        select(ExtractionRun).where(ExtractionRun.id == run_id).with_for_update()
    )
    if run is None or run.space_id != space_id:
        raise LookupError("抽取运行不存在")
    report = db.get(Report, run.report_id)
    if report is None:
        raise LookupError("抽取运行来源报文不存在")
    if viewer is not None and not can_review_report(db, report, viewer):
        raise PermissionError("无权操作该抽取任务")
    if run.status not in {"queued", "running"}:
        raise ValueError("只有排队中或执行中的任务可以请求取消")
    with _tracked_futures_lock:
        future = _tracked_futures.get(run_id)
    cancelled_before_start = run.status == "queued" and (
        future is None or future.cancel()
    )
    now = utc_now()
    stage_status = dict(run.stage_status or {})
    stage_status["cancellation"] = {
        "requested": True,
        "requested_at": now.isoformat(),
        "cooperative": True,
        "checkpoint_resume": False,
        "execution_mode": "full_restart",
        "reason": reason,
    }
    if cancelled_before_start:
        run.status = "cancelled"
        run.error_message = "任务在开始执行前已取消"
        run.finished_at = now
        queued = dict(stage_status.get("queued") or {})
        queued.update({"status": "cancelled", "error": run.error_message})
        stage_status["queued"] = queued
    else:
        run.status = "cancelling"
        run.error_message = "取消请求已提交，将在安全批次边界停止"
    run.stage_status = stage_status
    if run.status == "cancelled":
        report.parse_status = "cancelled"
        report.parse_error = run.error_message
    db.commit()
    db.refresh(run)
    return run


def prepare_resume_no_agent_task(
    db: Session,
    *,
    space_id: str,
    run_id: str,
    viewer: Viewer | None = None,
) -> ExtractionRun:
    run = db.scalar(
        select(ExtractionRun).where(ExtractionRun.id == run_id).with_for_update()
    )
    if run is None or run.space_id != space_id:
        raise LookupError("抽取运行不存在")
    report = db.get(Report, run.report_id)
    if report is None:
        raise LookupError("抽取运行来源报文不存在")
    if viewer is not None and not can_review_report(db, report, viewer):
        raise PermissionError("无权操作该抽取任务")
    if run.status not in {"failed", "cancelled"}:
        raise ValueError("只有失败或已取消的任务可以重新排队")
    if not run.model_version.startswith("rules-"):
        raise ValueError("该任务不是无 Agent 基础抽取，不能在无模型模式下重新排队")
    run.status = "queued"
    run.current_stage = "queued"
    run.error_message = ""
    run.retry_count += 1
    run.started_at = None
    run.finished_at = None
    run.stage_status = {
        key: value
        for key, value in (run.stage_status or {}).items()
        if key in {"rule_profile", "batch"}
    }
    run.stage_status["requeue"] = {
        "execution_mode": "full_restart",
        "checkpoint_resume": False,
    }
    report.parse_status = "queued"
    report.parse_error = ""
    db.commit()
    db.refresh(run)
    return run
