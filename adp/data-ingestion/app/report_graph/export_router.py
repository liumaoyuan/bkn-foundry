# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request
from fastapi.responses import FileResponse
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from ..database import current_space_id, get_db
from ..models import utc_now
from .export_service import (
    cleanup_expired_report_exports,
    run_report_export_task,
    serialize_report_export,
)
from .models import Report, ReportExportTask, ReportVersion
from ..query_safety import ordered_models
from .schemas import ReportExportCreate
from .security import audit, can_export_report, viewer_from_request


router = APIRouter(prefix="/api/report-graph", tags=["report-graph-exports"])


def _current_graph(request: Request) -> str:
    value = str(getattr(request.state, "data_graph_id", "")).strip()
    if not value:
        value = request.headers.get("x-data-ingestion-graph", "").strip()
    return value or "default"


def _export_task(
    db: Session,
    *,
    task_id: str,
    space_id: str,
    graph_id: str,
) -> ReportExportTask:
    task = db.get(ReportExportTask, task_id)
    if (
        task is None
        or task.space_id != space_id
        or task.graph_id != graph_id
    ):
        raise HTTPException(status_code=404, detail="导出任务不存在")
    return task


def _parse_time(value: str, field: str) -> datetime | None:
    text = value.strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as error:
        raise HTTPException(
            status_code=400,
            detail=f"{field} 必须是 ISO 8601 时间",
        ) from error
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


@router.post("/exports", status_code=202)
def create_report_export(
    payload: ReportExportCreate,
    request: Request,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    cleanup_expired_report_exports(db, space_id=current_space_id(request))
    space_id = current_space_id(request)
    request_graph = _current_graph(request)
    requested_graph = payload.graph_id.strip() or request_graph
    if requested_graph != request_graph:
        raise HTTPException(
            status_code=403,
            detail="不能导出当前图谱库之外的数据",
        )
    viewer = viewer_from_request(request)
    issued_after = _parse_time(payload.issued_after, "issued_after")
    issued_before = _parse_time(payload.issued_before, "issued_before")
    base_filters = [
        Report.space_id == space_id,
        Report.graph_id == requested_graph,
        Report.deleted_at.is_(None),
    ]
    explicit_ids = list(
        dict.fromkeys(item.strip() for item in payload.report_ids if item.strip())
    )
    if explicit_ids:
        reports = list(
            db.scalars(
                select(Report).where(
                    *base_filters,
                    Report.id.in_(explicit_ids),
                )
            ).all()
        )
        if len(reports) != len(explicit_ids):
            raise HTTPException(status_code=404, detail="导出范围包含不存在的报文")
        if any(not can_export_report(db, report, viewer) for report in reports):
            raise HTTPException(status_code=403, detail="无权导出所选报文")
    else:
        reports = list(
            db.scalars(
                select(Report)
                .where(*base_filters)
                .order_by(Report.created_at.asc(), Report.id.asc())
            ).all()
        )
        if issued_after is not None:
            reports = [
                report
                for report in reports
                if report.issued_at is not None and report.issued_at >= issued_after
            ]
        if issued_before is not None:
            reports = [
                report
                for report in reports
                if report.issued_at is not None and report.issued_at <= issued_before
            ]
        reports = [
            report for report in reports if can_export_report(db, report, viewer)
        ]
        if not reports:
            raise HTTPException(status_code=403, detail="当前筛选范围内没有可导出的报文")

    report_ids = [report.id for report in reports]
    version_ids = list(
        dict.fromkeys(item.strip() for item in payload.version_ids if item.strip())
    )
    if payload.version_mode == "selected" and not version_ids:
        raise HTTPException(
            status_code=400,
            detail="指定版本导出必须至少选择一个报文版本",
        )
    if version_ids:
        valid_versions = set(
            db.scalars(
                select(ReportVersion.id).where(
                    ReportVersion.report_id.in_(report_ids),
                    ReportVersion.id.in_(version_ids),
                )
            ).all()
        )
        if len(valid_versions) != len(version_ids):
            raise HTTPException(
                status_code=404,
                detail="导出范围包含不属于所选报文的版本",
            )
    options = {
        "include_source": payload.include_source,
        "include_text": payload.include_text,
        "include_evidence": payload.include_evidence,
        "include_review": payload.include_review,
        "include_runs": True,
    }
    filters = {
        "issued_after": issued_after.isoformat() if issued_after else "",
        "issued_before": issued_before.isoformat() if issued_before else "",
        "review_status": payload.review_status,
        "entity_types": list(dict.fromkeys(payload.entity_types)),
        "relation_types": list(dict.fromkeys(payload.relation_types)),
        "confidence_min": payload.confidence_min,
    }
    task = ReportExportTask(
        space_id=space_id,
        graph_id=requested_graph,
        report_ids=report_ids,
        version_mode=payload.version_mode,
        version_ids=version_ids,
        export_format=payload.format,
        options=options,
        filters=filters,
        report_count=len(report_ids),
        created_by=viewer.subject,
    )
    db.add(task)
    db.flush()
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.export.create",
        target_type="report_export",
        target_id=task.id,
        detail={
            "graph_id": requested_graph,
            "report_count": len(report_ids),
            "format": payload.format,
            "version_mode": payload.version_mode,
            "include_history": payload.version_mode == "all",
        },
    )
    db.commit()
    db.refresh(task)
    background_tasks.add_task(run_report_export_task, task.id, space_id)
    return serialize_report_export(task)


@router.get("/exports")
def list_report_exports(
    request: Request,
    graph_id: Annotated[str | None, Query()] = None,
    status: Annotated[str | None, Query()] = None,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 20,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    current_graph = _current_graph(request)
    if graph_id and graph_id != current_graph:
        raise HTTPException(status_code=403, detail="不能读取当前图谱库之外的任务")
    cleanup_expired_report_exports(db, space_id=space_id)
    filters = [
        ReportExportTask.space_id == space_id,
        ReportExportTask.graph_id == current_graph,
    ]
    if status:
        filters.append(ReportExportTask.status == status)
    total = int(
        db.scalar(select(func.count(ReportExportTask.id)).where(*filters)) or 0
    )
    rows = ordered_models(
        db,
        select(ReportExportTask).where(*filters),
        model=ReportExportTask,
        order_by=(
            ReportExportTask.created_at.desc(),
            ReportExportTask.id.desc(),
        ),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    return {
        "items": [serialize_report_export(item) for item in rows],
        "total": total,
        "page": page,
        "page_size": page_size,
    }


@router.get("/exports/{export_id}")
def get_report_export(
    export_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    task = _export_task(
        db,
        task_id=export_id,
        space_id=current_space_id(request),
        graph_id=_current_graph(request),
    )
    return serialize_report_export(task)


@router.get("/exports/{export_id}/download")
def download_report_export(
    export_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> FileResponse:
    task = _export_task(
        db,
        task_id=export_id,
        space_id=current_space_id(request),
        graph_id=_current_graph(request),
    )
    if task.status != "completed" or not task.file_path:
        raise HTTPException(status_code=409, detail="导出任务尚未完成")
    path = Path(task.file_path)
    if (
        not path.is_file()
        or task.expires_at is None
        or task.expires_at <= datetime.now(UTC)
    ):
        raise HTTPException(status_code=410, detail="导出文件已过期或不存在")
    return FileResponse(
        path,
        filename=task.file_name or path.name,
        media_type="application/octet-stream",
    )


@router.post("/exports/{export_id}/cancel")
def cancel_report_export(
    export_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    task = _export_task(
        db,
        task_id=export_id,
        space_id=space_id,
        graph_id=_current_graph(request),
    )
    if task.status in {"completed", "failed", "expired"}:
        raise HTTPException(status_code=409, detail="导出任务已结束，不能取消")
    task.cancel_requested = True
    if task.status == "queued":
        task.status = "cancelled"
        task.error_message = "导出已取消"
        task.finished_at = utc_now()
    viewer = viewer_from_request(request)
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.export.cancel",
        target_type="report_export",
        target_id=task.id,
        detail={"graph_id": task.graph_id},
    )
    db.commit()
    db.refresh(task)
    return serialize_report_export(task)


@router.post("/exports/{export_id}/retry", status_code=202)
def retry_report_export(
    export_id: str,
    request: Request,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    task = _export_task(
        db,
        task_id=export_id,
        space_id=space_id,
        graph_id=_current_graph(request),
    )
    if task.status not in {"failed", "cancelled", "expired"}:
        raise HTTPException(status_code=409, detail="仅失败、取消或过期的导出可以重试")
    if task.file_path:
        try:
            Path(task.file_path).unlink(missing_ok=True)
        except OSError:
            pass
    task.status = "queued"
    task.progress = 0
    task.exported_report_count = 0
    task.error_message = ""
    task.cancel_requested = False
    task.file_path = ""
    task.file_name = ""
    task.file_size = 0
    task.retry_count += 1
    task.started_at = None
    task.finished_at = None
    task.expires_at = None
    viewer = viewer_from_request(request)
    audit(
        db,
        space_id=space_id,
        viewer=viewer,
        action="report.export.retry",
        target_type="report_export",
        target_id=task.id,
        detail={"graph_id": task.graph_id, "retry_count": task.retry_count},
    )
    db.commit()
    db.refresh(task)
    background_tasks.add_task(run_report_export_task, task.id, space_id)
    return serialize_report_export(task)
