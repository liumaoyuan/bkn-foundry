from __future__ import annotations

from typing import Any

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request
from sqlalchemy import delete, select
from sqlalchemy.orm import Session, selectinload

from .auto_scan import auto_scan_scheduler, next_scan_at
from .config import AUTO_SCAN_ENABLED
from .database import current_space_id, get_db, session_for_space
from .dataset_table_service import tables_for_dataset
from .models import (
    AutoScanEvent,
    AutoScanJob,
    AutoScanRun,
    DataSource,
    DataSourceRoute,
    Dataset,
    utc_now,
)
from .query_safety import ordered_models
from .schemas import (
    AutoScanConcurrencyUpdate,
    AutoScanJobCreate,
    AutoScanJobUpdate,
    AutoScanRetryRequest,
)
from .source_connectors import configured_table_names
from .structured_profile_service import (
    profile_snapshot_payload,
    resolve_structured_profile,
)


router = APIRouter(prefix="/api/auto-scan", tags=["auto-scan"])


def serialize_job(job: AutoScanJob) -> dict[str, Any]:
    return {
        "id": job.id,
        "name": job.name,
        "source_id": job.source_id,
        "source_name": job.source.name if job.source else "",
        "source_type": job.source.source_type if job.source else "",
        "dataset_id": job.dataset_id,
        "dataset_name": job.dataset.name if job.dataset else "",
        "target_table_id": job.target_table_id or "",
        "target_table_name": (
            job.target_table.display_name if job.target_table else ""
        ),
        "routing_mode": job.routing_mode,
        "template_code": job.template_code,
        "structured_profile_id": str(job.structured_profile_id or ""),
        "structured_profile_version": int(
            job.structured_profile_version or 0
        ),
        "schema_snapshot": dict(job.schema_snapshot or {}),
        "scan_type": job.scan_type,
        "path": job.path,
        "recursive": job.recursive,
        "file_pattern": job.file_pattern,
        "interval_seconds": job.interval_seconds,
        "schedule_type": job.schedule_type,
        "schedule_time": job.schedule_time,
        "weekdays": job.weekdays,
        "cron_expression": job.cron_expression,
        "timezone": job.timezone,
        "enabled": job.enabled,
        "status": job.status,
        "last_scan_at": job.last_scan_at.isoformat() if job.last_scan_at else None,
        "next_scan_at": job.next_scan_at.isoformat() if job.next_scan_at else None,
        "last_error": job.last_error,
        "last_run_id": job.last_run_id,
        "last_scan_run_id": (job.scan_state or {}).get("last_scan_run_id"),
        "processed_count": job.processed_count,
        "pending_confirmation_count": len(
            dict((job.scan_state or {}).get("pending_confirmations") or {})
        ),
        "queue": dict((job.scan_state or {}).get("queue") or {}),
        "scan_state": job.scan_state,
        "created_at": job.created_at.isoformat(),
        "updated_at": job.updated_at.isoformat(),
    }


def serialize_scan_run(
    scan_run: AutoScanRun,
    *,
    include_events: bool = False,
) -> dict[str, Any]:
    result = {
        "id": scan_run.id,
        "job_id": scan_run.job_id,
        "source_id": scan_run.source_id,
        "table_id": scan_run.table_id or "",
        "table_name": scan_run.table_name or "",
        "scope": scan_run.scope,
        "status": scan_run.status,
        "discovered_count": scan_run.discovered_count,
        "added_count": scan_run.added_count,
        "modified_count": scan_run.modified_count,
        "deleted_count": scan_run.deleted_count,
        "renamed_count": scan_run.renamed_count,
        "schema_changed_count": scan_run.schema_changed_count,
        "unchanged_count": scan_run.unchanged_count,
        "skipped_count": scan_run.skipped_count,
        "failed_count": scan_run.failed_count,
        "remaining_count": scan_run.remaining_count,
        "error_message": scan_run.error_message,
        "started_at": (
            scan_run.started_at.isoformat() if scan_run.started_at else None
        ),
        "finished_at": (
            scan_run.finished_at.isoformat() if scan_run.finished_at else None
        ),
        "created_at": scan_run.created_at.isoformat(),
    }
    if include_events:
        ordered_events = sorted(
            scan_run.events,
            key=lambda event: (
                event.created_at.isoformat() if event.created_at else "",
                str(event.id or ""),
            ),
        )
        result["events"] = [
            serialize_scan_event(event) for event in ordered_events
        ]
    return result


def serialize_scan_event(event: AutoScanEvent) -> dict[str, Any]:
    return {
        "id": event.id,
        "scan_run_id": event.scan_run_id,
        "item_type": event.item_type,
        "item_name": event.item_name,
        "source_identity": event.source_identity,
        "previous_source_identity": event.previous_source_identity,
        "change_type": event.change_type,
        "status": event.status,
        "ingestion_run_id": event.ingestion_run_id,
        "table_id": event.table_id or "",
        "table_name": event.table_name or "",
        "table_action": event.table_action or "",
        "message": event.message,
        "details": event.details,
        "created_at": event.created_at.isoformat(),
    }


def load_job(db: Session, job_id: str) -> AutoScanJob:
    job = db.scalar(
        select(AutoScanJob)
        .where(AutoScanJob.id == job_id)
        .options(
            selectinload(AutoScanJob.source),
            selectinload(AutoScanJob.dataset),
            selectinload(AutoScanJob.target_table),
        )
    )
    if job is None:
        raise HTTPException(status_code=404, detail="扫描任务不存在")
    return job


def validate_scan_type(source: DataSource, scan_type: str) -> None:
    accepted = {
        "local": {"upload", "local_dir"},
        "ftp": {"ftp"},
        "sftp": {"sftp"},
        "database": {"mysql", "postgres", "postgresql"},
        "api": {"api"},
    }
    if scan_type not in accepted:
        raise HTTPException(status_code=400, detail="不支持的扫描类型")
    if source.source_type not in accepted[scan_type]:
        raise HTTPException(
            status_code=400,
            detail=f"{source.source_type} 数据源不能用于 {scan_type} 扫描",
        )


def validate_scan_requirements(
    source: DataSource,
    scan_type: str,
    path: str,
) -> None:
    validate_scan_type(source, scan_type)
    if scan_type == "local" and not (path or source.config.get("path")):
        raise HTTPException(status_code=400, detail="本地扫描需要填写目录")
    if scan_type in {"ftp", "sftp"} and not source.config.get("host"):
        raise HTTPException(status_code=400, detail="FTP/SFTP 数据源缺少主机地址")
    if scan_type == "database":
        try:
            table_names = configured_table_names(source.config)
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        if not table_names:
            raise HTTPException(status_code=400, detail="请选择要同步的数据库表")
    if scan_type == "api" and not str(source.config.get("url") or "").strip():
        raise HTTPException(status_code=400, detail="API 数据源缺少接口地址")


@router.get("/status")
def scheduler_status(db: Session = Depends(get_db)) -> dict[str, Any]:
    enabled = db.scalar(select(AutoScanJob.id).where(AutoScanJob.enabled.is_(True)))
    return {
        "scheduler_enabled": AUTO_SCAN_ENABLED,
        "running_job": bool(
            db.scalar(select(AutoScanJob.id).where(AutoScanJob.status == "running"))
        ),
        "has_enabled_jobs": enabled is not None,
        **auto_scan_scheduler.concurrency_status(),
    }


@router.get("/jobs")
def list_jobs(db: Session = Depends(get_db)) -> list[dict[str, Any]]:
    jobs = ordered_models(
        db,
        select(AutoScanJob).options(
            selectinload(AutoScanJob.source),
            selectinload(AutoScanJob.dataset),
        ),
        model=AutoScanJob,
        order_by=(AutoScanJob.created_at.desc(),),
    )
    return [serialize_job(job) for job in jobs]


@router.get("/runs")
def list_scan_runs(
    job_id: str = "",
    status: str = "",
    limit: int = 100,
    db: Session = Depends(get_db),
) -> list[dict[str, Any]]:
    statement = select(AutoScanRun)
    if job_id:
        statement = statement.where(AutoScanRun.job_id == job_id)
    if status:
        statement = statement.where(AutoScanRun.status == status)
    runs = db.scalars(
        statement.order_by(AutoScanRun.created_at.desc()).limit(max(1, min(limit, 500)))
    ).all()
    return [serialize_scan_run(item) for item in runs]


@router.get("/runs/{scan_run_id}")
def get_scan_run(
    scan_run_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    scan_run = db.scalar(
        select(AutoScanRun)
        .where(AutoScanRun.id == scan_run_id)
        .options(selectinload(AutoScanRun.events))
    )
    if scan_run is None:
        raise HTTPException(status_code=404, detail="扫描执行记录不存在")
    return serialize_scan_run(scan_run, include_events=True)


@router.get("/jobs/{job_id}")
def get_job(job_id: str, db: Session = Depends(get_db)) -> dict[str, Any]:
    return serialize_job(load_job(db, job_id))


@router.put("/concurrency")
def update_concurrency(
    payload: AutoScanConcurrencyUpdate,
) -> dict[str, int]:
    auto_scan_scheduler.set_max_concurrency(payload.max_concurrency)
    return auto_scan_scheduler.concurrency_status()


@router.post("/jobs")
def create_job(
    payload: AutoScanJobCreate,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    name = payload.name.strip()
    if not name:
        raise HTTPException(status_code=400, detail="请填写自动任务名称")
    source = db.get(DataSource, payload.source_id)
    if source is None:
        raise HTTPException(status_code=404, detail="数据源不存在")
    if payload.routing_mode not in {"single", "routes"}:
        raise HTTPException(status_code=400, detail="不支持的扫描路由模式")
    if payload.routing_mode == "single":
        if not payload.dataset_id:
            raise HTTPException(
                status_code=400, detail="单数据集模式必须指定目标数据集"
            )
        if db.get(Dataset, payload.dataset_id) is None:
            raise HTTPException(status_code=404, detail="目标数据集不存在")
        if payload.target_table_id:
            table = next(
                (
                    item
                    for item in tables_for_dataset(
                        db,
                        payload.dataset_id,
                        create_default=False,
                    )
                    if item.id == payload.target_table_id
                ),
                None,
            )
            if table is None:
                raise HTTPException(
                    status_code=400,
                    detail="固定目标表不存在或不属于目标数据集",
                )
    elif not db.scalar(
        select(DataSourceRoute.id)
        .where(
            DataSourceRoute.source_id == payload.source_id,
            DataSourceRoute.enabled.is_(True),
        )
        .limit(1)
    ):
        raise HTTPException(status_code=400, detail="路由模式必须先配置数据源路由")
    validate_scan_requirements(source, payload.scan_type, payload.path)
    structured_profile_snapshot: dict[str, Any] = {}
    if (
        payload.structured_profile_id
        or payload.template_code == "structured_standard"
    ):
        try:
            (
                resolved_profile_id,
                resolved_profile_version,
                checksum,
                spec,
            ) = resolve_structured_profile(
                db,
                profile_id=payload.structured_profile_id,
                version=payload.structured_profile_version,
            )
        except (LookupError, ValueError) as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        structured_profile_snapshot = {
            **profile_snapshot_payload(
                profile_id=resolved_profile_id,
                profile_version=resolved_profile_version,
                checksum=checksum,
                spec=spec,
            ),
            "schema_snapshot": {},
        }
    job = AutoScanJob(
        name=name,
        source_id=payload.source_id,
        dataset_id=payload.dataset_id or None,
        target_table_id=(
            payload.target_table_id if payload.routing_mode == "single" else None
        ),
        routing_mode=payload.routing_mode,
        template_code=payload.template_code,
        structured_profile_id=str(
            structured_profile_snapshot.get("profile_id") or ""
        ),
        structured_profile_version=int(
            structured_profile_snapshot.get("profile_version") or 0
        ),
        schema_snapshot=structured_profile_snapshot,
        scan_type=payload.scan_type,
        path=payload.path,
        recursive=payload.recursive,
        file_pattern=payload.file_pattern,
        interval_seconds=payload.interval_seconds,
        schedule_type=payload.schedule_type,
        schedule_time=payload.schedule_time,
        weekdays=payload.weekdays,
        cron_expression=payload.cron_expression,
        timezone=payload.timezone,
        enabled=payload.enabled,
        status="ready",
        next_scan_at=None,
    )
    if payload.enabled:
        try:
            job.next_scan_at = next_scan_at(job)
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
    db.add(job)
    db.commit()
    db.refresh(job)
    return serialize_job(load_job(db, job.id))


@router.put("/jobs/{job_id}")
def update_job(
    job_id: str,
    payload: AutoScanJobUpdate,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    job = load_job(db, job_id)
    values = payload.model_dump(exclude_unset=True)
    if "name" in values and values["name"] is not None:
        values["name"] = str(values["name"]).strip()
        if not values["name"]:
            raise HTTPException(status_code=400, detail="请填写自动任务名称")
    for key, value in values.items():
        if key == "dataset_id" and value == "":
            value = None
        if key == "target_table_id" and value == "":
            value = None
        setattr(job, key, value)
    if (
        "structured_profile_id" in values
        or "structured_profile_version" in values
    ):
        try:
            (
                resolved_profile_id,
                resolved_profile_version,
                checksum,
                spec,
            ) = resolve_structured_profile(
                db,
                profile_id=job.structured_profile_id,
                version=job.structured_profile_version,
            )
        except (LookupError, ValueError) as error:
            db.rollback()
            raise HTTPException(status_code=400, detail=str(error)) from error
        job.structured_profile_id = resolved_profile_id
        job.structured_profile_version = resolved_profile_version
        job.schema_snapshot = {
            **profile_snapshot_payload(
                profile_id=resolved_profile_id,
                profile_version=resolved_profile_version,
                checksum=checksum,
                spec=spec,
            ),
            "schema_snapshot": {},
        }
    if job.source is None:
        raise HTTPException(status_code=404, detail="数据源不存在")
    if job.routing_mode not in {"single", "routes"}:
        raise HTTPException(status_code=400, detail="不支持的扫描路由模式")
    if job.routing_mode == "single":
        if not job.dataset_id:
            raise HTTPException(
                status_code=400, detail="单数据集模式必须指定目标数据集"
            )
        if db.get(Dataset, job.dataset_id) is None:
            raise HTTPException(status_code=404, detail="目标数据集不存在")
        if job.target_table_id:
            table = next(
                (
                    item
                    for item in tables_for_dataset(
                        db,
                        job.dataset_id,
                        create_default=False,
                    )
                    if item.id == job.target_table_id
                ),
                None,
            )
            if table is None:
                raise HTTPException(
                    status_code=400,
                    detail="固定目标表不存在或不属于目标数据集",
                )
    elif not db.scalar(
        select(DataSourceRoute.id)
        .where(
            DataSourceRoute.source_id == job.source_id,
            DataSourceRoute.enabled.is_(True),
        )
        .limit(1)
    ):
        raise HTTPException(status_code=400, detail="路由模式必须先配置数据源路由")
    validate_scan_requirements(job.source, job.scan_type, job.path)
    if "enabled" in values:
        next_scan = utc_now()
        if not job.enabled:
            next_scan = None
        job.next_scan_at = next_scan
    if "interval_seconds" in values and job.enabled:
        job.next_scan_at = next_scan_at(job)
    if (
        any(
            key in values
            for key in (
                "schedule_type",
                "schedule_time",
                "weekdays",
                "cron_expression",
                "timezone",
            )
        )
        and job.enabled
    ):
        try:
            job.next_scan_at = next_scan_at(job)
        except ValueError as error:
            db.rollback()
            raise HTTPException(status_code=400, detail=str(error)) from error
    db.commit()
    return serialize_job(load_job(db, job.id))


@router.delete("/jobs/{job_id}")
async def delete_job(job_id: str, db: Session = Depends(get_db)) -> dict[str, bool]:
    job = db.get(AutoScanJob, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="扫描任务不存在")
    if not await auto_scan_scheduler.cancel_job(job_id):
        raise HTTPException(status_code=409, detail="扫描任务正在停止，请稍后重试")
    scan_run_ids = select(AutoScanRun.id).where(AutoScanRun.job_id == job_id)
    db.execute(delete(AutoScanEvent).where(AutoScanEvent.scan_run_id.in_(scan_run_ids)))
    db.execute(delete(AutoScanRun).where(AutoScanRun.job_id == job_id))
    db.delete(job)
    db.commit()
    return {"deleted": True}


@router.post("/jobs/{job_id}/run")
async def run_job_now(
    job_id: str,
    request: Request,
    background_tasks: BackgroundTasks,
    drain: bool = False,
    wait: bool = True,
    _space_db: Session = Depends(get_db),
) -> dict[str, Any]:
    space_id = current_space_id(request)
    if not wait:
        db = session_for_space(space_id)
        try:
            job = db.get(AutoScanJob, job_id)
            if job is None:
                raise HTTPException(status_code=404, detail="扫描任务不存在")
            if job.status in {"queued", "running"}:
                raise HTTPException(status_code=409, detail="扫描任务正在运行")
            if job.status == "paused":
                raise HTTPException(
                    status_code=409,
                    detail="扫描任务已暂停，请先恢复",
                )
            job.status = "queued"
            job.last_error = ""
            job.updated_at = utc_now()
            db.commit()
            db.refresh(job)
            response = serialize_job(load_job(db, job.id))
        finally:
            db.close()
        background_tasks.add_task(
            auto_scan_scheduler.run_job_now,
            job_id,
            space_id,
            drain=drain,
        )
        return response
    try:
        await auto_scan_scheduler.run_job_now(
            job_id,
            space_id,
            drain=drain,
        )
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except RuntimeError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    db = session_for_space(space_id)
    try:
        return serialize_job(load_job(db, job_id))
    finally:
        db.close()


@router.post("/jobs/{job_id}/pause")
async def pause_job(job_id: str) -> dict[str, Any]:
    if not await auto_scan_scheduler.pause_job(job_id):
        raise HTTPException(status_code=404, detail="扫描任务不存在")
    return {"id": job_id, "status": "paused"}


@router.post("/jobs/{job_id}/resume")
async def resume_job(job_id: str) -> dict[str, Any]:
    if not await auto_scan_scheduler.resume_job(job_id):
        raise HTTPException(status_code=404, detail="扫描任务不存在")
    return {"id": job_id, "status": "ready", "next_scan_at": utc_now().isoformat()}


@router.post("/runs/{scan_run_id}/events/{event_id}/retry")
async def retry_scan_event(
    scan_run_id: str,
    event_id: str,
    payload: AutoScanRetryRequest,
    request: Request,
    _space_db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        result = await auto_scan_scheduler.retry_event(
            scan_run_id,
            event_id,
            current_space_id(request),
            parse_plan=payload.parse_plan,
            sheet_plans=payload.sheet_plans,
        )
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except (ValueError, PermissionError) as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    return result
