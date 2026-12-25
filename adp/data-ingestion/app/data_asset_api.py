from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated, Any
from uuid import uuid4

from fastapi import (
    APIRouter,
    Depends,
    File,
    Form,
    HTTPException,
    Query,
    Request,
    UploadFile,
)
from sqlalchemy.orm import Session

from .config import APP_ENV, MAX_UPLOAD_BYTES, REPORT_EXTRACTION_TASK_WORKERS
from .bulk_batch_service import (
    create_bulk_batch,
    enqueue_existing_extraction_run,
    refresh_batch_state,
)
from .data_asset_service import (
    MAX_REPORT_BATCH_FILES,
    DataAssetPageOut,
    UnifiedTaskPageOut,
    list_data_assets,
    list_unified_tasks,
)
from .data_asset_batch_service import (
    cancel_no_agent_task,
    create_no_agent_report_run,
    prepare_resume_no_agent_task,
    submit_tracked_report_extraction,
    validate_graph_id,
)
from .database import current_space_id, get_db, resolve_data_space
from .report_graph.models import Report
from .report_graph.schemas import CancelRunRequest
from .report_graph.security import (
    require_internal_business_actor,
    viewer_from_request,
    visible_report_ids,
)
from .report_graph.rules import (
    RULE_MODE_NO_AGENT,
    normalize_table_type,
    resolve_no_agent_rule_profile,
    validate_rule_selection_for_input,
)
from .task_executors import QueueCapacityError
from .homogeneous_zip import expand_homogeneous_zip
from .models import BulkBatch
from .upload_names import safe_upload_filename


REPORT_SUFFIXES = {
    ".txt",
    ".md",
    ".docx",
    ".pdf",
    ".csv",
    ".xlsx",
    ".xlsm",
    ".zip",
    ".jpg",
    ".jpeg",
    ".png",
    ".webp",
    ".bmp",
    ".tif",
    ".tiff",
}


router = APIRouter(prefix="/api/data-assets", tags=["data-assets"])


async def _read_upload(file: UploadFile) -> bytes:
    chunks: list[bytes] = []
    total = 0
    while chunk := await file.read(1024 * 1024):
        total += len(chunk)
        if total > MAX_UPLOAD_BYTES:
            raise HTTPException(status_code=413, detail="文件超过上传大小限制")
        chunks.append(chunk)
    return b"".join(chunks)


def _parse_report_batch_assignments(
    raw: str,
    *,
    file_count: int,
) -> dict[int, dict[str, str]]:
    if not raw.strip():
        return {}
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as error:
        raise HTTPException(
            status_code=400,
            detail="逐文件规则配置不是有效 JSON",
        ) from error
    if not isinstance(payload, list):
        raise HTTPException(
            status_code=400,
            detail="逐文件规则配置必须是数组",
        )
    if len(payload) > MAX_REPORT_BATCH_FILES:
        raise HTTPException(
            status_code=413,
            detail=f"单次最多提交 {MAX_REPORT_BATCH_FILES} 份报文",
        )
    assignments: dict[int, dict[str, str]] = {}
    for entry in payload:
        if not isinstance(entry, dict):
            raise HTTPException(status_code=400, detail="逐文件规则配置项必须是对象")
        raw_index = entry.get("index")
        if isinstance(raw_index, bool) or (
            isinstance(raw_index, float) and not raw_index.is_integer()
        ):
            raise HTTPException(status_code=400, detail="逐文件规则配置的 index 无效")
        try:
            index = int(raw_index)
        except (TypeError, ValueError) as error:
            raise HTTPException(
                status_code=400,
                detail="逐文件规则配置的 index 无效",
            ) from error
        if index < 1 or index > file_count:
            raise HTTPException(
                status_code=400,
                detail=f"逐文件规则配置的 index 超出范围：{index}",
            )
        if index in assignments:
            raise HTTPException(
                status_code=400,
                detail=f"逐文件规则配置存在重复 index：{index}",
            )
        assignment: dict[str, str] = {}
        if "rule_profile_id" in entry:
            value = entry.get("rule_profile_id")
            if value is not None and not isinstance(value, str):
                raise HTTPException(
                    status_code=400,
                    detail=f"第 {index} 个文件的 rule_profile_id 无效",
                )
            assignment["rule_profile_id"] = (value or "").strip()
        if "table_type" in entry:
            value = entry.get("table_type")
            if value is not None and not isinstance(value, str):
                raise HTTPException(
                    status_code=400,
                    detail=f"第 {index} 个文件的 table_type 无效",
                )
            try:
                assignment["table_type"] = normalize_table_type(value or "")
            except ValueError as error:
                raise HTTPException(status_code=400, detail=str(error)) from error
        assignments[index] = assignment
    return assignments


def _serialize_rule_selection(
    selection: Any,
    *,
    table_type: str,
) -> dict[str, Any]:
    return {
        "source": selection.source,
        "profile_id": selection.rule_profile_id,
        "rule_mode": RULE_MODE_NO_AGENT,
        "table_type": table_type,
        "version": selection.version,
        "checksum": selection.checksum,
        "rule_format": selection.rule_format,
        "adapter": str(
            selection.metadata.get("adapter") or "document_text"
        ),
        "applicable_file_types": list(
            selection.metadata.get("applicable_file_types") or []
        ),
        "application_mode": str(
            selection.metadata.get("application_mode") or "builtin"
        ),
    }


@router.get("", response_model=DataAssetPageOut)
def data_assets(
    request: Request,
    q: Annotated[str, Query()] = "",
    asset_type: Annotated[str, Query()] = "",
    include_deleted: Annotated[bool, Query()] = False,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 50,
    db: Session = Depends(get_db),
) -> dict:
    space_id = current_space_id(request)
    space = resolve_data_space(space_id)
    return list_data_assets(
        db,
        space_id=space.id,
        space_name=space.name,
        database_label=space.database_label,
        q=q,
        asset_type=asset_type,
        include_deleted=include_deleted,
        page=page,
        page_size=page_size,
    )


@router.get("/tasks", response_model=UnifiedTaskPageOut)
def unified_tasks(
    request: Request,
    q: Annotated[str, Query()] = "",
    task_type: Annotated[str, Query()] = "",
    status: Annotated[str, Query()] = "",
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 50,
    db: Session = Depends(get_db),
) -> dict:
    viewer = viewer_from_request(request)
    space_id = current_space_id(request)
    return list_unified_tasks(
        db,
        space_id=space_id,
        visible_report_ids=visible_report_ids(
            db,
            space_id=space_id,
            viewer=viewer,
        ),
        q=q,
        task_type=task_type,
        status=status,
        page=page,
        page_size=page_size,
    )


@router.post("/report-extraction-batches", status_code=202)
async def create_report_extraction_batch(
    request: Request,
    files: Annotated[list[UploadFile], File()],
    graph_id: Annotated[str, Form()],
    rule_profile_id: Annotated[str, Form()] = "",
    table_type: Annotated[str, Form()] = "",
    item_assignments: Annotated[str, Form()] = "",
    target_report_id: Annotated[str, Form()] = "",
    bulk_batch_id: Annotated[str, Form()] = "",
    bulk_batch_open: Annotated[bool, Form()] = False,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    require_internal_business_actor(request)
    if not files:
        raise HTTPException(status_code=400, detail="请选择至少一份报文")
    if len(files) > MAX_REPORT_BATCH_FILES:
        raise HTTPException(
            status_code=413,
            detail=f"单次最多提交 {MAX_REPORT_BATCH_FILES} 份报文",
        )
    if target_report_id and len(files) != 1:
        raise HTTPException(
            status_code=400,
            detail="更新已有报文时每次只能提交一个文件",
        )
    space_id = current_space_id(request)
    assignments = _parse_report_batch_assignments(
        item_assignments,
        file_count=len(files),
    )
    try:
        resolved_table_type = normalize_table_type(table_type)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    direct_table_files = [
        (index, upload.filename or "")
        for index, upload in enumerate(files, start=1)
        if Path(upload.filename or "").suffix.lower() in {".csv", ".xlsx", ".xlsm"}
    ]
    missing_table_types = [
        filename
        for index, filename in direct_table_files
        if not assignments.get(index, {}).get("table_type", resolved_table_type)
    ]
    if missing_table_types:
        raise HTTPException(
            status_code=400,
            detail=(
                "以下表格文件必须由用户明确选择表格类型："
                + "、".join(missing_table_types)
            ),
        )
    try:
        validate_graph_id(db, space_id=space_id, graph_id=graph_id)
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    global_rule_selection = None
    if not assignments:
        try:
            global_rule_selection = resolve_no_agent_rule_profile(
                db,
                space_id=space_id,
                profile_id=rule_profile_id,
                table_type=resolved_table_type,
            )
        except LookupError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error

    if bulk_batch_id.strip():
        bulk_batch = db.get(BulkBatch, bulk_batch_id.strip())
        if (
            bulk_batch is None
            or bulk_batch.space_id != space_id
            or bulk_batch.batch_type != "report_extraction"
        ):
            raise HTTPException(status_code=404, detail="报文抽取批次不存在")
        if bulk_batch.status in {"completed", "completed_with_errors", "cancelled"}:
            raise HTTPException(status_code=409, detail="已经结束的批次不能继续追加")
        bulk_batch.config = {
            **(bulk_batch.config or {}),
            "append_open": True,
        }
        db.commit()
    else:
        bulk_batch = create_bulk_batch(
            db,
            batch_type="report_extraction",
            space_id=space_id,
            created_by=viewer_from_request(request).subject,
            source_type="upload_operation",
            target_type="report_graph",
            target_id=graph_id,
            config={
                "item_kind": "report_extraction",
                "request_file_limit": MAX_REPORT_BATCH_FILES,
                "append_open": True,
            },
        )
        db.commit()
        db.refresh(bulk_batch)
    batch_id = bulk_batch.id
    viewer = viewer_from_request(request)
    viewer_metadata = {
        "subject": viewer.subject,
        "is_admin": viewer.is_admin,
        "trace_id": viewer.trace_id,
        "roles": sorted(viewer.roles),
        "permissions": sorted(viewer.permissions),
    }
    items: list[dict[str, Any]] = []
    for index, upload in enumerate(files, start=1):
        filename = safe_upload_filename(
            upload.filename or f"report-{index}.txt",
            f"report-{index}.txt",
        )
        assignment = assignments.get(index, {})
        item_rule_profile_id = assignment.get("rule_profile_id", rule_profile_id)
        if Path(filename).suffix.lower() not in REPORT_SUFFIXES:
            items.append(
                {
                    "index": index,
                    "filename": filename,
                    "status": "rejected",
                    "report_id": "",
                    "run_id": "",
                    "reused": False,
                    "error": (
                        "仅支持 TXT、MD、DOCX、PDF、射击公告 CSV/Excel/ZIP 或带标注图片"
                    ),
                    "rule": None,
                }
            )
            continue
        try:
            content = await _read_upload(upload)
            archive_group = ""
            member_suffixes: list[str] = []
            suffix = Path(filename).suffix.lower()
            candidate_table_type = assignment.get(
                "table_type",
                resolved_table_type,
            )
            if suffix in {".csv", ".xlsx", ".xlsm"}:
                if not candidate_table_type:
                    raise ValueError(
                        "表格文件必须由用户明确选择表格类型：射击公告或通用军事表格"
                    )
                item_table_type = candidate_table_type
            else:
                item_table_type = ""
            if suffix == ".zip":
                archive = expand_homogeneous_zip(
                    filename,
                    content,
                    allowed_groups={
                        "tabular_group",
                        "media_group",
                        "document_group",
                    },
                )
                if archive.data_type_group == "media_group" and any(
                    member.file_type != "image" for member in archive.members
                ):
                    raise ValueError("图片 ZIP 中只能包含图片文件")
                archive_group = archive.data_type_group
                member_suffixes = [
                    Path(member.path).suffix.lower()
                    for member in archive.members
                ]
                if archive_group == "tabular_group":
                    if not candidate_table_type:
                        raise ValueError(
                            "表格 ZIP 必须由用户明确选择表格类型："
                            "射击公告或通用军事表格"
                        )
                    item_table_type = candidate_table_type
            if global_rule_selection is not None:
                rule_selection = global_rule_selection
            else:
                rule_selection = resolve_no_agent_rule_profile(
                    db,
                    space_id=space_id,
                    profile_id=item_rule_profile_id,
                    table_type=item_table_type,
                )
            validate_rule_selection_for_input(
                rule_selection,
                filename=filename,
                archive_group=archive_group,
                member_suffixes=member_suffixes,
                table_type=item_table_type,
            )
            created = await create_no_agent_report_run(
                db,
                space_id=space_id,
                graph_id=graph_id,
                filename=filename,
                content=content,
                viewer=viewer,
                batch_id=batch_id,
                batch_index=index,
                batch_size=len(files),
                rule_profile_id=rule_selection.rule_profile_id,
                rule_selection=rule_selection,
                table_type=item_table_type,
                target_report_id=target_report_id,
            )
            rule_snapshot = {
                "source": rule_selection.source,
                "profile_id": rule_selection.rule_profile_id,
                "version": rule_selection.version,
                "checksum": rule_selection.checksum,
                "name": rule_selection.name,
                "content": rule_selection.content,
                "priority": rule_selection.priority,
                "rule_format": rule_selection.rule_format,
                "metadata": dict(rule_selection.metadata or {}),
                "rule_mode": rule_selection.rule_mode,
            }
            enqueue_existing_extraction_run(
                db,
                batch=bulk_batch,
                run=created.run,
                filename=filename,
                viewer_metadata=viewer_metadata,
                rule_snapshot=rule_snapshot,
                target_graph_id=graph_id,
                table_type=item_table_type,
                file_size=int(getattr(upload, "size", 0) or len(content)),
                file_sha256=str(getattr(created.run, "dedupe_key", "") or ""),
            )
            db.commit()
            if APP_ENV == "test":
                from .report_graph.router import _run_background

                try:
                    submit_tracked_report_extraction(
                        _run_background,
                        tracking_run_id=created.run.id,
                        task_key=f"graph:{space_id}:{graph_id}",
                        priority=5,
                        space_id=space_id,
                        run_id=created.run.id,
                        graph_id=graph_id,
                        timezone=str(
                            getattr(created.run, "timezone", "Asia/Shanghai")
                        ),
                        access_token=str(
                            getattr(
                                getattr(request.state, "caller", None),
                                "access_token",
                                "",
                            )
                            or ""
                        ),
                    )
                except QueueCapacityError as queue_error:
                    created.run.status = "failed"
                    created.run.error_message = str(queue_error)
                    db.commit()
                    items.append(
                        {
                            "index": index,
                            "filename": filename,
                            "status": "failed",
                            "report_id": created.report.id,
                            "run_id": created.run.id,
                            "reused": False,
                            "error": str(queue_error),
                            "rule": _serialize_rule_selection(
                                rule_selection,
                                table_type=item_table_type,
                            ),
                        }
                    )
                    continue
            items.append(
                {
                    "index": index,
                    "filename": filename,
                    "status": "accepted",
                    "report_id": created.report.id,
                    "run_id": created.run.id,
                    "reused": created.reused,
                    "error": "",
                    "rule": _serialize_rule_selection(
                        rule_selection,
                        table_type=item_table_type,
                    ),
                }
            )
        except Exception as error:
            db.rollback()
            items.append(
                {
                    "index": index,
                    "filename": filename,
                    "status": "failed",
                    "report_id": "",
                    "run_id": "",
                    "reused": False,
                    "error": f"{type(error).__name__}: {error}",
                    "rule": None,
                }
            )
    accepted = sum(item["status"] == "accepted" for item in items)
    bulk_batch.config = {
        **(bulk_batch.config or {}),
        "append_open": bool(bulk_batch_open),
    }
    refresh_batch_state(db, bulk_batch)
    db.commit()
    response: dict[str, Any] = {
        "batch_id": batch_id,
        "bulk_batch_id": bulk_batch.id,
        "status": "accepted" if accepted == len(files) else "partial",
        "max_files": MAX_REPORT_BATCH_FILES,
        "concurrency": REPORT_EXTRACTION_TASK_WORKERS,
        "items": items,
    }
    if global_rule_selection is not None:
        response["rule"] = _serialize_rule_selection(
            global_rule_selection,
            table_type=resolved_table_type,
        )
    return response


@router.post("/tasks/report_extraction/{run_id}/cancel")
def cancel_report_extraction_task(
    run_id: str,
    request: Request,
    payload: CancelRunRequest | None = None,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        run = cancel_no_agent_task(
            db,
            space_id=current_space_id(request),
            run_id=run_id,
            reason=payload.reason if payload is not None else "",
            viewer=viewer_from_request(request),
        )
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except PermissionError as error:
        raise HTTPException(status_code=403, detail=str(error)) from error
    return {
        "run_id": run.id,
        "status": run.status,
        "cooperative": True,
        "checkpoint_resume": False,
        "requeue_semantics": "full_restart",
        "reason": payload.reason if payload is not None else "",
    }


@router.post("/tasks/report_extraction/{run_id}/requeue", status_code=202)
def requeue_report_extraction_task(
    run_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return _requeue_report_extraction_task(
        run_id,
        request,
        db,
    )


@router.post("/tasks/report_extraction/{run_id}/resume", status_code=202)
def resume_report_extraction_task(
    run_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return _requeue_report_extraction_task(
        run_id,
        request,
        db,
    )


def _requeue_report_extraction_task(
    run_id: str,
    request: Request,
    db: Session,
) -> dict[str, Any]:
    try:
        run = prepare_resume_no_agent_task(
            db,
            space_id=current_space_id(request),
            run_id=run_id,
            viewer=viewer_from_request(request),
        )
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except PermissionError as error:
        raise HTTPException(status_code=403, detail=str(error)) from error
    from .report_graph.router import _run_background
    report = db.get(Report, run.report_id)
    graph_id = report.graph_id if report is not None else "default"

    try:
        submit_tracked_report_extraction(
            _run_background,
            tracking_run_id=run.id,
            task_key=f"graph:{current_space_id(request)}:{graph_id}",
            priority=0,
            space_id=current_space_id(request),
            run_id=run.id,
            graph_id=graph_id,
            timezone=run.timezone,
            access_token=str(
                getattr(
                    getattr(request.state, "caller", None),
                    "access_token",
                    "",
                )
                or ""
            ),
        )
    except QueueCapacityError as error:
        raise HTTPException(status_code=429, detail=str(error)) from error
    return {
        "run_id": run.id,
        "status": run.status,
        "execution_mode": "full_restart",
        "checkpoint_resume": False,
        "requeued": True,
        "message": "任务已重新排队，将从报文接收阶段完整重新执行",
    }
