from __future__ import annotations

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

from .config import MAX_UPLOAD_BYTES, REPORT_EXTRACTION_TASK_WORKERS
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


@router.get("", response_model=DataAssetPageOut)
def data_assets(
    request: Request,
    q: Annotated[str, Query()] = "",
    asset_type: Annotated[str, Query()] = "",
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
    target_report_id: Annotated[str, Form()] = "",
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
    try:
        resolved_table_type = normalize_table_type(table_type)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    direct_table_files = [
        upload.filename or ""
        for upload in files
        if Path(upload.filename or "").suffix.lower() in {".csv", ".xlsx", ".xlsm"}
    ]
    if direct_table_files and not resolved_table_type:
        raise HTTPException(
            status_code=400,
            detail="表格文件必须由用户明确选择表格类型：射击公告或通用军事表格",
        )
    try:
        validate_graph_id(db, space_id=space_id, graph_id=graph_id)
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    try:
        rule_selection = resolve_no_agent_rule_profile(
            db,
            space_id=space_id,
            profile_id=rule_profile_id,
            table_type=resolved_table_type,
        )
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error

    batch_id = uuid4().hex
    viewer = viewer_from_request(request)
    items: list[dict[str, Any]] = []
    for index, upload in enumerate(files, start=1):
        filename = safe_upload_filename(
            upload.filename or f"report-{index}.txt",
            f"report-{index}.txt",
        )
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
                }
            )
            continue
        try:
            content = await _read_upload(upload)
            archive_group = ""
            member_suffixes: list[str] = []
            item_table_type = (
                resolved_table_type
                if Path(filename).suffix.lower() in {".csv", ".xlsx", ".xlsm"}
                else ""
            )
            if Path(filename).suffix.lower() == ".zip":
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
                    if not resolved_table_type:
                        raise ValueError(
                            "表格 ZIP 必须由用户明确选择表格类型："
                            "射击公告或通用军事表格"
                        )
                    item_table_type = resolved_table_type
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
            if not created.reused:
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
                        timezone=created.run.timezone,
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
                    created.report.parse_status = "failed"
                    created.report.parse_error = str(queue_error)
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
                }
            )
    accepted = sum(item["status"] == "accepted" for item in items)
    return {
        "batch_id": batch_id,
        "status": "accepted" if accepted == len(files) else "partial",
        "max_files": MAX_REPORT_BATCH_FILES,
        "concurrency": REPORT_EXTRACTION_TASK_WORKERS,
        "rule": {
            "source": rule_selection.source,
            "profile_id": rule_selection.rule_profile_id,
            "rule_mode": RULE_MODE_NO_AGENT,
            "table_type": resolved_table_type,
            "version": rule_selection.version,
            "checksum": rule_selection.checksum,
            "rule_format": rule_selection.rule_format,
            "adapter": str(
                rule_selection.metadata.get("adapter") or "document_text"
            ),
            "applicable_file_types": list(
                rule_selection.metadata.get("applicable_file_types") or []
            ),
            "application_mode": str(
                rule_selection.metadata.get("application_mode") or "builtin"
            ),
        },
        "items": items,
    }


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
