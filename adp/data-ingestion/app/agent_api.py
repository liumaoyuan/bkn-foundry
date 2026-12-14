from __future__ import annotations

import json
from typing import Annotated, Any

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
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.orm import Session

from .agent_attachments import (
    cleanup_agent_attachments,
    store_agent_attachment,
    store_agent_attachments,
)
from .agent_catalog import AGENT_PROFILES, REPORT_AGENT_KEY
from .agent_runtime import (
    _authorize_tool_call,
    _approval_execution_arguments,
    _claim_approval_decision,
    _execute_tool,
    _mcp_session,
    business_error_message,
    clear_agent_session_cancellation,
    get_session_detail,
    request_agent_session_cancellation,
    resume_after_approval,
    run_agent_turn,
    stream_agent_turn,
    stream_approval_decision,
)
from .database import current_space_id, get_db
from .config import AUTH_ENABLED
from .model_access import default_model_status
from .models import (
    AgentBatchGroup,
    AgentBatchItem,
    AgentBatchPlan,
    AgentBatchRun,
    AgentApproval,
    AgentMemory,
    AgentMessage,
    AgentSession,
    utc_now,
)
from .schemas import (
    AgentApprovalBatchRequest,
    AgentApprovalRequest,
    AgentMemoryCreate,
    AgentSessionCreate,
    AgentTurnRequest,
)


router = APIRouter(prefix="/api/agent", tags=["agent"])
SUPPORTED_AGENT_KEYS = set(AGENT_PROFILES)
REPORT_AGENT_FILE_SUFFIXES = {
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
REPORT_AGENT_FILE_TYPES = {
    "txt",
    "pdf",
    "document",
    "csv",
    "excel",
    "image",
}

STREAM_RESPONSES = {
    200: {
        "description": "Server-sent events containing Agent progress and output",
        "content": {"text/event-stream": {"schema": {"type": "string"}}},
    }
}


def stream_events(events):
    async def body():
        async for event in events:
            yield f"data: {json.dumps(event, ensure_ascii=False, default=str)}\n\n"

    return StreamingResponse(
        body(),
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
        media_type="text/event-stream",
    )


async def stream_agent_turn_with_attachment_lifecycle(
    events,
    attachments: list[dict[str, Any]],
):
    persisted = False
    try:
        async for event in events:
            if event.get("type") == "user_message":
                persisted = True
            yield event
    finally:
        if not persisted:
            cleanup_agent_attachments(attachments)


def cleanup_attachments_after_failed_turn(
    error: Exception,
    attachments: list[dict[str, Any]],
) -> None:
    if not getattr(error, "attachments_persisted", False):
        cleanup_agent_attachments(attachments)


def current_owner(request: Request) -> str:
    caller = getattr(request.state, "caller", None)
    owner_id = str(getattr(caller, "subject", "") or "").strip()
    if not owner_id:
        raise HTTPException(status_code=401, detail="认证身份缺失")
    return owner_id


def current_access_token(request: Request) -> str:
    caller = getattr(request.state, "caller", None)
    access_token = str(getattr(caller, "access_token", "") or "").strip()
    if not access_token:
        if not AUTH_ENABLED:
            return ""
        raise HTTPException(status_code=401, detail="认证令牌缺失")
    return access_token


def owned_session(
    db: Session,
    session_id: str,
    owner_id: str,
) -> AgentSession:
    session = db.get(AgentSession, session_id)
    if session is None or session.owner_id != owner_id:
        raise HTTPException(status_code=404, detail="会话不存在")
    return session


def validate_agent_attachments(
    session: AgentSession,
    attachments: list[dict[str, Any]],
) -> None:
    if session.agent_key != REPORT_AGENT_KEY:
        return
    for attachment in attachments:
        if str(attachment.get("filename") or "").lower().endswith(
            tuple(REPORT_AGENT_FILE_SUFFIXES)
        ):
            attachment["recommended_pipeline"] = "report_graph_standard"
    invalid = [
        str(item.get("filename") or "")
        for item in attachments
        if (
            (
                not str(item.get("filename") or "")
                .lower()
                .endswith(tuple(REPORT_AGENT_FILE_SUFFIXES))
            )
            or (
                not str(item.get("filename") or "").lower().endswith(".zip")
                and str(item.get("file_type") or "") not in REPORT_AGENT_FILE_TYPES
            )
        )
    ]
    if invalid:
        raise HTTPException(
            status_code=400,
            detail=(
                "报文图谱 Agent 只接受 TXT、MD、DOCX、PDF、"
                "射击公告 CSV/Excel/ZIP 或带标注图片"
            ),
        )


@router.get("/status")
async def read_agent_status(request: Request) -> dict[str, Any]:
    return await default_model_status(current_access_token(request))


@router.get("/sessions")
def list_agent_sessions(
    request: Request,
    agent_key: str = "",
    db: Session = Depends(get_db),
) -> list[dict[str, Any]]:
    statement = select(AgentSession).where(
        AgentSession.owner_id == current_owner(request),
        AgentSession.graph_id
        == (str(getattr(request.state, "data_graph_id", "") or "default")),
    )
    if agent_key.strip():
        if agent_key not in SUPPORTED_AGENT_KEYS:
            raise HTTPException(status_code=400, detail="不支持的 Agent 类型")
        statement = statement.where(AgentSession.agent_key == agent_key)
    sessions = db.scalars(
        statement.order_by(AgentSession.updated_at.desc()).limit(100)
    ).all()
    return [
        {
            "id": item.id,
            "agent_key": item.agent_key,
            "graph_id": item.graph_id,
            "agent_type": item.agent_type,
            "tool_profile": item.tool_profile,
            "approval_profile": item.approval_profile,
            "title": item.title,
            "status": item.status,
            "created_at": item.created_at.isoformat(),
            "updated_at": item.updated_at.isoformat(),
        }
        for item in sessions
    ]


@router.post("/sessions")
def create_agent_session(
    payload: AgentSessionCreate,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    agent_key = payload.agent_key.strip()
    if agent_key not in SUPPORTED_AGENT_KEYS:
        raise HTTPException(status_code=400, detail="不支持的 Agent 类型")
    profile = AGENT_PROFILES[agent_key]
    session = AgentSession(
        owner_id=current_owner(request),
        graph_id=str(getattr(request.state, "data_graph_id", "") or "default"),
        agent_key=agent_key,
        agent_type=str(profile["agent_type"]),
        tool_profile=str(profile["tool_profile"]),
        approval_profile=str(profile["approval_profile"]),
        title=(
            payload.title.strip()
            or (
                "新报文抽取会话"
                if agent_key == "marine-message-graph-agent"
                else "新会话"
            )
        ),
    )
    db.add(session)
    db.commit()
    db.refresh(session)
    return {
        "id": session.id,
        "agent_key": session.agent_key,
        "graph_id": session.graph_id,
        "agent_type": session.agent_type,
        "tool_profile": session.tool_profile,
        "approval_profile": session.approval_profile,
        "title": session.title,
        "status": session.status,
        "created_at": session.created_at.isoformat(),
        "updated_at": session.updated_at.isoformat(),
    }


@router.get("/sessions/{session_id}")
def read_agent_session(
    session_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        owned_session(db, session_id, current_owner(request))
        return get_session_detail(db, session_id)
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error


@router.delete("/sessions/{session_id}")
def delete_agent_session(
    session_id: str,
    request: Request,
    force: Annotated[bool, Query()] = False,
    db: Session = Depends(get_db),
) -> dict[str, bool]:
    session = owned_session(db, session_id, current_owner(request))
    running_batch = db.scalar(
        select(AgentBatchPlan.id)
        .where(
            AgentBatchPlan.session_id == session.id,
            AgentBatchPlan.status == "running",
        )
        .limit(1)
    )
    if running_batch is None:
        running_batch = db.scalar(
            select(AgentBatchItem.id)
            .join(
                AgentBatchPlan,
                AgentBatchPlan.id == AgentBatchItem.plan_id,
            )
            .where(
                AgentBatchPlan.session_id == session.id,
                AgentBatchItem.status == "running",
            )
            .limit(1)
        )
    needs_force = session.status == "running" or running_batch is not None
    if needs_force and not force:
        raise HTTPException(
            status_code=409,
            detail="会话仍在运行。如确认会话已卡死，可选择停止并删除。",
        )
    if needs_force:
        request_agent_session_cancellation(session.id)
    attachments = [
        attachment
        for message in session.messages
        for attachment in (message.attachments or [])
    ]
    plan_ids = list(
        db.scalars(
            select(AgentBatchPlan.id).where(AgentBatchPlan.session_id == session.id)
        )
    )
    if plan_ids:
        if needs_force:
            db.query(AgentBatchPlan).filter(
                AgentBatchPlan.id.in_(plan_ids),
                AgentBatchPlan.status.in_(["approved", "running"]),
            ).update(
                {"status": "cancelled", "updated_at": utc_now()},
                synchronize_session=False,
            )
            db.query(AgentBatchItem).filter(
                AgentBatchItem.plan_id.in_(plan_ids),
                AgentBatchItem.status.in_(["queued", "running"]),
            ).update(
                {"status": "cancelled", "updated_at": utc_now()},
                synchronize_session=False,
            )
            db.commit()
        item_ids = list(
            db.scalars(
                select(AgentBatchItem.id).where(AgentBatchItem.plan_id.in_(plan_ids))
            )
        )
        if item_ids:
            db.query(AgentBatchRun).filter(AgentBatchRun.item_id.in_(item_ids)).delete(
                synchronize_session=False
            )
        db.query(AgentBatchItem).filter(AgentBatchItem.plan_id.in_(plan_ids)).delete(
            synchronize_session=False
        )
        db.query(AgentBatchGroup).filter(AgentBatchGroup.plan_id.in_(plan_ids)).delete(
            synchronize_session=False
        )
        db.query(AgentBatchPlan).filter(AgentBatchPlan.id.in_(plan_ids)).delete(
            synchronize_session=False
        )
    db.delete(session)
    db.commit()
    clear_agent_session_cancellation(session.id)
    cleanup_agent_attachments(attachments)
    return {"deleted": True}


@router.post("/sessions/{session_id}/messages")
async def send_agent_message(
    session_id: str,
    payload: AgentTurnRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        owned_session(db, session_id, current_owner(request))
        return await run_agent_turn(
            session_id,
            current_access_token(request),
            payload.content.strip(),
            current_space_id(request),
        )
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except RuntimeError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@router.post(
    "/sessions/{session_id}/messages/stream",
    response_class=StreamingResponse,
    responses=STREAM_RESPONSES,
)
async def send_agent_message_stream(
    session_id: str,
    payload: AgentTurnRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> StreamingResponse:
    try:
        owned_session(db, session_id, current_owner(request))
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    return stream_events(
        stream_agent_turn(
            session_id,
            current_access_token(request),
            payload.content.strip(),
            current_space_id(request),
        )
    )


@router.post("/sessions/{session_id}/messages/attachment")
async def send_agent_message_with_attachment(
    session_id: str,
    request: Request,
    file: Annotated[UploadFile, File()],
    content: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        session = owned_session(db, session_id, current_owner(request))
        if session.status == "awaiting_approval":
            raise RuntimeError("会话正在等待人工审批")
        if session.status == "running":
            raise RuntimeError("会话正在执行，请稍后再发送")
        content = content.strip()
        if len(content) > 50000:
            raise HTTPException(status_code=400, detail="消息内容超过长度限制")
        access_token = current_access_token(request)
        space_id = current_space_id(request)
        attachment = await store_agent_attachment(
            owner_id=session.owner_id,
            session_id=session.id,
            upload=file,
        )
        try:
            validate_agent_attachments(session, [attachment])
            return await run_agent_turn(
                session_id,
                access_token,
                content or None,
                space_id,
                attachments=[attachment],
            )
        except Exception as error:
            cleanup_attachments_after_failed_turn(
                error,
                [attachment],
            )
            raise
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except RuntimeError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@router.post("/sessions/{session_id}/messages/attachments")
async def send_agent_message_with_attachments(
    session_id: str,
    request: Request,
    files: Annotated[list[UploadFile], File()],
    content: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        session = owned_session(db, session_id, current_owner(request))
        if session.status == "awaiting_approval":
            raise RuntimeError("会话正在等待人工审批")
        if session.status == "running":
            raise RuntimeError("会话正在执行，请稍后再发送")
        content = content.strip()
        if len(content) > 50000:
            raise HTTPException(status_code=400, detail="消息内容超过长度限制")
        attachments, errors = await store_agent_attachments(
            owner_id=session.owner_id,
            session_id=session.id,
            uploads=files,
        )
        if errors:
            content = (
                f"{content}\n\n[附件校验警告]\n"
                + "\n".join(f"- {item['filename']}: {item['error']}" for item in errors)
            ).strip()
        try:
            validate_agent_attachments(session, attachments)
            return await run_agent_turn(
                session_id,
                current_access_token(request),
                content or None,
                current_space_id(request),
                attachments=attachments,
            )
        except Exception as error:
            cleanup_attachments_after_failed_turn(
                error,
                attachments,
            )
            raise
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except RuntimeError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@router.post(
    "/sessions/{session_id}/messages/attachment/stream",
    response_class=StreamingResponse,
    responses=STREAM_RESPONSES,
)
async def send_agent_message_with_attachment_stream(
    session_id: str,
    request: Request,
    file: Annotated[UploadFile, File()],
    content: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> StreamingResponse:
    try:
        session = owned_session(db, session_id, current_owner(request))
        if session.status == "awaiting_approval":
            raise RuntimeError("会话正在等待人工审批")
        if session.status == "running":
            raise RuntimeError("会话正在执行，请稍后再发送")
        content = content.strip()
        if len(content) > 50000:
            raise HTTPException(status_code=400, detail="消息内容超过长度限制")
        attachment = await store_agent_attachment(
            owner_id=session.owner_id,
            session_id=session.id,
            upload=file,
        )
        try:
            validate_agent_attachments(session, [attachment])
            return stream_events(
                stream_agent_turn_with_attachment_lifecycle(
                    stream_agent_turn(
                        session_id,
                        current_access_token(request),
                        content or None,
                        current_space_id(request),
                        attachments=[attachment],
                    ),
                    [attachment],
                )
            )
        except Exception as error:
            cleanup_attachments_after_failed_turn(
                error,
                [attachment],
            )
            raise
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except RuntimeError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@router.post(
    "/sessions/{session_id}/messages/attachments/stream",
    response_class=StreamingResponse,
    responses=STREAM_RESPONSES,
)
async def send_agent_message_with_attachments_stream(
    session_id: str,
    request: Request,
    files: Annotated[list[UploadFile], File()],
    content: Annotated[str, Form()] = "",
    db: Session = Depends(get_db),
) -> StreamingResponse:
    try:
        session = owned_session(db, session_id, current_owner(request))
        if session.status == "awaiting_approval":
            raise RuntimeError("会话正在等待人工审批")
        if session.status == "running":
            raise RuntimeError("会话正在执行，请稍后再发送")
        content = content.strip()
        if len(content) > 50000:
            raise HTTPException(status_code=400, detail="消息内容超过长度限制")
        attachments, errors = await store_agent_attachments(
            owner_id=session.owner_id,
            session_id=session.id,
            uploads=files,
        )
        if errors:
            content = (
                f"{content}\n\n[附件校验警告]\n"
                + "\n".join(f"- {item['filename']}: {item['error']}" for item in errors)
            ).strip()
        try:
            validate_agent_attachments(session, attachments)
            return stream_events(
                stream_agent_turn_with_attachment_lifecycle(
                    stream_agent_turn(
                        session_id,
                        current_access_token(request),
                        content or None,
                        current_space_id(request),
                        attachments=attachments,
                    ),
                    attachments,
                )
            )
        except Exception as error:
            cleanup_attachments_after_failed_turn(
                error,
                attachments,
            )
            raise
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except RuntimeError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


async def _approve_one(
    db: Session,
    *,
    session: AgentSession,
    approval: AgentApproval,
    access_token: str,
    space_id: str,
    reason: str = "",
    force_async: bool = False,
) -> dict[str, Any]:
    if approval is None or approval.session_id != session.id:
        raise HTTPException(status_code=404, detail="审批记录不存在")
    if approval.status != "pending":
        raise HTTPException(status_code=409, detail="该操作已经处理")
    try:
        await _authorize_tool_call(access_token, approval.tool_name)
    except PermissionError as error:
        raise HTTPException(status_code=403, detail=str(error)) from error
    try:
        _claim_approval_decision(
            db,
            approval,
            status="approved",
            reason=reason,
        )
    except RuntimeError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error

    error_message = ""
    try:
        async with _mcp_session(
            space_id,
            session.graph_id,
            session.id,
            session.owner_id,
            access_token,
        ) as mcp:
            arguments = _approval_execution_arguments(approval)
            if force_async and approval.tool_name in {
                "ingest_report_file",
                "ingest_local_file",
                "ingest_text",
            }:
                arguments["wait"] = False
            result = await _execute_tool(
                db,
                session.id,
                mcp,
                approval.tool_name,
                arguments,
            )
        content = json.dumps(result, ensure_ascii=False, default=str)
        approval.result = result
    except Exception as error:
        error_message = business_error_message(error)
        content = json.dumps(
            {"error": error_message},
            ensure_ascii=False,
        )
        approval.result = {"error": content}
    approval.status = "approved"
    db.add(
        AgentMessage(
            session_id=session.id,
            role="tool",
            name=approval.tool_name,
            tool_call_id=approval.tool_call_id,
            content=content,
        )
    )
    db.commit()
    return {
        "approval_id": approval.id,
        "status": approval.status,
        "success": not error_message,
        "result": approval.result,
        "error": error_message,
    }


@router.post("/sessions/{session_id}/approvals/{approval_id}/approve")
async def approve_agent_tool(
    session_id: str,
    approval_id: str,
    payload: AgentApprovalRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    session = owned_session(db, session_id, current_owner(request))
    approval = db.get(AgentApproval, approval_id)
    if approval is None or approval.session_id != session.id:
        raise HTTPException(status_code=404, detail="审批记录不存在")
    await _approve_one(
        db,
        session=session,
        approval=approval,
        access_token=current_access_token(request),
        space_id=current_space_id(request),
        reason=payload.reason,
    )
    return await resume_after_approval(
        session_id,
        current_access_token(request),
        current_space_id(request),
    )


@router.post("/sessions/{session_id}/approvals/approve-batch")
async def approve_agent_tools_batch(
    session_id: str,
    payload: AgentApprovalBatchRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    session = owned_session(db, session_id, current_owner(request))
    access_token = current_access_token(request)
    space_id = current_space_id(request)
    items: list[dict[str, Any]] = []
    seen: set[str] = set()
    for approval_id in payload.approval_ids:
        if approval_id in seen:
            continue
        seen.add(approval_id)
        approval = db.get(AgentApproval, approval_id)
        try:
            if approval is None or approval.session_id != session.id:
                raise HTTPException(status_code=404, detail="审批记录不存在")
            items.append(
                await _approve_one(
                    db,
                    session=session,
                    approval=approval,
                    access_token=access_token,
                    space_id=space_id,
                    reason=payload.reason,
                    force_async=True,
                )
            )
        except HTTPException as error:
            items.append(
                {
                    "approval_id": approval_id,
                    "status": (
                        approval.status if approval is not None else "missing"
                    ),
                    "success": False,
                    "result": approval.result if approval is not None else {},
                    "error": str(error.detail),
                }
            )
        except Exception as error:
            items.append(
                {
                    "approval_id": approval_id,
                    "status": (
                        approval.status if approval is not None else "error"
                    ),
                    "success": False,
                    "result": approval.result if approval is not None else {},
                    "error": business_error_message(error),
                }
            )
    session_detail = await resume_after_approval(
        session_id,
        access_token,
        space_id,
    )
    return {
        "items": items,
        "succeeded": sum(1 for item in items if item["success"]),
        "failed": sum(1 for item in items if not item["success"]),
        "session": session_detail,
    }


@router.post(
    "/sessions/{session_id}/approvals/{approval_id}/approve/stream",
    response_class=StreamingResponse,
    responses=STREAM_RESPONSES,
)
async def approve_agent_tool_stream(
    session_id: str,
    approval_id: str,
    payload: AgentApprovalRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> StreamingResponse:
    session = owned_session(db, session_id, current_owner(request))
    approval = db.get(AgentApproval, approval_id)
    if approval is None or approval.session_id != session.id:
        raise HTTPException(status_code=404, detail="审批记录不存在")
    if approval.status != "pending":
        raise HTTPException(status_code=409, detail="该操作已经处理")
    return stream_events(
        stream_approval_decision(
            session_id,
            approval_id,
            current_access_token(request),
            current_space_id(request),
            approve=True,
            reason=payload.reason,
            owner_id=current_owner(request),
        )
    )


@router.post("/sessions/{session_id}/approvals/{approval_id}/reject")
async def reject_agent_tool(
    session_id: str,
    approval_id: str,
    payload: AgentApprovalRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    session = owned_session(db, session_id, current_owner(request))
    approval = db.get(AgentApproval, approval_id)
    if approval is None or approval.session_id != session.id:
        raise HTTPException(status_code=404, detail="审批记录不存在")
    if approval.status != "pending":
        raise HTTPException(status_code=409, detail="该操作已经处理")
    result = {"error": "用户拒绝执行该写入工具"}
    try:
        _claim_approval_decision(
            db,
            approval,
            status="rejected",
            reason=payload.reason or "用户拒绝执行",
        )
    except RuntimeError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    approval.result = result
    db.add(
        AgentMessage(
            session_id=session_id,
            role="tool",
            name=approval.tool_name,
            tool_call_id=approval.tool_call_id,
            content=json.dumps(result, ensure_ascii=False),
        )
    )
    db.commit()
    return await resume_after_approval(
        session_id,
        current_access_token(request),
        current_space_id(request),
    )


@router.post(
    "/sessions/{session_id}/approvals/{approval_id}/reject/stream",
    response_class=StreamingResponse,
    responses=STREAM_RESPONSES,
)
async def reject_agent_tool_stream(
    session_id: str,
    approval_id: str,
    payload: AgentApprovalRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> StreamingResponse:
    session = owned_session(db, session_id, current_owner(request))
    approval = db.get(AgentApproval, approval_id)
    if approval is None or approval.session_id != session.id:
        raise HTTPException(status_code=404, detail="审批记录不存在")
    if approval.status != "pending":
        raise HTTPException(status_code=409, detail="该操作已经处理")
    return stream_events(
        stream_approval_decision(
            session_id,
            approval_id,
            current_access_token(request),
            current_space_id(request),
            approve=False,
            reason=payload.reason,
            owner_id=current_owner(request),
        )
    )


@router.post("/sessions/{session_id}/memories")
def create_agent_memory(
    session_id: str,
    payload: AgentMemoryCreate,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    session = owned_session(db, session_id, current_owner(request))
    memory = db.scalar(
        select(AgentMemory).where(
            AgentMemory.session_id == session.id,
            AgentMemory.memory_key == payload.key,
        )
    )
    if memory is None:
        memory = AgentMemory(
            session_id=session.id,
            memory_key=payload.key,
            value=payload.value,
        )
        db.add(memory)
    else:
        memory.value = payload.value
        memory.updated_at = utc_now()
    db.commit()
    db.refresh(memory)
    return {
        "id": memory.id,
        "memory_key": memory.memory_key,
        "value": memory.value,
        "created_at": memory.created_at.isoformat(),
        "updated_at": memory.updated_at.isoformat(),
    }


@router.delete("/sessions/{session_id}/memories/{memory_id}")
def delete_agent_memory(
    session_id: str,
    memory_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, bool]:
    session = owned_session(db, session_id, current_owner(request))
    memory = db.get(AgentMemory, memory_id)
    if memory is None or memory.session_id != session.id:
        raise HTTPException(status_code=404, detail="记忆不存在")
    db.delete(memory)
    db.commit()
    return {"deleted": True}
