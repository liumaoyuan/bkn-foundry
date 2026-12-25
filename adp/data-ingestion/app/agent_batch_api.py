from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy import select
from sqlalchemy.orm import Session

from .agent_batch_service import (
    approve_batch_plan,
    batch_status,
    cancel_batch_plan,
    create_batch_plan,
    create_plan_datasets,
    execute_batch_plan,
    inspect_attachments,
    load_batch_plan,
    retry_batch_items,
    serialize_batch_plan,
    update_batch_plan,
)
from .database import current_space_id, get_db
from .models import AgentBatchPlan, AgentSession
from .publication_context import publication_context_from_request
from .query_safety import ordered_models
from .schemas import (
    AgentBatchPlanCreate,
    AgentBatchPlanUpdate,
    AgentBatchRetryRequest,
)


router = APIRouter(prefix="/api/agent/batches", tags=["agent-batches"])


def _caller_subject(request: Request) -> str:
    caller = getattr(request.state, "caller", None)
    return str(getattr(caller, "subject", "") or "")


def _session_for_request(
    request: Request,
    db: Session,
    session_id: str = "",
) -> AgentSession:
    requested_id = (
        session_id
        or request.headers.get("x-data-ingestion-agent-session-id", "")
    ).strip()
    if not requested_id:
        raise HTTPException(status_code=400, detail="缺少 Agent 会话 ID")
    session = db.get(AgentSession, requested_id)
    subject = _caller_subject(request)
    if session is None:
        raise HTTPException(status_code=404, detail="会话不存在")
    if (
        subject != "internal:data-ingestion"
        and session.owner_id != subject
    ):
        raise HTTPException(status_code=404, detail="会话不存在")
    return session


def _owned_plan(
    request: Request,
    db: Session,
    plan_id: str,
) -> AgentBatchPlan:
    try:
        plan = load_batch_plan(db, plan_id)
    except LookupError as error:
        raise HTTPException(status_code=404, detail="批次计划不存在") from error
    session = db.get(AgentSession, plan.session_id)
    subject = _caller_subject(request)
    if (
        session is None
        or (
            subject != "internal:data-ingestion"
            and session.owner_id != subject
        )
    ):
        raise HTTPException(status_code=404, detail="批次计划不存在")
    return plan


@router.get("")
def list_batch_plans(
    request: Request,
    session_id: str = "",
    db: Session = Depends(get_db),
) -> list[dict[str, Any]]:
    session = _session_for_request(request, db, session_id)
    plans = ordered_models(
        db,
        select(AgentBatchPlan).where(
            AgentBatchPlan.session_id == session.id
        ),
        model=AgentBatchPlan,
        order_by=(AgentBatchPlan.created_at.desc(),),
        limit=100,
    )
    return [
        serialize_batch_plan(load_batch_plan(db, plan.id))
        for plan in plans
    ]


@router.post("/inspect")
def inspect_batch_attachments(
    payload: dict[str, Any],
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    session = _session_for_request(request, db)
    attachment_ids = [
        str(item)
        for item in payload.get("attachment_ids") or []
        if str(item).strip()
    ]
    if not attachment_ids:
        raise HTTPException(status_code=400, detail="请提供 attachment_ids")
    try:
        return inspect_attachments(
            db,
            session=session,
            attachment_ids=attachment_ids,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


@router.post("")
def create_plan(
    payload: AgentBatchPlanCreate,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    session = _session_for_request(request, db)
    try:
        plan = create_batch_plan(
            db,
            session=session,
            space_id=current_space_id(request),
            payload=payload,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    return serialize_batch_plan(plan)


@router.get("/{plan_id}")
def get_plan(
    plan_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return serialize_batch_plan(_owned_plan(request, db, plan_id))


@router.put("/{plan_id}")
def update_plan(
    plan_id: str,
    payload: AgentBatchPlanUpdate,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    plan = _owned_plan(request, db, plan_id)
    try:
        return serialize_batch_plan(
            update_batch_plan(db, plan=plan, payload=payload)
        )
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@router.post("/{plan_id}/approve")
def approve_plan(
    plan_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    plan = _owned_plan(request, db, plan_id)
    try:
        return serialize_batch_plan(approve_batch_plan(db, plan))
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@router.post("/{plan_id}/datasets")
def create_plan_dataset_records(
    plan_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    plan = _owned_plan(request, db, plan_id)
    try:
        prepared = create_plan_datasets(db, plan)
        if prepared.status == "failed":
            failure_messages = [
                warning
                for warning in prepared.warnings
                if "数据集准备失败" in warning
            ]
            raise HTTPException(
                status_code=409,
                detail=(
                    "批次数据集准备失败："
                    + ("；".join(failure_messages) or "请检查目标数据集")
                ),
            )
        return serialize_batch_plan(prepared)
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@router.post("/{plan_id}/execute")
def execute_plan(
    plan_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    plan = _owned_plan(request, db, plan_id)
    try:
        return serialize_batch_plan(
            execute_batch_plan(
                db,
                plan,
                publish_context=publication_context_from_request(request),
            )
        )
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@router.get("/{plan_id}/status")
def get_plan_status(
    plan_id: str,
    request: Request,
    page: int = 1,
    page_size: int = 50,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return batch_status(
        _owned_plan(request, db, plan_id),
        page=page,
        page_size=page_size,
    )


@router.post("/{plan_id}/retry")
def retry_plan_items(
    plan_id: str,
    payload: AgentBatchRetryRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    plan = _owned_plan(request, db, plan_id)
    try:
        return serialize_batch_plan(
            retry_batch_items(
                db,
                plan,
                payload.item_ids,
                publish_context=publication_context_from_request(request),
            )
        )
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@router.post("/{plan_id}/cancel")
def cancel_plan(
    plan_id: str,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    plan = _owned_plan(request, db, plan_id)
    try:
        return serialize_batch_plan(cancel_batch_plan(db, plan))
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
