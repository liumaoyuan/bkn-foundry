# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from urllib.parse import urlparse

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from sqlalchemy import select
from sqlalchemy.orm import Session

from .agent_catalog import MCP_TOOLS
from .database import (
    current_space_id,
    get_control_db,
    get_db,
    require_initialized_control_database,
)
from .data_source_service import (
    prepare_source_config,
    prepare_source_config_update,
    public_source_config,
    resolved_source_config,
)
from .models import (
    McpToolDefinition,
    SkillDefinition,
)
from .query_safety import ordered_models
from .schemas import (
    McpToolCreate,
    McpToolExecuteRequest,
    McpToolUpdate,
    SkillCreate,
    SkillUpdate,
)


router = APIRouter(
    prefix="/api/capabilities",
    tags=["capabilities"],
    dependencies=[Depends(require_initialized_control_database)],
)

BUILTIN_MCP_TOOL_NAMES = {item["name"] for item in MCP_TOOLS}
HTTP_METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE"}


def _custom_tool_dict(tool: McpToolDefinition) -> dict[str, Any]:
    return {
        "id": tool.id,
        "name": tool.name,
        "display_name": tool.display_name,
        "description": tool.description,
        "read_only": tool.read_only,
        "requires_approval": tool.requires_approval,
        "tool_type": tool.tool_type,
        "config": public_source_config(tool.config),
        "enabled": tool.enabled,
        "built_in": False,
        "created_at": tool.created_at,
        "updated_at": tool.updated_at,
    }


def _skill_dict(skill: SkillDefinition) -> dict[str, Any]:
    return {
        "id": skill.id,
        "name": skill.name,
        "display_name": skill.display_name,
        "description": skill.description,
        "content": skill.content,
        "enabled": skill.enabled,
        "built_in": False,
        "created_at": skill.created_at,
        "updated_at": skill.updated_at,
    }


def _validate_http_config(config: dict[str, Any]) -> dict[str, Any]:
    url = str(config.get("url") or "").strip()
    method = str(config.get("method") or "POST").strip().upper()
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise HTTPException(
            status_code=400, detail="MCP HTTP 工具必须配置有效的 http/https URL"
        )
    if method not in HTTP_METHODS:
        raise HTTPException(status_code=400, detail="不支持的 HTTP 方法")
    headers_value = config.get("headers")
    headers: dict[str, str] = {}
    if headers_value is not None or not config.get("headers_encrypted"):
        headers = headers_value or {}
        if not isinstance(headers, dict) or any(
            not isinstance(key, str) or not isinstance(value, str)
            for key, value in headers.items()
        ):
            raise HTTPException(
                status_code=400, detail="HTTP headers 必须是字符串键值对"
            )
    try:
        timeout = float(config.get("timeout_seconds") or 30)
    except (TypeError, ValueError) as error:
        raise HTTPException(
            status_code=400, detail="timeout_seconds 必须是数字"
        ) from error
    if timeout < 1 or timeout > 300:
        raise HTTPException(
            status_code=400, detail="timeout_seconds 必须在 1 到 300 之间"
        )
    validated = {
        **config,
        "url": url,
        "method": method,
        "timeout_seconds": timeout,
    }
    if headers_value is not None or not config.get("headers_encrypted"):
        validated["headers"] = headers
    return validated


def _resolved_http_config(config: dict[str, Any]) -> dict[str, Any]:
    resolved = resolved_source_config(SimpleNamespace(config=config))
    return _validate_http_config(resolved)


@router.get("/mcp-tools")
def list_custom_mcp_tools(
    db: Session = Depends(get_control_db),
) -> list[dict[str, Any]]:
    tools = ordered_models(
        db,
        select(McpToolDefinition),
        model=McpToolDefinition,
        order_by=(McpToolDefinition.created_at.asc(),),
    )
    return [_custom_tool_dict(tool) for tool in tools]


@router.post("/mcp-tools", status_code=201)
def create_mcp_tool(
    payload: McpToolCreate,
    db: Session = Depends(get_control_db),
) -> dict[str, Any]:
    if payload.name in BUILTIN_MCP_TOOL_NAMES:
        raise HTTPException(status_code=409, detail="不能覆盖内置 MCP 工具")
    if db.scalar(
        select(McpToolDefinition.id).where(McpToolDefinition.name == payload.name)
    ):
        raise HTTPException(status_code=409, detail="MCP 工具名称已存在")
    tool = McpToolDefinition(
        name=payload.name,
        display_name=payload.display_name.strip(),
        description=payload.description.strip(),
        read_only=payload.read_only,
        requires_approval=payload.requires_approval,
        tool_type="http",
        config=prepare_source_config(_validate_http_config(payload.config)),
        enabled=payload.enabled,
    )
    db.add(tool)
    db.commit()
    db.refresh(tool)
    return _custom_tool_dict(tool)


@router.put("/mcp-tools/{tool_id}")
def update_mcp_tool(
    tool_id: str,
    payload: McpToolUpdate,
    db: Session = Depends(get_control_db),
) -> dict[str, Any]:
    tool = db.get(McpToolDefinition, tool_id)
    if tool is None:
        raise HTTPException(status_code=404, detail="MCP 工具不存在")
    values = payload.model_dump(exclude_unset=True)
    if "config" in values and values["config"] is not None:
        merged = prepare_source_config_update(tool.config or {}, values["config"])
        _resolved_http_config(merged)
        values["config"] = merged
    for key, value in values.items():
        setattr(tool, key, value)
    db.commit()
    db.refresh(tool)
    return _custom_tool_dict(tool)


@router.delete("/mcp-tools/{tool_id}", status_code=204)
def delete_mcp_tool(
    tool_id: str,
    db: Session = Depends(get_control_db),
) -> Response:
    tool = db.get(McpToolDefinition, tool_id)
    if tool is None:
        raise HTTPException(status_code=404, detail="MCP 工具不存在")
    db.delete(tool)
    db.commit()
    return Response(status_code=204)


@router.post("/mcp-tools/{tool_id}/execute")
def execute_mcp_tool(
    tool_id: str,
    payload: McpToolExecuteRequest,
    db: Session = Depends(get_control_db),
) -> dict[str, Any]:
    tool = db.get(McpToolDefinition, tool_id)
    if tool is None or not tool.enabled:
        raise HTTPException(status_code=404, detail="MCP 工具不存在或已停用")
    config = _resolved_http_config(tool.config)
    method = str(config["method"])
    try:
        with httpx.Client(
            timeout=float(config["timeout_seconds"]),
            follow_redirects=True,
        ) as client:
            response = client.request(
                method,
                str(config["url"]),
                headers=dict(config.get("headers") or {}),
                **(
                    {"params": payload.arguments}
                    if method in {"GET", "DELETE"}
                    else {"json": payload.arguments}
                ),
            )
    except Exception as error:
        raise HTTPException(
            status_code=502,
            detail=f"MCP 工具请求失败：{type(error).__name__}",
        ) from error
    try:
        body: Any = response.json()
    except ValueError:
        body = response.text[:20000]
    if response.is_error:
        raise HTTPException(
            status_code=502,
            detail=f"MCP 工具返回 HTTP {response.status_code}",
        )
    return {
        "tool_id": tool.id,
        "tool_name": tool.name,
        "status_code": response.status_code,
        "result": body,
    }


@router.get("/skills")
def list_custom_skills(db: Session = Depends(get_control_db)) -> list[dict[str, Any]]:
    skills = db.scalars(
        select(SkillDefinition).order_by(SkillDefinition.created_at.asc())
    ).all()
    return [_skill_dict(skill) for skill in skills]


@router.post("/skills", status_code=201)
def create_skill(
    payload: SkillCreate,
    db: Session = Depends(get_control_db),
) -> dict[str, Any]:
    if db.scalar(
        select(SkillDefinition.id).where(SkillDefinition.name == payload.name)
    ):
        raise HTTPException(status_code=409, detail="Skill 名称已存在")
    skill = SkillDefinition(
        name=payload.name,
        display_name=payload.display_name.strip(),
        description=payload.description.strip(),
        content=payload.content,
        enabled=payload.enabled,
    )
    db.add(skill)
    db.commit()
    db.refresh(skill)
    return _skill_dict(skill)


@router.put("/skills/{skill_id}")
def update_skill(
    skill_id: str,
    payload: SkillUpdate,
    db: Session = Depends(get_control_db),
) -> dict[str, Any]:
    skill = db.get(SkillDefinition, skill_id)
    if skill is None:
        raise HTTPException(status_code=404, detail="Skill 不存在")
    for key, value in payload.model_dump(exclude_unset=True).items():
        setattr(skill, key, value)
    db.commit()
    db.refresh(skill)
    return _skill_dict(skill)


@router.delete("/skills/{skill_id}", status_code=204)
def delete_skill(
    skill_id: str,
    db: Session = Depends(get_control_db),
) -> Response:
    skill = db.get(SkillDefinition, skill_id)
    if skill is None:
        raise HTTPException(status_code=404, detail="Skill 不存在")
    db.delete(skill)
    db.commit()
    return Response(status_code=204)
