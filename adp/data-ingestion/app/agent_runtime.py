from __future__ import annotations

import json
import os
import re
import sys
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from copy import deepcopy
from pathlib import Path
from typing import Any

from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from sqlalchemy import select, update
from sqlalchemy.orm import Session, selectinload

from .agent_catalog import REPORT_AGENT_KEY, get_skill_content, tool_allowed_for_profile
from .auth import check_permission, introspect_token
from .config import (
    AGENT_HISTORY_LIMIT,
    AGENT_MAX_OUTPUT_CONTINUATIONS,
    AGENT_MAX_OUTPUT_TOKENS,
    AGENT_MAX_TOOL_ROUNDS,
    AGENT_SELF_API_URL,
    AUTH_ENABLED,
    MCP_ALLOWED_ROOTS,
)
from .database import SessionLocal as ControlSessionLocal
from .model_access import post_chat_completion, stream_chat_completion
from .dataset_naming import normalize_dataset_name
from .dataset_service import (
    dataset_is_targetable,
    targetable_dataset_ids,
)
from .secret_store import decrypt_secret, encrypt_secret
from .models import (
    AgentApproval,
    AgentBatchPlan,
    AgentMemory,
    AgentMessage,
    AgentSession,
    Dataset,
    utc_now,
)

_HISTORY_TOOL_RESULT_CHAR_LIMIT = 6000
from .query_safety import ordered_models


def business_error_message(error: BaseException) -> str:
    """Return the actionable leaf error instead of an ExceptionGroup wrapper."""

    nested_errors = getattr(error, "exceptions", None)
    if nested_errors:
        for nested in nested_errors:
            message = business_error_message(nested)
            if message:
                return message
    message = str(error).strip()
    return message or type(error).__name__


WRITE_TOOLS = {
    "ingest_local_file",
    "ingest_text",
    "create_scan_job",
    "run_scan_job_now",
    "create_mcp_tool",
    "call_custom_mcp_tool",
    "create_skill",
    "update_skill",
    "create_dataset",
    "create_datasets_batch",
    "ingest_batch",
    "retry_batch_items",
    "cancel_batch",
    "create_source",
    "update_source",
    "create_source_routes",
    "ingest_report_file",
    "submit_report_extraction_batch",
    "pause_bulk_batch",
    "resume_bulk_batch",
    "cancel_bulk_batch",
    "retry_bulk_batch",
    "retry_report_graph_run",
    "review_report_graph",
    "upload_report_rule_file",
}

_CANCELLED_AGENT_SESSIONS: set[str] = set()
_AGENT_SESSION_CANCELLATION_LOCK = threading.Lock()


class AgentSessionCancelled(RuntimeError):
    pass


def request_agent_session_cancellation(session_id: str) -> None:
    with _AGENT_SESSION_CANCELLATION_LOCK:
        _CANCELLED_AGENT_SESSIONS.add(session_id)


def _raise_if_agent_session_cancelled(session_id: str) -> None:
    with _AGENT_SESSION_CANCELLATION_LOCK:
        cancelled = session_id in _CANCELLED_AGENT_SESSIONS
    if cancelled:
        raise AgentSessionCancelled("会话已取消并删除")


def clear_agent_session_cancellation(session_id: str) -> None:
    with _AGENT_SESSION_CANCELLATION_LOCK:
        _CANCELLED_AGENT_SESSIONS.discard(session_id)
LOCAL_TOOL_NAMES = {"remember_memory", "recall_memory"}
TOOL_PERMISSIONS = {
    "create_dataset": "create",
    "create_datasets_batch": "create",
    "ingest_batch": "create",
    "ingest_local_file": "create",
    "ingest_text": "create",
    "create_source": "create",
    "update_source": "modify",
    "create_source_routes": "modify",
    "create_scan_job": "task_manage",
    "run_scan_job_now": "task_manage",
    "retry_batch_items": "task_manage",
    "cancel_batch": "task_manage",
    "create_mcp_tool": "task_manage",
    "call_custom_mcp_tool": "mcp_execute",
    "create_skill": "task_manage",
    "update_skill": "task_manage",
    "ingest_report_file": "create",
    "submit_report_extraction_batch": "create",
    "pause_bulk_batch": "task_manage",
    "resume_bulk_batch": "task_manage",
    "cancel_bulk_batch": "task_manage",
    "retry_bulk_batch": "task_manage",
    "retry_report_graph_run": "task_manage",
    "review_report_graph": "modify",
    "upload_report_rule_file": "modify",
}
SAFE_ARGUMENT_KEYS = {
    "authorization",
    "api_key",
    "password",
    "private_key",
    "secret",
    "token",
}
BACKEND_DIR = Path(__file__).resolve().parents[1]
REPORT_ATTACHMENT_MANIFEST_MARKER = "[本次附件处理清单]"
REPORT_ATTACHMENT_MANIFEST_PATTERN = re.compile(
    r"^- file_name=(?P<file_name>.*?); "
    r"file_type=(?P<file_type>.*?); "
    r"category=(?P<category>.*?); "
    r"table_type=(?P<table_type>.*?); "
    r"rule_profile_id=(?P<rule_profile_id>.*?); "
    r"rule_source=(?P<rule_source>.*?)$"
)

LOCAL_TOOL_DEFINITIONS = [
    {
        "name": "remember_memory",
        "description": "保存用户明确要求记住的长期会话事实。不要自动保存临时信息。",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string", "description": "简短稳定的记忆键"},
                "value": {"type": "string", "description": "要记住的内容"},
            },
            "required": ["key", "value"],
        },
    },
    {
        "name": "recall_memory",
        "description": "读取当前会话已经保存的长期记忆。",
        "inputSchema": {"type": "object", "properties": {}},
    },
]


def _mcp_environment(
    space_id: str = "default",
    graph_id: str = "default",
    session_id: str = "",
    actor_subject: str = "",
    actor_access_token: str = "",
) -> dict[str, str]:
    return {
        **os.environ,
        "MCP_API_URL": AGENT_SELF_API_URL,
        "MCP_ALLOWED_ROOTS": os.pathsep.join(MCP_ALLOWED_ROOTS),
        "PYTHONPATH": str(BACKEND_DIR),
        "PYTHONUTF8": "1",
        "DATA_INGESTION_SPACE_ID": space_id,
        "DATA_INGESTION_GRAPH_ID": graph_id,
        "DATA_INGESTION_AGENT_SESSION_ID": session_id,
        "DATA_INGESTION_ACTOR_SUBJECT": actor_subject,
        "DATA_INGESTION_ACTOR_ACCESS_TOKEN": actor_access_token,
    }


@asynccontextmanager
async def _mcp_session(
    space_id: str = "default",
    graph_id: str = "default",
    session_id: str = "",
    actor_subject: str = "",
    actor_access_token: str = "",
):
    environment = _mcp_environment(
        space_id,
        graph_id,
        session_id,
        actor_subject,
        actor_access_token,
    )
    parameters = StdioServerParameters(
        command=sys.executable,
        args=["-m", "app.mcp_server"],
        cwd=BACKEND_DIR,
        env=environment,
    )
    async with stdio_client(parameters) as streams:
        async with ClientSession(*streams) as session:
            await session.initialize()
            yield session


def _tool_definition(tool) -> dict[str, Any]:
    schema = tool.inputSchema or {"type": "object", "properties": {}}
    return {
        "type": "function",
        "function": {
            "name": tool.name,
            "description": tool.description or "",
            "parameters": schema,
        },
    }


async def _model_tools(
    mcp: ClientSession,
    tool_profile: str = "data-ingestion",
) -> list[dict[str, Any]]:
    mcp_tools = await mcp.list_tools()
    tools = [
        _tool_definition(tool)
        for tool in mcp_tools.tools
        if tool_allowed_for_profile(tool.name, tool_profile)
    ]
    tools.extend(
        {
            "type": "function",
            "function": {
                "name": item["name"],
                "description": item["description"],
                "parameters": item["inputSchema"],
            },
        }
        for item in LOCAL_TOOL_DEFINITIONS
    )
    return tools


async def _authorize_tool_call(
    access_token: str,
    tool_name: str,
) -> None:
    if not AUTH_ENABLED or tool_name in LOCAL_TOOL_NAMES:
        return
    if not access_token:
        raise PermissionError("缺少访问令牌，无法执行 MCP 工具")
    subject, _client_id = await introspect_token(access_token)
    operation = TOOL_PERMISSIONS.get(tool_name, "view")
    if not await check_permission(subject, operation):
        raise PermissionError(f"当前用户没有执行 {tool_name} 所需的 {operation} 权限")


def _bounded_tool_result(name: str, value: Any) -> Any:
    if isinstance(value, list) and len(value) > 100:
        return {
            "items": value[:100],
            "truncated": True,
            "omitted_count": len(value) - 100,
        }
    if not isinstance(value, dict):
        return value
    if name in {"ingest_local_file", "ingest_text", "get_ingestion_run"}:
        stages = value.get("stages") if isinstance(value.get("stages"), list) else []
        return {
            "id": value.get("id"),
            "dataset_id": value.get("dataset_id"),
            "table_id": value.get("table_id"),
            "table_name": value.get("table_name"),
            "batch_id": value.get("batch_id"),
            "template_code": value.get("template_code"),
            "status": value.get("status"),
            "original_name": value.get("original_name"),
            "inserted_count": value.get("inserted_count"),
            "updated_count": value.get("updated_count"),
            "duplicate_count": value.get("duplicate_count"),
            "error_count": value.get("error_count"),
            "error_message": value.get("error_message"),
            "fingerprint": value.get("fingerprint"),
            "stages": [
                {
                    "sequence": stage.get("sequence"),
                    "name": stage.get("name"),
                    "status": stage.get("status"),
                    "input_count": stage.get("input_count"),
                    "output_count": stage.get("output_count"),
                    "summary": stage.get("summary"),
                }
                for stage in stages
            ],
        }
    if name in {
        "inspect_attachments",
        "plan_batch_ingestion",
        "create_datasets_batch",
        "ingest_batch",
        "get_batch_status",
        "retry_batch_items",
        "cancel_batch",
    }:
        if name == "inspect_attachments":
            items = value.get("items") if isinstance(value.get("items"), list) else []
            return {
                **value,
                "items": [
                    {
                        **item,
                        "preview": {
                            **(item.get("preview") or {}),
                            "rows": ((item.get("preview") or {}).get("rows") or [])[:5],
                        },
                    }
                    for item in items[:20]
                ],
                "truncated": len(items) > 20,
            }
        return value
    if name == "list_source_tables":
        return value
    if name == "plan_source_routes":
        items = value.get("routes") if isinstance(value.get("routes"), list) else []
        if len(items) > 100:
            return {
                **value,
                "routes": items[:100],
                "truncated": True,
                "omitted_count": len(items) - 100,
                "summary": value.get("summary") or {},
            }
        return value
    text = json.dumps(value, ensure_ascii=False, default=str)
    if len(text) > 20000:
        return {"summary": text[:20000], "truncated": True}
    return value


async def _execute_tool(
    db: Session,
    session_id: str,
    mcp: ClientSession,
    name: str,
    arguments: dict[str, Any],
) -> dict[str, Any]:
    if name == "remember_memory":
        key = str(arguments.get("key", "")).strip()
        value = str(arguments.get("value", "")).strip()
        if not key or not value:
            raise ValueError("key 和 value 不能为空")
        memory = db.scalar(
            select(AgentMemory).where(
                AgentMemory.session_id == session_id,
                AgentMemory.memory_key == key,
            )
        )
        if memory:
            memory.value = value
        else:
            db.add(
                AgentMemory(
                    session_id=session_id,
                    memory_key=key,
                    value=value,
                )
            )
        db.commit()
        return {"saved": True, "key": key, "value": value}

    if name == "recall_memory":
        memories = db.scalars(
            select(AgentMemory)
            .where(AgentMemory.session_id == session_id)
            .order_by(AgentMemory.updated_at.asc())
        ).all()
        return {
            "memories": [
                {"key": item.memory_key, "value": item.value} for item in memories
            ]
        }

    _enforce_report_attachment_manifest(db, session_id, name, arguments)
    result = await mcp.call_tool(name, arguments)
    payload: Any
    if result.structuredContent is not None:
        payload = result.structuredContent
    else:
        texts = [
            item.text for item in result.content if getattr(item, "type", "") == "text"
        ]
        if len(texts) == 1:
            try:
                payload = json.loads(texts[0])
            except (TypeError, ValueError, json.JSONDecodeError):
                payload = texts[0]
        else:
            payload = texts
    if result.isError:
        message = (
            str(payload.get("error") or payload.get("message") or "")
            if isinstance(payload, dict)
            else str(payload)
        )
        raise RuntimeError(message or f"工具 {name} 执行失败")
    return _bounded_tool_result(name, payload)


def _normalize_runtime_path(value: Any) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    try:
        return os.path.normcase(str(Path(raw).expanduser().resolve()))
    except (OSError, RuntimeError, ValueError):
        return os.path.normcase(raw)


def _latest_report_attachment_manifest(
    db: Session,
    session_id: str,
) -> tuple[AgentMessage, dict[str, dict[str, str]]] | None:
    messages = ordered_models(
        db,
        select(AgentMessage).where(
            AgentMessage.session_id == session_id,
            AgentMessage.role == "user",
        ),
        model=AgentMessage,
        order_by=(
            AgentMessage.created_at.desc(),
            AgentMessage.id.desc(),
        ),
        limit=1,
    )
    message = messages[0] if messages else None
    if message is None:
        return None
    content = message.content or ""
    if (
        REPORT_ATTACHMENT_MANIFEST_MARKER not in content
        or not (message.attachments or [])
    ):
        return None
    entries: dict[str, dict[str, str]] = {}
    for raw_line in content.splitlines():
        match = REPORT_ATTACHMENT_MANIFEST_PATTERN.match(raw_line.strip())
        if match is not None:
            entries[match.group("file_name")] = match.groupdict()
    return message, entries


def _enforce_report_attachment_manifest(
    db: Session,
    session_id: str,
    tool_name: str,
    arguments: dict[str, Any],
) -> None:
    """Bind report ingest arguments to the per-file choices confirmed in the UI."""

    if tool_name != "ingest_report_file":
        return
    manifest = _latest_report_attachment_manifest(db, session_id)
    if manifest is None:
        return
    message, entries = manifest
    requested_path = _normalize_runtime_path(arguments.get("file_path"))
    attachment = next(
        (
            item
            for item in (message.attachments or [])
            if _normalize_runtime_path(item.get("file_path"))
            == requested_path
        ),
        None,
    )
    if attachment is None:
        raise ValueError("file_path 不属于本轮用户上传的附件，已拒绝执行")
    filename = str(attachment.get("filename") or "")
    entry = entries.get(filename)
    if entry is None:
        raise ValueError(f"附件 {filename} 不在本轮附件处理清单中，已拒绝执行")
    if entry.get("category") == "spreadsheet_table" and not entry.get("rule_profile_id"):
        raise ValueError("通用军事表格缺少映射规则，已拒绝执行")
    requested_table_type = str(arguments.get("table_type") or "").strip()
    if requested_table_type != entry.get("table_type", ""):
        raise ValueError(
            f"文件 {filename} 的 table_type 必须使用页面确认值 "
            f"{entry.get('table_type') or '空值'}"
        )
    requested_rule_profile_id = str(arguments.get("rule_profile_id") or "").strip()
    if requested_rule_profile_id != entry.get("rule_profile_id", ""):
        raise ValueError(
            f"文件 {filename} 的 rule_profile_id 必须使用页面确认值 "
            f"{entry.get('rule_profile_id') or '空值（默认规则）'}"
        )


def _history_messages(db: Session, session_id: str) -> list[dict[str, Any]]:
    messages = ordered_models(
        db,
        select(AgentMessage).where(AgentMessage.session_id == session_id),
        model=AgentMessage,
        order_by=(
            AgentMessage.created_at.desc(),
            AgentMessage.id.desc(),
        ),
        limit=AGENT_HISTORY_LIMIT,
    )
    messages.reverse()
    last_user_index = max(
        (index for index, message in enumerate(messages) if message.role == "user"),
        default=-1,
    )
    historical_message_ids = (
        {message.id for message in messages[:last_user_index]}
        if last_user_index >= 0
        else set()
    )
    tools_by_call_id = {
        message.tool_call_id: message
        for message in messages
        if message.role == "tool" and message.tool_call_id
    }
    conversation = [
        message
        for message in messages
        if message.role != "tool"
        and not (
            message.role == "assistant"
            and not (message.content or "").strip()
            and not message.tool_calls
        )
    ]
    result: list[dict[str, Any]] = []

    def append_message(message: AgentMessage) -> None:
        item: dict[str, Any] = {"role": message.role}
        content = message.content or ""
        attachments = message.attachments or []
        if attachments:
            attachment_context = "\n".join(
                (
                    f"- id={attachment.get('id', '')} "
                    f"filename={attachment.get('filename', '')} "
                    f"type={attachment.get('file_type', '')} "
                    f"pipeline={attachment.get('recommended_pipeline', '')} "
                    f"size={attachment.get('size', 0)} "
                    f"file_path={attachment.get('file_path', '')}"
                )
                for attachment in attachments
            )
            content = f"{content}\n\n[用户上传附件]\n{attachment_context}".strip()
        item["content"] = content
        if message.tool_calls:
            item["tool_calls"] = _sanitized_tool_calls(message.tool_calls)
        reasoning_content = message.reasoning_content
        if message.role == "assistant" and reasoning_content is not None:
            item["reasoning_content"] = reasoning_content
        if message.tool_call_id:
            item["tool_call_id"] = message.tool_call_id
        if message.name:
            item["name"] = message.name
        if (
            message.role == "tool"
            and message.id in historical_message_ids
            and len(content) > _HISTORY_TOOL_RESULT_CHAR_LIMIT
        ):
            head_length = _HISTORY_TOOL_RESULT_CHAR_LIMIT // 2
            tail_length = _HISTORY_TOOL_RESULT_CHAR_LIMIT - head_length - 96
            omitted = len(content) - head_length - tail_length
            item["content"] = (
                f"{content[:head_length]}\n"
                f"...[较早工具结果已截断，省略 {omitted} 个字符]...\n"
                f"{content[-tail_length:]}"
            )
        result.append(item)

    for message in conversation:
        append_message(message)
        if message.role != "assistant" or not message.tool_calls:
            continue
        for call in message.tool_calls:
            if not isinstance(call, dict):
                continue
            tool_call_id = str(call.get("id") or "")
            tool_message = tools_by_call_id.pop(tool_call_id, None)
            if tool_message is not None:
                append_message(tool_message)
    return result


def _add_system_instruction(
    messages: list[dict[str, Any]],
    content: str,
) -> None:
    """Keep system guidance in the leading system message.

    Some OpenAI-compatible model servers reject conversations where a system
    message appears after user/assistant/tool messages.
    """
    instruction = content.strip()
    if not instruction:
        return
    if messages and messages[0].get("role") == "system":
        leading = str(messages[0].get("content") or "").strip()
        messages[0] = {
            **messages[0],
            "content": f"{leading}\n\n{instruction}".strip(),
        }
        return
    messages.insert(0, {"role": "system", "content": instruction})


def _system_prompt(db: Session, session_id: str) -> str:
    session = db.get(AgentSession, session_id)
    agent_key = session.agent_key if session is not None else ""
    control_db = ControlSessionLocal()
    try:
        skill_bundle = get_skill_content(
            control_db,
            agent_key or "marine-data-ingestion-agent",
        )
    finally:
        control_db.close()
    skill = skill_bundle["content"]
    custom_skills = (
        "\n\n".join(
            f"### {item['display_name']} ({item['name']})\n{item['content']}"
            for item in skill_bundle.get("custom", [])
            if item.get("enabled")
        )
        or "（无用户自定义 Skill）"
    )
    memories = db.scalars(
        select(AgentMemory)
        .where(AgentMemory.session_id == session_id)
        .order_by(AgentMemory.updated_at.asc())
    ).all()
    memory_text = (
        "\n".join(f"- {item.memory_key}: {item.value}" for item in memories)
        or "（暂无）"
    )
    if agent_key == REPORT_AGENT_KEY:
        return f"""
你是“报文图谱 Agent”。你只处理普通文档、射击公告表格、通用军事表格和带标注图片的解析、实体/关系/事件抽取、时间规范化、证据核验、审核和图谱同步检查。

工程约束：
1. 只能使用当前 profile 暴露的报文图谱工具，不得调用多源表格入库、数据集创建、扫描任务或数据源配置工具。
2. 用户上传附件后，先确认文件名和意图；单份报文调用 ingest_report_file，多份报文调用 submit_report_extraction_batch 一次提交结构化清单。不得猜测文件路径，也不得为大批量文件逐份循环调用工具。
   存储位置已由用户在页面选择并确认；不要要求用户回复“确认”，不要展示或索要内部 graph_id。
   提交后说明任务已进入后台队列并结束本轮；页面会自动刷新抽取状态。不要在同一轮反复查询
   queued/running 的报文，也不要因为状态暂时未完成而继续调用工具。
3. 抽取前先调用 report_graph_rules，该工具只返回 Agent 规则库。只有用户明确指定某一份 Agent 规则时才传 rule_profile_id；未指定必须留空并使用 Agent 默认规则。不得使用无 Agent 规则，也不得静默换规则。文件名或 ID 不能唯一匹配时必须先请用户澄清。
4. 用户上传自己的 Agent 规则文件时，先从附件元数据取得路径，调用 upload_report_rule_file。上传后不会自动应用；若用户明确要用该文件，把返回的规则 ID 传给本次 ingest_report_file。
5. CSV、XLSX、XLSM 或表格 ZIP 的表格类型必须由用户在界面明确选择为 shooting_bulletin（射击公告）或 spreadsheet_table（通用军事表格）。你不得自行分类、不得缺省走射击公告；调用 ingest_report_file 时必须原样传 table_type。通用军事表格没有内置列映射，用户未确认映射规则时不得提交。普通文档和图片的 table_type 留空。
6. 如果用户消息包含“[本次附件处理清单]”，先按清单中的 file_name 匹配“[用户上传附件]”里的 file_path，再逐文件严格遵守清单：category、table_type、rule_profile_id 必须原样传给 ingest_report_file；不得把某个文件的规则或表格类型套用到其他文件，不得自行更改 rule_profile_id 或 table_type。清单中的 rule_profile_id 为空表示使用当前类型的 Agent 默认规则；非空表示用户为该类型明确选择的 Agent 用户规则，失败时不得改用默认规则。
7. 使用 report_graph_standard 的 Agent 抽取链路。未指定用户规则时，模型不可用或失败可回退 Agent 默认规则并明确说明 fallback；明确指定用户规则时不得回退，必须报告失败。
8. 默认使用模型管理中的平台 LLM；只有用户明确指定时才覆盖模型。Agent 规则和无 Agent 规则完全隔离；两边都要用时必须由用户显式复制发布。
9. 每条实体、关系和事件结果必须保留原文证据位置。低置信度结果不能自动发布。
10. 写入、规则上传/启用、重试和审核操作必须直接发起工具调用，由系统的“批准/拒绝”审批卡等待人工批准；
   不要在聊天中要求用户先回复“确认”。审批完成后最多核验一次结果。
   如果运行仍在 queued/running，说明后台仍在处理并结束本轮，不得持续轮询；只有 failed 才建议重试。
11. 本 Agent 只执行报文抽取、证据核验、审核和图谱同步相关流程。
12. 输出保持简洁，说明规则模式/来源/版本、表格类型、report_id、run_id、状态、实体/关系/事件数量、失败原因、fallback 和图同步状态。
13. 只有用户明确要求记住时才调用 remember_memory。

当前会话长期记忆：
{memory_text}

Agent Skill：
{skill}
""".strip()
    recent_plans = ordered_models(
        db,
        select(AgentBatchPlan).where(
            AgentBatchPlan.session_id == session_id
        ),
        model=AgentBatchPlan,
        order_by=(AgentBatchPlan.created_at.desc(),),
        limit=5,
    )
    batch_state = (
        "\n".join(
            "- plan_id={id}；status={status}；total={total}；"
            "completed={completed}；failed={failed}；"
            "cancelled={cancelled}；duplicate={duplicate}；"
            "inserted={inserted}；updated={updated}".format(
                id=plan.id,
                status=plan.status,
                total=(plan.summary or {}).get("total", 0),
                completed=(plan.summary or {}).get("completed", 0),
                failed=(plan.summary or {}).get("failed", 0),
                cancelled=(plan.summary or {}).get("cancelled", 0),
                duplicate=(plan.summary or {}).get("duplicate", 0),
                inserted=(plan.summary or {}).get("inserted_count", 0),
                updated=(plan.summary or {}).get("updated_count", 0),
            )
            for plan in recent_plans
        )
        or "（当前会话暂无批次计划）"
    )
    return f"""
你是“多源数据入库 Agent”。你在受约束的 Harness Runtime 中工作。

工程约束：
1. 所有数据操作必须通过 MCP 工具完成，不能直接写数据库或文件系统。
2. 所有写入工具必须先请求人工批准；系统会自动中断。
3. 不得创建不存在的数据集，不得猜测 dataset_id；不得直接修改表结构。
   结构化数据只能通过 structured_standard 入库管线按 Profile 演进逻辑 Schema。
4. 单个附件可使用 inspect_local_file/ingest_local_file；多个附件必须先调用
   inspect_attachments，再按表格、文档、媒体分组调用 plan_batch_ingestion，
   展示计划并等待用户确认，最后只调用 ingest_batch（同时完成缺失数据集创建），
   不能逐文件直接写入，也不要在批次入库前逐次调用创建数据集工具。
5. 返回结果保持简洁，说明 run_id、状态、写入数、重复数和失败阶段。
6. 只有用户明确要求记住时才调用 remember_memory。会话已保存记忆会自动加入上下文。
7. 用户消息中的“[用户上传附件]”表示用户已经附加文件。目标数据集必须由用户
   明确给出名称或 ID；无匹配时只能提出创建建议，用户确认后才能创建。
8. Excel 必须通过批次执行走 Sheet 拆分逻辑，不能调用普通单文件入库。
9. 数据源操作先 list_sources；创建后 test_source；再 list_source_tables；
   混合文件类型必须先 plan_source_routes，不能静默写入同一数据集。
10. 同一数据类型和同一管线分组默认复用目标数据集，不得无理由拆分；
    CSV/Excel 使用 tabular_standard，XML/JSON/JSONL/YAML/TSV 使用
    structured_standard，两类不能混在同一分组。
11. 结构化附件先查看 inspect_attachments/inspect_local_file 返回的记录路径候选、
    完整 Schema 来源、集合规则和变体警告；必要时 list_structured_profiles 后
    固定 structured_profile_id。不得根据前 20 条样例宣称完整 Schema。
12. 下面的批次状态来自数据库最新读取，是本轮对话中计划状态的权威来源；
    历史消息或工具调用中过期的“草稿/未执行”描述必须忽略。
    用户询问计划状态时，若计划仍在运行，必须调用 get_batch_status 再回答。

当前会话批次状态：
{batch_state}

当前会话长期记忆：
{memory_text}

Agent Skill：
{skill}

用户自定义 Skill：
{custom_skills}
""".strip()


def _user_names_dataset(db: Session, content: str) -> bool:
    normalized = normalize_dataset_name(content)
    if not normalized:
        return False
    datasets = db.scalars(select(Dataset)).all()
    allowed_ids = targetable_dataset_ids(db)
    for dataset in datasets:
        if not dataset_is_targetable(dataset, allowed_ids):
            continue
        dataset_name = normalize_dataset_name(dataset.name)
        if dataset.id.casefold() in normalized:
            return True
        if len(dataset_name) >= 2 and dataset_name in normalized:
            return True
    return False


def _requires_dataset_clarification(
    db: Session,
    content: str,
    attachments: list[dict[str, Any]] | None,
    agent_key: str = "",
) -> bool:
    if agent_key == REPORT_AGENT_KEY:
        return False
    return bool(attachments) and not _user_names_dataset(db, content)


def _normalize_tool_calls(tool_calls: list[Any]) -> list[dict[str, Any]]:
    normalized = []
    for call in tool_calls:
        if hasattr(call, "model_dump"):
            item = call.model_dump()
        elif isinstance(call, dict):
            item = call
        else:
            item = {
                "id": getattr(call, "id", ""),
                "type": getattr(call, "type", "function"),
                "function": {
                    "name": getattr(call.function, "name", ""),
                    "arguments": getattr(call.function, "arguments", "{}"),
                },
            }
        normalized.append(item)
    return normalized


def _redact_tool_arguments(value: Any, key: str = "") -> Any:
    normalized_key = key.casefold().replace("-", "_")
    if normalized_key in SAFE_ARGUMENT_KEYS:
        return "[REDACTED]"
    if isinstance(value, dict):
        return {
            str(item_key): _redact_tool_arguments(item_value, str(item_key))
            for item_key, item_value in value.items()
        }
    if isinstance(value, list):
        return [_redact_tool_arguments(item, key) for item in value]
    return value


def _sanitized_tool_calls(
    tool_calls: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    sanitized = deepcopy(tool_calls)
    for call in sanitized:
        function = call.get("function") or {}
        raw_arguments = function.get("arguments") or "{}"
        try:
            arguments = (
                json.loads(raw_arguments)
                if isinstance(raw_arguments, str)
                else raw_arguments
            )
        except json.JSONDecodeError:
            arguments = {"raw": raw_arguments}
        function["arguments"] = json.dumps(
            _redact_tool_arguments(arguments),
            ensure_ascii=False,
        )
        call["function"] = function
    return sanitized


def _approval_execution_arguments(approval: AgentApproval) -> dict[str, Any]:
    if approval.arguments_encrypted:
        try:
            value = json.loads(decrypt_secret(approval.arguments_encrypted))
            arguments = value if isinstance(value, dict) else {}
        except Exception as error:
            raise RuntimeError("审批执行参数无法解密") from error
    else:
        arguments = dict(approval.arguments or {})
    return arguments


def _encrypted_tool_arguments(arguments: dict[str, Any]) -> str:
    return encrypt_secret(json.dumps(arguments, ensure_ascii=False, default=str))


def _claim_agent_session(
    db: Session,
    session: AgentSession,
    *,
    allow_approval_resume: bool = False,
) -> None:
    disallowed = ["running"]
    if not allow_approval_resume:
        disallowed.append("awaiting_approval")
    result = db.execute(
        update(AgentSession)
        .where(
            AgentSession.id == session.id,
            AgentSession.status.notin_(disallowed),
        )
        .values(
            status="running",
            updated_at=utc_now(),
        )
        .execution_options(synchronize_session=False)
    )
    db.commit()
    if result.rowcount != 1:
        raise RuntimeError("会话正在执行或等待审批，请稍后再试")
    db.refresh(session)


def _claim_approval_decision(
    db: Session,
    approval: AgentApproval,
    *,
    status: str,
    reason: str,
) -> None:
    result = db.execute(
        update(AgentApproval)
        .where(
            AgentApproval.id == approval.id,
            AgentApproval.status == "pending",
        )
        .values(
            status=status,
            reason=reason,
            resolved_at=utc_now(),
        )
        .execution_options(synchronize_session=False)
    )
    db.commit()
    if result.rowcount != 1:
        raise RuntimeError("该操作已经处理")
    db.refresh(approval)


async def run_agent_turn(
    session_id: str,
    access_token: str,
    user_content: str | None = None,
    space_id: str = "default",
    attachments: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    from .database import session_for_space

    db = session_for_space(space_id)
    claimed = False
    message_persisted = False
    try:
        session = db.get(AgentSession, session_id)
        if session is None:
            raise LookupError("会话不存在")
        clear_agent_session_cancellation(session.id)
        if session.status == "awaiting_approval":
            raise RuntimeError("会话正在等待人工审批")
        if session.status == "running":
            raise RuntimeError("会话正在执行，请稍后再发送")
        _claim_agent_session(db, session)
        claimed = True
        if user_content or attachments:
            if session.title in {"新会话", "新报文抽取会话"}:
                title_seed = (
                    " ".join(user_content.split())
                    if user_content
                    else f"附件：{attachments[0].get('filename', '')}"
                )
                session.title = title_seed[:50]
            db.add(
                AgentMessage(
                    session_id=session.id,
                    role="user",
                    content=user_content or "",
                    attachments=attachments or [],
                )
            )
            session.updated_at = utc_now()
            db.commit()
            message_persisted = True
        requires_dataset_clarification = _requires_dataset_clarification(
            db,
            user_content or "",
            attachments,
            session.agent_key,
        )
        return await _run_model_loop(
            db,
            session,
            access_token,
            space_id,
            requires_dataset_clarification=requires_dataset_clarification,
        )
    except Exception as error:
        db.rollback()
        current = db.get(AgentSession, session_id)
        if claimed and current is not None and current.status == "running":
            current.status = "failed"
            db.commit()
        if message_persisted:
            setattr(error, "attachments_persisted", True)
        raise
    finally:
        db.close()


async def resume_after_approval(
    session_id: str,
    access_token: str,
    space_id: str = "default",
) -> dict[str, Any]:
    from .database import session_for_space

    db = session_for_space(space_id)
    claimed = False
    try:
        session = db.get(AgentSession, session_id)
        if session is None:
            raise LookupError("会话不存在")
        clear_agent_session_cancellation(session.id)
        pending = db.scalar(
            select(AgentApproval.id).where(
                AgentApproval.session_id == session_id,
                AgentApproval.status == "pending",
            )
        )
        if pending:
            return get_session_detail(db, session_id)
        _claim_agent_session(
            db,
            session,
            allow_approval_resume=True,
        )
        claimed = True
        return await _run_model_loop(db, session, access_token, space_id)
    except Exception:
        db.rollback()
        session = db.get(AgentSession, session_id)
        if claimed and session is not None and session.status == "running":
            session.status = "failed"
            db.commit()
        raise
    finally:
        db.close()


async def _run_model_loop(
    db: Session,
    session: AgentSession,
    access_token: str,
    space_id: str = "default",
    requires_dataset_clarification: bool = False,
) -> dict[str, Any]:
    history = _history_messages(db, session.id)
    messages = [
        {"role": "system", "content": _system_prompt(db, session.id)},
        *history,
    ]
    if requires_dataset_clarification:
        _add_system_instruction(
            messages,
            (
                "本轮用户上传了附件，但没有明确指出目标数据集。"
                "必须先调用 list_datasets 获取可用数据集，并向用户询问要写入哪一个；"
                "在用户明确选择前不得调用 ingest_local_file 或 ingest_text。"
            ),
        )
    try:
        async with _mcp_session(
            space_id,
            session.graph_id,
            session.id,
            session.owner_id,
            access_token,
        ) as mcp:
            tools = await _model_tools(mcp, session.tool_profile)
            empty_response_retried = False
            for _round in range(AGENT_MAX_TOOL_ROUNDS):
                _raise_if_agent_session_cancelled(session.id)
                payload = {
                    "model": "",
                    "model_id": "",
                    "messages": messages,
                    "tools": tools,
                    "tool_choice": "auto",
                    "temperature": 0.2,
                    "max_tokens": AGENT_MAX_OUTPUT_TOKENS,
                }
                response = await post_chat_completion(access_token, payload)
                _raise_if_agent_session_cancelled(session.id)
                choice = (response.get("choices") or [{}])[0]
                if choice.get("finish_reason") == "length":
                    raise RuntimeError(
                        "模型回复达到输出上限，未能完整生成；"
                        "请使用流式接口或让 Agent 分步骤回答后重试。"
                    )
                assistant = choice.get("message") or {}
                content = assistant.get("content") or ""
                reasoning_content: str | None = None
                if "reasoning_content" in assistant:
                    raw_reasoning = assistant.get("reasoning_content")
                    if isinstance(raw_reasoning, str):
                        reasoning_content = raw_reasoning
                elif "reasoning" in assistant:
                    raw_reasoning = assistant.get("reasoning")
                    if isinstance(raw_reasoning, str):
                        reasoning_content = raw_reasoning
                raw_tool_calls = _normalize_tool_calls(
                    assistant.get("tool_calls") or []
                )
                tool_calls = _sanitized_tool_calls(raw_tool_calls)
                if not content.strip() and not tool_calls:
                    if not empty_response_retried:
                        empty_response_retried = True
                        _add_system_instruction(
                            messages,
                            (
                                "上一条模型回复为空。不要再次要求用户回复确认；"
                                "如果用户已选择存储位置且附件仍在上下文，立即调用所需工具。"
                                "如无法继续，必须明确说明原因，不得静默结束。"
                            ),
                        )
                        continue
                    content = (
                        "Agent 未返回有效内容，本次没有执行任何写入。"
                        "请重新发送“继续执行”，我会直接发起下一步操作。"
                    )
                assistant_message = AgentMessage(
                    session_id=session.id,
                    role="assistant",
                    content=content,
                    reasoning_content=reasoning_content,
                    tool_calls=tool_calls,
                )
                db.add(assistant_message)
                session.updated_at = utc_now()
                db.commit()
                messages.append(
                    {
                        "role": "assistant",
                        "content": content,
                        **(
                            {"reasoning_content": reasoning_content}
                            if reasoning_content is not None
                            else {}
                        ),
                        **({"tool_calls": tool_calls} if tool_calls else {}),
                    }
                )

                if not tool_calls:
                    session.status = "idle"
                    db.commit()
                    return get_session_detail(db, session.id)

                approvals = []
                for call in raw_tool_calls:
                    function = call.get("function") or {}
                    name = str(function.get("name", ""))
                    raw_arguments = function.get("arguments") or "{}"
                    try:
                        arguments = (
                            json.loads(raw_arguments)
                            if isinstance(raw_arguments, str)
                            else raw_arguments
                        )
                    except json.JSONDecodeError:
                        arguments = {"raw": raw_arguments}
                    try:
                        await _authorize_tool_call(access_token, name)
                    except Exception as error:
                        content_text = json.dumps(
                            {"error": business_error_message(error)},
                            ensure_ascii=False,
                        )
                        db.add(
                            AgentMessage(
                                session_id=session.id,
                                role="tool",
                                name=name,
                                tool_call_id=str(call.get("id", "")),
                                content=content_text,
                            )
                        )
                        messages.append(
                            {
                                "role": "tool",
                                "name": name,
                                "tool_call_id": str(call.get("id", "")),
                                "content": content_text,
                            }
                        )
                        continue
                    if requires_dataset_clarification and name in {
                        "ingest_local_file",
                        "ingest_text",
                    }:
                        content_text = json.dumps(
                            {
                                "error": (
                                    "用户尚未指定目标数据集。请先向用户说明可选数据集，"
                                    "得到明确选择后再入库。"
                                )
                            },
                            ensure_ascii=False,
                        )
                        db.add(
                            AgentMessage(
                                session_id=session.id,
                                role="tool",
                                name=name,
                                tool_call_id=str(call.get("id", "")),
                                content=content_text,
                            )
                        )
                        messages.append(
                            {
                                "role": "tool",
                                "name": name,
                                "tool_call_id": str(call.get("id", "")),
                                "content": content_text,
                            }
                        )
                        continue
                    try:
                        _enforce_report_attachment_manifest(
                            db,
                            session.id,
                            name,
                            arguments,
                        )
                    except ValueError as error:
                        content_text = json.dumps(
                            {"error": business_error_message(error)},
                            ensure_ascii=False,
                        )
                        db.add(
                            AgentMessage(
                                session_id=session.id,
                                role="tool",
                                name=name,
                                tool_call_id=str(call.get("id", "")),
                                content=content_text,
                            )
                        )
                        messages.append(
                            {
                                "role": "tool",
                                "name": name,
                                "tool_call_id": str(call.get("id", "")),
                                "content": content_text,
                            }
                        )
                        continue
                    if name in WRITE_TOOLS:
                        execution_arguments = _redact_tool_arguments(arguments)
                        approval = AgentApproval(
                            session_id=session.id,
                            message_id=assistant_message.id,
                            tool_call_id=str(call.get("id", "")),
                            tool_name=name,
                            arguments=execution_arguments,
                            arguments_encrypted=_encrypted_tool_arguments(arguments),
                            status="pending",
                            reason="写入数据库属于需要人工确认的操作",
                        )
                        db.add(approval)
                        approvals.append(approval)
                        continue
                    try:
                        tool_result = await _execute_tool(
                            db,
                            session.id,
                            mcp,
                            name,
                            arguments,
                        )
                        content_text = json.dumps(
                            tool_result,
                            ensure_ascii=False,
                            default=str,
                        )
                    except Exception as error:
                        content_text = json.dumps(
                            {"error": business_error_message(error)},
                            ensure_ascii=False,
                        )
                    tool_message = AgentMessage(
                        session_id=session.id,
                        role="tool",
                        name=name,
                        tool_call_id=str(call.get("id", "")),
                        content=content_text,
                    )
                    db.add(tool_message)
                    messages.append(
                        {
                            "role": "tool",
                            "name": name,
                            "tool_call_id": str(call.get("id", "")),
                            "content": content_text,
                        }
                    )
                db.commit()
                if approvals:
                    session.status = "awaiting_approval"
                    db.commit()
                    return get_session_detail(db, session.id)

            raise RuntimeError("Agent 超过最大工具调用轮次")
    except Exception as error:
        db.rollback()
        session = db.get(AgentSession, session.id)
        if session:
            session.status = "failed"
        db.add(
            AgentMessage(
                session_id=session.id,
                role="assistant",
                content=f"执行失败：{business_error_message(error)}",
            )
        )
        db.commit()
        return get_session_detail(db, session.id)


async def _stream_model_loop(
    db: Session,
    session: AgentSession,
    access_token: str,
    space_id: str = "default",
    requires_dataset_clarification: bool = False,
) -> AsyncIterator[dict[str, Any]]:
    history = _history_messages(db, session.id)
    messages = [
        {"role": "system", "content": _system_prompt(db, session.id)},
        *history,
    ]
    if requires_dataset_clarification:
        _add_system_instruction(
            messages,
            (
                "本轮用户上传了附件，但没有明确指出目标数据集。"
                "必须先调用 list_datasets 获取可用数据集，并向用户询问要写入哪一个；"
                "在用户明确选择前不得调用 ingest_local_file 或 ingest_text。"
            ),
        )
    try:
        async with _mcp_session(
            space_id,
            session.graph_id,
            session.id,
            session.owner_id,
            access_token,
        ) as mcp:
            tools = await _model_tools(mcp, session.tool_profile)
            empty_response_retried = False
            for round_index in range(AGENT_MAX_TOOL_ROUNDS):
                _raise_if_agent_session_cancelled(session.id)
                payload = {
                    "model": "",
                    "model_id": "",
                    "messages": messages,
                    "tools": tools,
                    "tool_choice": "auto",
                    "temperature": 0.2,
                    "max_tokens": AGENT_MAX_OUTPUT_TOKENS,
                }
                yield {"type": "assistant_start", "round": round_index}
                content_parts: list[str] = []
                reasoning_parts: list[str] = []
                reasoning_fields_seen = False
                conversation_messages = list(messages)
                raw_tool_calls: list[dict[str, Any]] = []
                tool_calls: list[dict[str, Any]] = []
                for continuation_index in range(
                    AGENT_MAX_OUTPUT_CONTINUATIONS + 1
                ):
                    completed_response: dict[str, Any] | None = None
                    request_payload = {
                        **payload,
                        "messages": conversation_messages,
                    }
                    async for model_event in stream_chat_completion(
                        access_token,
                        request_payload,
                    ):
                        if model_event.get("type") in {
                            "content_delta",
                            "reasoning_delta",
                        }:
                            yield {**model_event, "round": round_index}
                        elif model_event.get("type") == "completed":
                            response = model_event.get("response")
                            if isinstance(response, dict):
                                completed_response = response
                    if completed_response is None:
                        raise RuntimeError("模型流没有返回完整响应")

                    choice = (completed_response.get("choices") or [{}])[0]
                    assistant = choice.get("message") or {}
                    content_parts.append(str(assistant.get("content") or ""))
                    if "reasoning_content" in assistant:
                        reasoning_fields_seen = True
                        response_reasoning = assistant.get("reasoning_content")
                        if isinstance(response_reasoning, str) and response_reasoning:
                            reasoning_parts.append(response_reasoning)
                    elif "reasoning" in assistant:
                        reasoning_fields_seen = True
                        response_reasoning = assistant.get("reasoning")
                        if isinstance(response_reasoning, str) and response_reasoning:
                            reasoning_parts.append(response_reasoning)
                    raw_tool_calls = _normalize_tool_calls(
                        assistant.get("tool_calls") or []
                    )
                    tool_calls = _sanitized_tool_calls(raw_tool_calls)
                    _raise_if_agent_session_cancelled(session.id)
                    finish_reason = str(choice.get("finish_reason") or "")
                    if finish_reason != "length":
                        break
                    if tool_calls:
                        raise RuntimeError(
                            "模型工具调用参数超过输出上限，本轮已中止；"
                            "请让 Agent 拆分任务后重试。"
                        )
                    if continuation_index >= AGENT_MAX_OUTPUT_CONTINUATIONS:
                        raise RuntimeError(
                            "模型回复达到输出上限，未能完整生成；"
                            "请让 Agent 分步骤回答后重试。"
                        )
                    conversation_messages = [
                        *conversation_messages,
                        {
                            "role": "assistant",
                            "content": "".join(content_parts),
                            **(
                                {"reasoning_content": "".join(reasoning_parts)}
                                if reasoning_fields_seen
                                else {}
                            ),
                        },
                        {
                            "role": "user",
                            "content": (
                                "上一条回复因长度上限被截断。请紧接断点继续输出，"
                                "不要重复已输出内容，也不要重新开头总结。"
                            ),
                        },
                    ]
                content = "".join(content_parts)
                reasoning_content = (
                    "".join(reasoning_parts)
                    if reasoning_fields_seen
                    else None
                )
                if not content.strip() and not tool_calls:
                    if not empty_response_retried:
                        empty_response_retried = True
                        _add_system_instruction(
                            messages,
                            (
                                "上一条模型回复为空。不要再次要求用户回复确认；"
                                "如果用户已选择存储位置且附件仍在上下文，立即调用所需工具。"
                                "如无法继续，必须明确说明原因，不得静默结束。"
                            ),
                        )
                        continue
                    content = (
                        "Agent 未返回有效内容，本次没有执行任何写入。"
                        "请重新发送“继续执行”，我会直接发起下一步操作。"
                    )
                assistant_message = AgentMessage(
                    session_id=session.id,
                    role="assistant",
                    content=content,
                    reasoning_content=reasoning_content,
                    tool_calls=tool_calls,
                )
                db.add(assistant_message)
                session.updated_at = utc_now()
                db.commit()
                yield {
                    "type": "assistant_message",
                    "round": round_index,
                    "message": {
                        "id": assistant_message.id,
                        "role": "assistant",
                        "content": content,
                        "tool_calls": tool_calls,
                    },
                }
                messages.append(
                    {
                        "role": "assistant",
                        "content": content,
                        **(
                            {"reasoning_content": reasoning_content}
                            if reasoning_content is not None
                            else {}
                        ),
                        **({"tool_calls": tool_calls} if tool_calls else {}),
                    }
                )

                if not tool_calls:
                    session.status = "idle"
                    db.commit()
                    yield {"type": "status", "status": "idle"}
                    yield {
                        "type": "done",
                        "session": get_session_detail(db, session.id),
                    }
                    return

                approvals = []
                for call in raw_tool_calls:
                    function = call.get("function") or {}
                    name = str(function.get("name", ""))
                    raw_arguments = function.get("arguments") or "{}"
                    try:
                        arguments = (
                            json.loads(raw_arguments)
                            if isinstance(raw_arguments, str)
                            else raw_arguments
                        )
                    except json.JSONDecodeError:
                        arguments = {"raw": raw_arguments}
                    try:
                        await _authorize_tool_call(access_token, name)
                    except Exception as error:
                        content_text = json.dumps(
                            {"error": business_error_message(error)},
                            ensure_ascii=False,
                        )
                        db.add(
                            AgentMessage(
                                session_id=session.id,
                                role="tool",
                                name=name,
                                tool_call_id=str(call.get("id", "")),
                                content=content_text,
                            )
                        )
                        messages.append(
                            {
                                "role": "tool",
                                "name": name,
                                "tool_call_id": str(call.get("id", "")),
                                "content": content_text,
                            }
                        )
                        yield {
                            "type": "tool_result",
                            "name": name,
                            "result": {"error": content_text},
                        }
                        continue
                    if requires_dataset_clarification and name in {
                        "ingest_local_file",
                        "ingest_text",
                    }:
                        content_text = json.dumps(
                            {
                                "error": (
                                    "用户尚未指定目标数据集。请先向用户说明可选数据集，"
                                    "得到明确选择后再入库。"
                                )
                            },
                            ensure_ascii=False,
                        )
                        db.add(
                            AgentMessage(
                                session_id=session.id,
                                role="tool",
                                name=name,
                                tool_call_id=str(call.get("id", "")),
                                content=content_text,
                            )
                        )
                        messages.append(
                            {
                                "role": "tool",
                                "name": name,
                                "tool_call_id": str(call.get("id", "")),
                                "content": content_text,
                            }
                        )
                        yield {
                            "type": "tool_result",
                            "name": name,
                            "result": {"error": content_text},
                        }
                        continue
                    try:
                        _enforce_report_attachment_manifest(
                            db,
                            session.id,
                            name,
                            arguments,
                        )
                    except ValueError as error:
                        content_text = json.dumps(
                            {"error": business_error_message(error)},
                            ensure_ascii=False,
                        )
                        db.add(
                            AgentMessage(
                                session_id=session.id,
                                role="tool",
                                name=name,
                                tool_call_id=str(call.get("id", "")),
                                content=content_text,
                            )
                        )
                        messages.append(
                            {
                                "role": "tool",
                                "name": name,
                                "tool_call_id": str(call.get("id", "")),
                                "content": content_text,
                            }
                        )
                        yield {
                            "type": "tool_result",
                            "name": name,
                            "result": {"error": content_text},
                        }
                        continue
                    if name in WRITE_TOOLS:
                        execution_arguments = _redact_tool_arguments(arguments)
                        approval = AgentApproval(
                            session_id=session.id,
                            message_id=assistant_message.id,
                            tool_call_id=str(call.get("id", "")),
                            tool_name=name,
                            arguments=execution_arguments,
                            arguments_encrypted=_encrypted_tool_arguments(arguments),
                            status="pending",
                            reason="写入数据库属于需要人工确认的操作",
                        )
                        db.add(approval)
                        approvals.append(approval)
                        continue

                    yield {
                        "type": "tool_start",
                        "name": name,
                        "arguments": arguments,
                    }
                    try:
                        tool_result = await _execute_tool(
                            db,
                            session.id,
                            mcp,
                            name,
                            arguments,
                        )
                        bounded_result = _bounded_tool_result(name, tool_result)
                        content_text = json.dumps(
                            bounded_result,
                            ensure_ascii=False,
                            default=str,
                        )
                        yield {
                            "type": "tool_result",
                            "name": name,
                            "result": bounded_result,
                        }
                    except Exception as error:
                        content_text = json.dumps(
                            {"error": business_error_message(error)},
                            ensure_ascii=False,
                        )
                        yield {
                            "type": "tool_result",
                            "name": name,
                            "result": {"error": content_text},
                        }
                    db.add(
                        AgentMessage(
                            session_id=session.id,
                            role="tool",
                            name=name,
                            tool_call_id=str(call.get("id", "")),
                            content=content_text,
                        )
                    )
                    messages.append(
                        {
                            "role": "tool",
                            "name": name,
                            "tool_call_id": str(call.get("id", "")),
                            "content": content_text,
                        }
                    )
                db.commit()
                if approvals:
                    session.status = "awaiting_approval"
                    db.commit()
                    yield {
                        "type": "approvals_created",
                        "approvals": [
                            {
                                "id": approval.id,
                                "tool_name": approval.tool_name,
                                "arguments": _redact_tool_arguments(approval.arguments),
                            }
                            for approval in approvals
                        ],
                    }
                    yield {"type": "status", "status": "awaiting_approval"}
                    yield {
                        "type": "done",
                        "session": get_session_detail(db, session.id),
                    }
                    return

            raise RuntimeError("Agent 超过最大工具调用轮次")
    except Exception as error:
        db.rollback()
        session = db.get(AgentSession, session.id)
        if session:
            session.status = "failed"
        error_text = f"执行失败：{business_error_message(error)}"
        db.add(
            AgentMessage(
                session_id=session.id,
                role="assistant",
                content=error_text,
            )
        )
        db.commit()
        yield {
            "type": "error",
            "message": error_text,
            "session": get_session_detail(db, session.id),
        }


async def stream_agent_turn(
    session_id: str,
    access_token: str,
    user_content: str | None = None,
    space_id: str = "default",
    attachments: list[dict[str, Any]] | None = None,
) -> AsyncIterator[dict[str, Any]]:
    from .database import session_for_space

    db = session_for_space(space_id)
    session = db.get(AgentSession, session_id)
    claimed = False
    try:
        if session is None:
            raise LookupError("会话不存在")
        if session.status == "awaiting_approval":
            raise RuntimeError("会话正在等待人工审批")
        if session.status == "running":
            raise RuntimeError("会话正在执行，请稍后再发送")
        _claim_agent_session(db, session)
        claimed = True
        if user_content or attachments:
            if session.title in {"新会话", "新报文抽取会话"}:
                title_seed = (
                    " ".join(user_content.split())
                    if user_content
                    else f"附件：{attachments[0].get('filename', '')}"
                )
                session.title = title_seed[:50]
            message = AgentMessage(
                session_id=session.id,
                role="user",
                content=user_content
                or (
                    (
                        f"已附加文件：{attachments[0].get('filename', '')}"
                        if len(attachments) == 1
                        else f"已附加 {len(attachments)} 个文件"
                    )
                    if attachments
                    else ""
                ),
                attachments=attachments or [],
            )
            db.add(message)
            session.updated_at = utc_now()
            db.commit()
            yield {
                "type": "user_message",
                "message_id": message.id,
                "session": get_session_detail(db, session.id),
            }
        requires_dataset_clarification = _requires_dataset_clarification(
            db,
            user_content or "",
            attachments,
            session.agent_key,
        )
        yield {"type": "status", "status": "running"}
        async for event in _stream_model_loop(
            db,
            session,
            access_token,
            space_id,
            requires_dataset_clarification=requires_dataset_clarification,
        ):
            yield event
    except Exception as error:
        db.rollback()
        session = db.get(AgentSession, session_id)
        if claimed and session and session.status == "running":
            session.status = "failed"
            db.add(
                AgentMessage(
                    session_id=session.id,
                    role="assistant",
                    content=f"执行失败：{business_error_message(error)}",
                )
            )
            db.commit()
        yield {
            "type": "error",
            "message": str(error),
            "session": get_session_detail(db, session_id) if session else None,
        }
    finally:
        db.close()


async def stream_approval_decision(
    session_id: str,
    approval_id: str,
    access_token: str,
    space_id: str,
    approve: bool,
    reason: str = "",
    owner_id: str = "",
) -> AsyncIterator[dict[str, Any]]:
    from .database import session_for_space

    db = session_for_space(space_id)
    session = db.get(AgentSession, session_id)
    approval = db.get(AgentApproval, approval_id)
    approval_claimed = False
    session_claimed = False
    try:
        if session is None or (owner_id and session.owner_id != owner_id):
            raise LookupError("会话不存在")
        if approval is None or approval.session_id != session.id:
            raise LookupError("审批记录不存在")
        if approval.status != "pending":
            raise RuntimeError("该操作已经处理")
        if approve:
            await _authorize_tool_call(access_token, approval.tool_name)

        next_status = "approved" if approve else "rejected"
        claim_reason = reason if approve else reason or "用户拒绝执行"
        _claim_approval_decision(
            db,
            approval,
            status=next_status,
            reason=claim_reason,
        )
        approval_claimed = True
        yield {
            "type": "approval_resolved",
            "approval_id": approval.id,
            "status": next_status,
        }

        if approve:
            yield {
                "type": "tool_start",
                "name": approval.tool_name,
                "arguments": _redact_tool_arguments(approval.arguments),
            }
            try:
                async with _mcp_session(
                    space_id,
                    session.graph_id,
                    session_id,
                    session.owner_id,
                    access_token,
                ) as mcp:
                    result = await _execute_tool(
                        db,
                        session_id,
                        mcp,
                        approval.tool_name,
                        _approval_execution_arguments(approval),
                    )
                approval.result = result
                content = json.dumps(result, ensure_ascii=False, default=str)
                yield {
                    "type": "tool_result",
                    "name": approval.tool_name,
                    "result": _bounded_tool_result(approval.tool_name, result),
                }
            except Exception as error:
                content = json.dumps(
                    {"error": business_error_message(error)},
                    ensure_ascii=False,
                )
                approval.result = {"error": content}
                yield {
                    "type": "tool_result",
                    "name": approval.tool_name,
                    "result": {"error": content},
                }
            db.add(
                AgentMessage(
                    session_id=session_id,
                    role="tool",
                    name=approval.tool_name,
                    tool_call_id=approval.tool_call_id,
                    content=content,
                )
            )
        else:
            result = {"error": "用户拒绝执行该写入工具"}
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

        pending = db.scalar(
            select(AgentApproval.id).where(
                AgentApproval.session_id == session_id,
                AgentApproval.status == "pending",
            )
        )
        if pending:
            session.status = "awaiting_approval"
            db.commit()
            yield {"type": "status", "status": "awaiting_approval"}
            yield {
                "type": "done",
                "session": get_session_detail(db, session_id),
            }
            return

        _claim_agent_session(
            db,
            session,
            allow_approval_resume=True,
        )
        session_claimed = True
        yield {"type": "status", "status": "running"}
        async for event in _stream_model_loop(
            db,
            session,
            access_token,
            space_id,
        ):
            yield event
    except Exception as error:
        db.rollback()
        session = db.get(AgentSession, session_id)
        should_fail_session = (approval_claimed and not session_claimed) or (
            session_claimed and session is not None and session.status == "running"
        )
        if session and should_fail_session:
            session.status = "failed"
            db.add(
                AgentMessage(
                    session_id=session.id,
                    role="assistant",
                    content=f"审批恢复失败：{business_error_message(error)}",
                )
            )
            db.commit()
        yield {
            "type": "error",
            "message": str(error),
            "session": get_session_detail(db, session_id) if session else None,
        }
    finally:
        db.close()


def get_session_detail(db: Session, session_id: str) -> dict[str, Any]:
    db.expire_all()
    session = db.scalar(
        select(AgentSession)
        .where(AgentSession.id == session_id)
        .options(
            selectinload(AgentSession.messages),
            selectinload(AgentSession.approvals),
            selectinload(AgentSession.memories),
        )
    )
    if session is None:
        raise LookupError("会话不存在")
    messages = sorted(
        session.messages,
        key=lambda message: (
            message.created_at.isoformat() if message.created_at else "",
            str(message.id or ""),
        ),
    )
    approvals = sorted(
        session.approvals,
        key=lambda approval: (
            approval.created_at.isoformat() if approval.created_at else "",
            str(approval.id or ""),
        ),
    )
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
        "messages": [
            {
                "id": message.id,
                "role": message.role,
                "content": message.content,
                "attachments": message.attachments or [],
                "tool_calls": _sanitized_tool_calls(message.tool_calls),
                "tool_call_id": message.tool_call_id,
                "name": message.name,
                "created_at": message.created_at.isoformat(),
            }
            for message in messages
        ],
        "approvals": [
            {
                "id": approval.id,
                "session_id": approval.session_id,
                "message_id": approval.message_id,
                "tool_call_id": approval.tool_call_id,
                "tool_name": approval.tool_name,
                "arguments": _redact_tool_arguments(approval.arguments),
                "status": approval.status,
                "reason": approval.reason,
                "result": approval.result,
                "created_at": approval.created_at.isoformat(),
                "resolved_at": (
                    approval.resolved_at.isoformat() if approval.resolved_at else None
                ),
            }
            for approval in approvals
        ],
        "memories": [
            {
                "id": memory.id,
                "memory_key": memory.memory_key,
                "value": memory.value,
                "created_at": memory.created_at.isoformat(),
                "updated_at": memory.updated_at.isoformat(),
            }
            for memory in session.memories
        ],
    }
