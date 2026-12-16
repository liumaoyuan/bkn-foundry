# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
import yaml


AGENT_RULE_FORMAT = "agent-v1"
AGENT_RULE_SCHEMA_VERSION = "1"
AGENT_RULE_MAX_BYTES = max(
    1024,
    int(os.getenv("REPORT_RULE_MAX_BYTES", str(256 * 1024))),
)
AGENT_RULE_MAX_INSTRUCTIONS = max(
    1000,
    int(os.getenv("REPORT_AGENT_RULE_MAX_INSTRUCTIONS", "20000")),
)

AgentRuleCategory = Literal[
    "document",
    "shooting_bulletin",
    "annotated_image",
    "spreadsheet_table",
    "derivation",
]
AgentTableType = Literal["shooting_bulletin", "spreadsheet_table"]


class AgentRuleError(ValueError):
    pass


class AgentRuleDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["1"] = AGENT_RULE_SCHEMA_VERSION
    kind: Literal["agent_rule"] = "agent_rule"
    name: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=2000)
    rule_mode: Literal["agent"] = "agent"
    target_category: AgentRuleCategory = "document"
    table_type: AgentTableType | None = None
    instructions: str = Field(min_length=1, max_length=AGENT_RULE_MAX_INSTRUCTIONS)
    guardrails: list[str] = Field(default_factory=list, max_length=100)

    @field_validator("instructions")
    @classmethod
    def normalize_instructions(cls, value: str) -> str:
        normalized = value.replace("\x00", "").strip()
        if not normalized:
            raise ValueError("instructions 不能为空")
        return normalized

    @field_validator("guardrails")
    @classmethod
    def normalize_guardrails(cls, values: list[str]) -> list[str]:
        normalized = [str(item).strip() for item in values if str(item).strip()]
        if any(len(item) > 1000 for item in normalized):
            raise ValueError("guardrails 单条说明最长 1000 个字符")
        return list(dict.fromkeys(normalized))


@dataclass(frozen=True)
class CompiledAgentRule:
    document: AgentRuleDocument
    normalized_content: str
    checksum: str
    metadata: dict[str, Any]

    @property
    def prompt_content(self) -> str:
        parts = [self.document.instructions]
        if self.document.guardrails:
            parts.append(
                "安全与执行约束：\n"
                + "\n".join(f"- {item}" for item in self.document.guardrails)
            )
        return "\n\n".join(parts)


def parse_agent_rule_document(
    content: bytes | str,
    *,
    file_name: str = "",
) -> tuple[AgentRuleDocument, str]:
    raw = content if isinstance(content, bytes) else content.encode("utf-8")
    if len(raw) > AGENT_RULE_MAX_BYTES:
        raise AgentRuleError("Agent 规则文件过大")
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError as error:
        raise AgentRuleError("Agent 规则文件必须使用 UTF-8 编码") from error
    suffix = Path(file_name).suffix.lower()
    payload: Any = None
    errors: list[str] = []
    if suffix not in {".yaml", ".yml"}:
        try:
            payload = json.loads(text)
        except json.JSONDecodeError as error:
            errors.append(f"JSON：{error}")
    if payload is None:
        try:
            payload = yaml.safe_load(text)
        except yaml.YAMLError as error:
            errors.append(f"YAML：{error}")
    if payload is None:
        raise AgentRuleError("；".join(errors) or "无法解析 Agent 规则文件")
    if not isinstance(payload, dict):
        raise AgentRuleError("Agent 规则根节点必须是对象")
    if not payload.get("name") and file_name:
        payload["name"] = Path(file_name).stem
    try:
        document = AgentRuleDocument.model_validate(payload)
    except ValidationError as error:
        messages = []
        for issue in error.errors():
            path = ".".join(str(item) for item in issue.get("loc", ()))
            messages.append(f"{path}: {issue.get('msg')}")
        raise AgentRuleError("Agent 规则校验失败：" + "；".join(messages)) from error
    normalized = json.dumps(
        document.model_dump(mode="json"),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return document, normalized


def compile_agent_rule(
    content: bytes | str,
    *,
    file_name: str = "",
) -> CompiledAgentRule:
    document, normalized = parse_agent_rule_document(content, file_name=file_name)
    checksum = sha256(normalized.encode("utf-8")).hexdigest()
    metadata = {
        "rule_format": AGENT_RULE_FORMAT,
        "schema_version": document.schema_version,
        "kind": "agent_rule",
        "rule_mode": "agent",
        "application_mode": "model_prompt",
        "no_agent_compatible": False,
        "target_category": document.target_category,
        "table_type": document.table_type or "",
    }
    return CompiledAgentRule(
        document=document,
        normalized_content=normalized,
        checksum=checksum,
        metadata=metadata,
    )


def looks_like_agent_rule(content: bytes | str) -> bool:
    raw = content if isinstance(content, bytes) else content.encode("utf-8")
    try:
        payload = yaml.safe_load(raw.decode("utf-8-sig"))
    except Exception:
        return False
    if not isinstance(payload, dict):
        return False
    return (
        payload.get("kind") == "agent_rule"
        or (
            payload.get("rule_mode") == "agent"
            and "instructions" in payload
        )
    )
