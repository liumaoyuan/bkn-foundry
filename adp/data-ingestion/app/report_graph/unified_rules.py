# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)
import yaml

from .adapter_rules import (
    ADAPTER_RULE_FORMAT,
    AdapterRuleError,
    compile_adapter_rule,
)
from .agent_rules import (
    AGENT_RULE_FORMAT,
    AgentRuleError,
    compile_agent_rule,
)
from .structured_rules import (
    STRUCTURED_RULE_FORMAT,
    StructuredRuleError,
    compile_structured_rule,
    structured_rule_metadata,
)


UNIFIED_RULE_FORMAT = "report-extraction-rule-v2"
UNIFIED_RULE_SCHEMA_VERSION = "2"
UNIFIED_RULE_KIND = "report_extraction_rule"
UNIFIED_RULE_MAX_BYTES = 256 * 1024

UnifiedRuleMode = Literal["agent", "no_agent"]
UnifiedTargetCategory = Literal[
    "document",
    "annotated_image",
    "shooting_bulletin",
    "spreadsheet_table",
]

CATEGORY_FILE_TYPES: dict[str, list[str]] = {
    "document": ["txt", "md", "docx", "pdf", "zip"],
    "annotated_image": ["jpg", "jpeg", "png", "webp", "bmp", "tif", "tiff", "zip"],
    "shooting_bulletin": ["csv", "xlsx", "xlsm", "zip"],
    "spreadsheet_table": ["csv", "xlsx", "xlsm", "zip"],
}

CATEGORY_ADAPTERS: dict[str, str] = {
    "document": "document_text",
    "annotated_image": "annotated_image",
    "shooting_bulletin": "shooting_bulletin",
    "spreadsheet_table": "spreadsheet_table",
}


class UnifiedRuleError(ValueError):
    pass


class UnifiedAgentExecution(BaseModel):
    model_config = ConfigDict(extra="forbid")

    instructions: str = Field(min_length=1, max_length=20000)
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


class UnifiedRuleDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["2"] = UNIFIED_RULE_SCHEMA_VERSION
    kind: Literal["report_extraction_rule"] = UNIFIED_RULE_KIND
    name: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=2000)
    rule_mode: UnifiedRuleMode
    target_category: UnifiedTargetCategory
    table_type: Literal["shooting_bulletin", "spreadsheet_table"] | None = None
    agent: UnifiedAgentExecution | None = None
    no_agent: dict[str, Any] | None = None

    @model_validator(mode="after")
    def validate_mode_and_category(self):
        expected_table_type = (
            self.target_category
            if self.target_category in {"shooting_bulletin", "spreadsheet_table"}
            else None
        )
        if self.table_type and self.table_type != expected_table_type:
            raise ValueError("table_type 必须与 target_category 保持一致")
        if expected_table_type and self.table_type is None:
            self.table_type = expected_table_type
        if self.rule_mode == "agent":
            if self.agent is None:
                raise ValueError("Agent 规则必须填写 agent 执行块")
            if self.no_agent is not None:
                raise ValueError("Agent 规则不能填写 no_agent 执行块")
        else:
            if self.no_agent is None:
                raise ValueError("无 Agent 规则必须填写 no_agent 执行块")
            if self.agent is not None:
                raise ValueError("无 Agent 规则不能填写 agent 执行块")
            if not isinstance(self.no_agent, dict):
                raise ValueError("no_agent 必须是对象")
        return self


@dataclass(frozen=True)
class CompiledUnifiedRule:
    document: UnifiedRuleDocument
    normalized_unified_content: str
    internal_content: str
    internal_format: str
    checksum: str
    metadata: dict[str, Any]


def normalize_target_category(value: str | None, *, allow_empty: bool = False) -> str:
    normalized = str(value or "").strip().lower().replace("-", "_")
    if not normalized and allow_empty:
        return ""
    if normalized not in CATEGORY_FILE_TYPES:
        raise ValueError(
            "规则目标类型必须是 document、annotated_image、"
            "shooting_bulletin 或 spreadsheet_table"
        )
    return normalized


def _validation_message(error: ValidationError) -> str:
    messages: list[str] = []
    for issue in error.errors():
        path = ".".join(str(item) for item in issue.get("loc", ()))
        message = str(issue.get("msg") or "字段无效")
        messages.append(f"{path}: {message}" if path else message)
    return "；".join(messages)


def looks_like_unified_rule(content: bytes | str) -> bool:
    raw = content if isinstance(content, bytes) else content.encode("utf-8")
    try:
        payload = yaml.safe_load(raw.decode("utf-8-sig"))
    except Exception:
        return False
    return isinstance(payload, dict) and (
        payload.get("kind") == UNIFIED_RULE_KIND
        or (
            str(payload.get("schema_version") or "") == UNIFIED_RULE_SCHEMA_VERSION
            and "rule_mode" in payload
            and "target_category" in payload
        )
    )


def parse_unified_rule_document(
    content: bytes | str,
    *,
    file_name: str = "",
) -> tuple[UnifiedRuleDocument, str]:
    raw = content if isinstance(content, bytes) else content.encode("utf-8")
    if len(raw) > UNIFIED_RULE_MAX_BYTES:
        raise UnifiedRuleError("统一规则文件过大")
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError as error:
        raise UnifiedRuleError("规则文件必须使用 UTF-8 编码") from error
    try:
        payload = yaml.safe_load(text)
    except yaml.YAMLError as error:
        raise UnifiedRuleError(f"无法解析 YAML/JSON：{error}") from error
    if not isinstance(payload, dict):
        raise UnifiedRuleError("规则文件顶层必须是对象")
    if not payload.get("name") and file_name:
        payload["name"] = Path(file_name).stem
    try:
        document = UnifiedRuleDocument.model_validate(payload)
    except ValidationError as error:
        raise UnifiedRuleError("统一规则校验失败：" + _validation_message(error)) from error
    normalized = json.dumps(
        document.model_dump(mode="json"),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return document, normalized


def _compile_agent_execution(
    document: UnifiedRuleDocument,
) -> tuple[str, str, dict[str, Any]]:
    execution = document.agent
    if execution is None:
        raise UnifiedRuleError("Agent 规则缺少 agent 执行块")
    payload = {
        "schema_version": "1",
        "kind": "agent_rule",
        "name": document.name,
        "description": document.description,
        "rule_mode": "agent",
        "target_category": document.target_category,
        "table_type": document.table_type,
        "instructions": execution.instructions,
        "guardrails": execution.guardrails,
    }
    try:
        compiled = compile_agent_rule(
            json.dumps(payload, ensure_ascii=False),
            file_name="unified-agent-rule.json",
        )
    except AgentRuleError as error:
        raise UnifiedRuleError(str(error)) from error
    return (
        compiled.normalized_content,
        AGENT_RULE_FORMAT,
        {
            **compiled.metadata,
            "source_template_format": UNIFIED_RULE_FORMAT,
        },
    )


def _compile_no_agent_execution(
    document: UnifiedRuleDocument,
) -> tuple[str, str, dict[str, Any]]:
    raw = dict(document.no_agent or {})
    category = document.target_category
    if category == "document":
        allowed = {
            "application_mode",
            "exclusion_patterns",
            "entity_rules",
            "relation_rules",
            "event_rules",
        }
        unknown = sorted(set(raw) - allowed)
        if unknown:
            raise UnifiedRuleError(
                "普通文档 no_agent 配置包含未知字段：" + "、".join(unknown)
            )
        payload = {
            "schema_version": "1",
            "name": document.name,
            "description": document.description,
            "rule_mode": "no_agent",
            **raw,
        }
        try:
            compiled = compile_structured_rule(
                json.dumps(payload, ensure_ascii=False),
                file_name="unified-structured-rule.json",
            )
        except StructuredRuleError as error:
            raise UnifiedRuleError(str(error)) from error
        return (
            compiled.canonical_content,
            STRUCTURED_RULE_FORMAT,
            {
                **structured_rule_metadata(compiled),
                "rule_mode": "no_agent",
                "rule_modes": ["no_agent"],
                "agent_compatible": False,
                "no_agent_compatible": True,
                "application_mode": compiled.application_mode,
                "target_category": category,
                "applicable_file_types": list(CATEGORY_FILE_TYPES[category]),
                "source_template_format": UNIFIED_RULE_FORMAT,
            },
        )

    adapter = str(raw.get("adapter") or category).strip()
    if adapter != category:
        raise UnifiedRuleError(
            f"no_agent.adapter 必须为 {category}，与 target_category 保持一致"
        )
    payload = {
        **raw,
        "schema_version": "1",
        "kind": "adapter_rule",
        "name": document.name,
        "description": document.description,
        "rule_mode": "no_agent",
        "adapter": category,
    }
    try:
        compiled = compile_adapter_rule(
            json.dumps(payload, ensure_ascii=False),
            file_name="unified-adapter-rule.json",
        )
    except AdapterRuleError as error:
        raise UnifiedRuleError(str(error)) from error
    return (
        compiled.normalized_content,
        ADAPTER_RULE_FORMAT,
        {
            **compiled.metadata,
            "target_category": category,
            "source_template_format": UNIFIED_RULE_FORMAT,
        },
    )


def compile_unified_rule(
    content: bytes | str,
    *,
    file_name: str = "",
) -> CompiledUnifiedRule:
    document, normalized_unified = parse_unified_rule_document(
        content,
        file_name=file_name,
    )
    if document.rule_mode == "agent":
        internal_content, internal_format, metadata = _compile_agent_execution(document)
    else:
        internal_content, internal_format, metadata = _compile_no_agent_execution(document)
    checksum = str(metadata.get("checksum") or "")
    if not checksum:
        from hashlib import sha256

        checksum = sha256(internal_content.encode("utf-8")).hexdigest()
    metadata = {
        **metadata,
        "target_category": document.target_category,
        "table_type": document.table_type or "",
        "applicable_file_types": list(CATEGORY_FILE_TYPES[document.target_category]),
        "rule_mode": document.rule_mode,
        "rule_modes": [document.rule_mode],
        "source_template_format": UNIFIED_RULE_FORMAT,
        "source_template_schema_version": UNIFIED_RULE_SCHEMA_VERSION,
    }
    return CompiledUnifiedRule(
        document=document,
        normalized_unified_content=normalized_unified,
        internal_content=internal_content,
        internal_format=internal_format,
        checksum=checksum,
        metadata=metadata,
    )
