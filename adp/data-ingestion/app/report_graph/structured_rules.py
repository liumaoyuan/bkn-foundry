from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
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

from .lexicon import PREDICATE_ALIASES
from .schemas import CANONICAL_ENTITY_TYPES


STRUCTURED_RULE_FORMAT = "structured-v1"
STRUCTURED_RULE_SCHEMA_VERSION = "1"
MAX_RULE_FILE_BYTES = max(
    1024,
    int(os.getenv("REPORT_RULE_MAX_BYTES", str(256 * 1024))),
)
MAX_TERMS_PER_RULE = max(
    1,
    min(5000, int(os.getenv("REPORT_GRAPH_RULE_MAX_TERMS", "500"))),
)
MAX_PATTERNS_PER_RULE = max(
    1,
    min(500, int(os.getenv("REPORT_GRAPH_RULE_MAX_PATTERNS", "50"))),
)
MAX_PATTERN_LENGTH = max(
    32,
    min(4000, int(os.getenv("REPORT_GRAPH_RULE_MAX_PATTERN_LENGTH", "600"))),
)

STRUCTURED_RULE_EXAMPLE_YAML = """\
# 无 Agent 普通文档结构化规则模板
# 该模板只供无 Agent 模式使用；保存后不会自动生效，需在本次导入中明确选择。
schema_version: "1"
name: 舰艇与港口示例规则
description: 演示实体词、正则、关系和事件规则；上传前请按实际业务修改。
application_mode: extend
rule_mode: no_agent
entity_rules:
  - id: example-ship
    entity_type: Equipment
    canonical: "{value}"
    terms:
      - 临海舰
      - 宁川舰
    confidence: 0.88
  - id: example-port
    entity_type: Facility
    canonical: "{value}"
    patterns:
      - "(?P<value>[\\u4e00-\\u9fff]{2,12}(?:军港|码头|港口))"
    confidence: 0.86
relation_rules:
  - id: example-transit
    predicate: 驶往
    patterns:
      - "(?P<subject>临海舰|宁川舰)(?:驶往|前往)(?P<object>[\\u4e00-\\u9fff]{2,12}(?:军港|码头|港口))"
    subject_types:
      - Equipment
    object_types:
      - Facility
    modality: actual
    confidence: 0.84
event_rules:
  - id: example-transit-event
    event_type: 舰艇机动
    triggers:
      - 驶往
      - 前往
    participant_types:
      - Equipment
    location_types:
      - Facility
    confidence: 0.8
"""

EntityType = Literal[
    "Person",
    "Organization",
    "Country",
    "Location",
    "Facility",
    "Equipment",
]


class StructuredRuleError(ValueError):
    pass


def _validate_regex(value: str, *, field_name: str) -> str:
    pattern = value.strip()
    if not pattern:
        raise ValueError(f"{field_name} 不能为空")
    if len(pattern) > MAX_PATTERN_LENGTH:
        raise ValueError(f"{field_name} 最长 {MAX_PATTERN_LENGTH} 个字符")
    if re.search(r"\((?:[^()]|\([^()]*\))*[+*][^()]*\)[+*{]", pattern):
        raise ValueError(f"{field_name} 包含可能导致灾难性回溯的嵌套量词")
    try:
        re.compile(pattern)
    except re.error as error:
        raise ValueError(f"{field_name} 不是合法正则：{error}") from error
    return pattern


class EntityRuleDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1, max_length=80)
    entity_type: EntityType
    canonical: str = Field(min_length=1, max_length=120)
    terms: list[str] = Field(default_factory=list, max_length=MAX_TERMS_PER_RULE)
    patterns: list[str] = Field(default_factory=list, max_length=MAX_PATTERNS_PER_RULE)
    exclusions: list[str] = Field(
        default_factory=list, max_length=MAX_PATTERNS_PER_RULE
    )
    case_sensitive: bool = False
    confidence: float = Field(default=0.82, ge=0.0, le=1.0)

    @field_validator("terms")
    @classmethod
    def normalize_terms(cls, values: list[str]) -> list[str]:
        normalized = [value.strip() for value in values if value.strip()]
        if any(len(value) > 120 for value in normalized):
            raise ValueError("实体词最长 120 个字符")
        return list(dict.fromkeys(normalized))

    @field_validator("patterns", "exclusions")
    @classmethod
    def validate_patterns(cls, values: list[str], info) -> list[str]:
        return [
            _validate_regex(value, field_name=f"{info.field_name}[{index}]")
            for index, value in enumerate(values)
        ]

    @model_validator(mode="after")
    def require_selector(self):
        if not self.terms and not self.patterns:
            raise ValueError("实体规则必须至少配置 terms 或 patterns")
        return self


class RelationRuleDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1, max_length=80)
    predicate: str = Field(min_length=1, max_length=80)
    patterns: list[str] = Field(min_length=1, max_length=MAX_PATTERNS_PER_RULE)
    subject_types: list[EntityType] = Field(min_length=1)
    object_types: list[EntityType] = Field(min_length=1)
    modality: Literal["actual", "planned", "possible", "reported", "denied"] = "actual"
    source_stance: str = Field(default="own_assessment", max_length=80)
    confidence: float = Field(default=0.8, ge=0.0, le=1.0)

    @field_validator("predicate")
    @classmethod
    def validate_predicate(cls, value: str) -> str:
        normalized = value.strip()
        if normalized not in PREDICATE_ALIASES:
            supported = "、".join(sorted(PREDICATE_ALIASES))
            raise ValueError(f"不受支持的关系谓词；可选值为：{supported}")
        return normalized

    @field_validator("patterns")
    @classmethod
    def validate_patterns(cls, values: list[str]) -> list[str]:
        validated = [
            _validate_regex(value, field_name=f"patterns[{index}]")
            for index, value in enumerate(values)
        ]
        for index, pattern in enumerate(validated):
            try:
                compiled = re.compile(pattern)
            except re.error as error:
                raise ValueError(f"patterns[{index}] 无效：{error}") from error
            groups = compiled.groupindex
            if "subject" not in groups or "object" not in groups:
                raise ValueError(
                    f"patterns[{index}] 必须包含命名分组 (?P<subject>...) 和 (?P<object>...)"
                )
        return validated


class EventRuleDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1, max_length=80)
    event_type: str = Field(min_length=1, max_length=80)
    triggers: list[str] = Field(default_factory=list, max_length=MAX_TERMS_PER_RULE)
    patterns: list[str] = Field(default_factory=list, max_length=MAX_PATTERNS_PER_RULE)
    participant_types: list[EntityType] = Field(default_factory=list)
    location_types: list[EntityType] = Field(default_factory=list)
    confidence: float = Field(default=0.76, ge=0.0, le=1.0)

    @field_validator("triggers")
    @classmethod
    def normalize_triggers(cls, values: list[str]) -> list[str]:
        normalized = [value.strip() for value in values if value.strip()]
        if any(len(value) > 120 for value in normalized):
            raise ValueError("事件触发词最长 120 个字符")
        return list(dict.fromkeys(normalized))

    @field_validator("patterns")
    @classmethod
    def validate_patterns(cls, values: list[str]) -> list[str]:
        return [
            _validate_regex(value, field_name=f"patterns[{index}]")
            for index, value in enumerate(values)
        ]

    @model_validator(mode="after")
    def require_selector(self):
        if not self.triggers and not self.patterns:
            raise ValueError("事件规则必须至少配置 triggers 或 patterns")
        return self


class StructuredRuleDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["1"] = STRUCTURED_RULE_SCHEMA_VERSION
    name: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=2000)
    application_mode: Literal["extend", "replace"] = "extend"
    rule_mode: Literal["agent", "no_agent"] | None = None
    exclusion_patterns: list[str] = Field(
        default_factory=list, max_length=MAX_PATTERNS_PER_RULE
    )
    entity_rules: list[EntityRuleDocument] = Field(default_factory=list, max_length=200)
    relation_rules: list[RelationRuleDocument] = Field(
        default_factory=list, max_length=200
    )
    event_rules: list[EventRuleDocument] = Field(default_factory=list, max_length=200)

    @field_validator("exclusion_patterns")
    @classmethod
    def validate_exclusions(cls, values: list[str]) -> list[str]:
        return [
            _validate_regex(value, field_name=f"exclusion_patterns[{index}]")
            for index, value in enumerate(values)
        ]

    @model_validator(mode="after")
    def validate_rule_set(self):
        if not self.entity_rules and not self.relation_rules and not self.event_rules:
            raise ValueError("规则包至少需要一条实体、关系或事件规则")
        ids = [
            rule.id
            for rule in (
                *self.entity_rules,
                *self.relation_rules,
                *self.event_rules,
            )
        ]
        if len(ids) != len(set(ids)):
            raise ValueError("实体、关系和事件规则 id 必须全局唯一")
        return self


@dataclass(frozen=True)
class CompiledPattern:
    source: str
    regex: re.Pattern[str]


@dataclass(frozen=True)
class CompiledEntityRule:
    id: str
    entity_type: str
    canonical: str
    terms: tuple[str, ...]
    patterns: tuple[CompiledPattern, ...]
    exclusions: tuple[CompiledPattern, ...]
    case_sensitive: bool
    confidence: float


@dataclass(frozen=True)
class CompiledRelationRule:
    id: str
    predicate: str
    patterns: tuple[CompiledPattern, ...]
    subject_types: tuple[str, ...]
    object_types: tuple[str, ...]
    modality: str
    source_stance: str
    confidence: float


@dataclass(frozen=True)
class CompiledEventRule:
    id: str
    event_type: str
    triggers: tuple[str, ...]
    patterns: tuple[CompiledPattern, ...]
    participant_types: tuple[str, ...]
    location_types: tuple[str, ...]
    confidence: float


@dataclass(frozen=True)
class StructuredRulePack:
    schema_version: str
    name: str
    description: str
    application_mode: str
    exclusion_patterns: tuple[CompiledPattern, ...]
    entity_rules: tuple[CompiledEntityRule, ...]
    relation_rules: tuple[CompiledRelationRule, ...]
    event_rules: tuple[CompiledEventRule, ...]
    canonical_content: str
    checksum: str


def _decode_rule_content(content: bytes | str) -> str:
    if isinstance(content, str):
        text = content
    else:
        if len(content) > MAX_RULE_FILE_BYTES:
            raise StructuredRuleError(
                f"结构化规则文件不能超过 {MAX_RULE_FILE_BYTES // 1024} KB"
            )
        try:
            text = content.decode("utf-8-sig")
        except UnicodeDecodeError as error:
            raise StructuredRuleError("结构化规则文件必须使用 UTF-8 编码") from error
    text = text.replace("\x00", "").strip()
    if not text:
        raise StructuredRuleError("结构化规则文件没有可用正文")
    return text


def parse_structured_rule_document(
    content: bytes | str,
    *,
    file_name: str = "",
) -> tuple[StructuredRuleDocument, str]:
    text = _decode_rule_content(content)
    suffix = Path(file_name).suffix.lower()
    payload: Any = None
    errors: list[str] = []
    if suffix != ".yaml" and suffix != ".yml":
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
        raise StructuredRuleError("；".join(errors) or "无法解析规则文件")
    if not isinstance(payload, dict):
        raise StructuredRuleError("结构化规则根节点必须是对象")
    try:
        document = StructuredRuleDocument.model_validate(payload)
    except ValidationError as error:
        messages = []
        for issue in error.errors():
            path = ".".join(str(item) for item in issue.get("loc", ()))
            messages.append(f"{path}: {issue.get('msg')}")
        raise StructuredRuleError("规则校验失败：" + "；".join(messages)) from error
    canonical = json.dumps(
        document.model_dump(mode="json"),
        ensure_ascii=False,
        indent=2,
        sort_keys=True,
    )
    return document, canonical


def compile_structured_rule(
    content: bytes | str,
    *,
    file_name: str = "",
) -> StructuredRulePack:
    document, canonical = parse_structured_rule_document(content, file_name=file_name)

    def compiled(values: list[str]) -> tuple[CompiledPattern, ...]:
        return tuple(
            CompiledPattern(source=value, regex=re.compile(value)) for value in values
        )

    return StructuredRulePack(
        schema_version=document.schema_version,
        name=document.name,
        description=document.description,
        application_mode=document.application_mode,
        exclusion_patterns=compiled(document.exclusion_patterns),
        entity_rules=tuple(
            CompiledEntityRule(
                id=rule.id,
                entity_type=rule.entity_type,
                canonical=rule.canonical,
                terms=tuple(rule.terms),
                patterns=compiled(rule.patterns),
                exclusions=compiled(rule.exclusions),
                case_sensitive=rule.case_sensitive,
                confidence=rule.confidence,
            )
            for rule in document.entity_rules
        ),
        relation_rules=tuple(
            CompiledRelationRule(
                id=rule.id,
                predicate=rule.predicate,
                patterns=compiled(rule.patterns),
                subject_types=tuple(rule.subject_types),
                object_types=tuple(rule.object_types),
                modality=rule.modality,
                source_stance=rule.source_stance,
                confidence=rule.confidence,
            )
            for rule in document.relation_rules
        ),
        event_rules=tuple(
            CompiledEventRule(
                id=rule.id,
                event_type=rule.event_type,
                triggers=tuple(rule.triggers),
                patterns=compiled(rule.patterns),
                participant_types=tuple(rule.participant_types),
                location_types=tuple(rule.location_types),
                confidence=rule.confidence,
            )
            for rule in document.event_rules
        ),
        canonical_content=canonical,
        checksum=sha256(canonical.encode("utf-8")).hexdigest(),
    )


def structured_rule_metadata(pack: StructuredRulePack) -> dict[str, Any]:
    return {
        "rule_format": STRUCTURED_RULE_FORMAT,
        "schema_version": pack.schema_version,
        "application_mode": pack.application_mode,
        "rule_mode": "no_agent",
        "no_agent_compatible": True,
        "no_agent_only": True,
        "entity_rule_count": len(pack.entity_rules),
        "relation_rule_count": len(pack.relation_rules),
        "event_rule_count": len(pack.event_rules),
    }


def structured_rule_example(
    rule_format: str = "yaml",
    *,
    mode: str = "no_agent",
) -> dict[str, str]:
    if mode != "no_agent":
        raise ValueError("普通文档结构化规则模板只适用于无 Agent 模式")
    if rule_format == "yaml":
        return {
            "filename": "report-extraction-rules.example.yaml",
            "content": STRUCTURED_RULE_EXAMPLE_YAML,
        }
    document, canonical = parse_structured_rule_document(
        STRUCTURED_RULE_EXAMPLE_YAML,
        file_name="report-extraction-rules.example.yaml",
    )
    return {
        "filename": f"{document.name}.json",
        "content": canonical,
    }


def is_canonical_entity_type(value: str) -> bool:
    return value in CANONICAL_ENTITY_TYPES
