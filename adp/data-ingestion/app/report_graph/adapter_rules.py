# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
import os
import re
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator
from sqlalchemy.orm import Session
import yaml

from .lexicon import PREDICATE_ALIASES
from .models import ExtractionRuleProfile
from .spreadsheet_dsl import (
    compile_condition,
    condition_fields,
    normalize_header,
    template_fields,
)
from .structured_rules import (
    EntityRuleDocument,
    EntityType,
    EventRuleDocument,
    RelationRuleDocument,
    StructuredRuleDocument,
    StructuredRulePack,
    compile_structured_rule,
)


ADAPTER_RULE_FORMAT = "adapter-v1"
ADAPTER_SCHEMA_VERSION = "1"
ADAPTER_MAX_CONTENT_BYTES = max(
    1024,
    int(os.getenv("REPORT_RULE_MAX_BYTES", str(256 * 1024))),
)
ADAPTER_MAX_PATTERNS = max(
    1,
    min(1000, int(os.getenv("REPORT_GRAPH_RULE_MAX_PATTERNS", "100"))),
)
ADAPTER_MAX_PATTERN_LENGTH = max(
    32,
    min(4000, int(os.getenv("REPORT_GRAPH_RULE_MAX_PATTERN_LENGTH", "600"))),
)
ADAPTER_MAX_ALIASES = max(
    1,
    min(5000, int(os.getenv("REPORT_GRAPH_RULE_MAX_ALIASES", "500"))),
)
ADAPTER_MAX_COLUMNS = max(
    1,
    min(1000, int(os.getenv("REPORT_GRAPH_TABLE_MAX_COLUMNS", "200"))),
)
ADAPTER_MAX_LOOKUPS = max(
    0,
    min(1000, int(os.getenv("REPORT_GRAPH_TABLE_MAX_LOOKUPS", "100"))),
)

SHOOTING_BULLETIN_FIELDS = {
    "announce",
    "announce_no",
    "unit",
    "date",
    "start",
    "end",
    "start_date",
    "end_date",
    "cause",
    "category",
    "central",
    "area",
    "crs",
    "height",
    "url",
    "phone",
    "lon_min",
    "lon_max",
    "lat_min",
    "lat_max",
}

AdapterName = Literal["shooting_bulletin", "annotated_image", "spreadsheet_table"]
SourceStance = Literal[
    "own_assessment",
    "reported_by_other",
    "claimed_by_opponent",
    "historical_reference",
    "unconfirmed",
    "denied",
]
SpreadsheetFileType = Literal["csv", "xlsx", "xlsm"]


class AdapterRuleError(ValueError):
    pass


def _validate_regex(value: str, *, field_name: str) -> str:
    pattern = value.strip()
    if not pattern:
        raise ValueError(f"{field_name} 不能为空")
    if len(pattern) > ADAPTER_MAX_PATTERN_LENGTH:
        raise ValueError(f"{field_name} 最长 {ADAPTER_MAX_PATTERN_LENGTH} 个字符")
    if re.search(r"\((?:[^()]|\([^()]*\))*[+*][^()]*\)[+*{]", pattern):
        raise ValueError(f"{field_name} 包含可能导致灾难性回溯的嵌套量词")
    try:
        re.compile(pattern)
    except re.error as error:
        raise ValueError(f"{field_name} 不是合法正则：{error}") from error
    return pattern


class SpreadsheetSourceRule(BaseModel):
    model_config = ConfigDict(extra="forbid")

    file_types: list[SpreadsheetFileType] = Field(
        default_factory=lambda: ["csv", "xlsx", "xlsm"],
        min_length=1,
        max_length=3,
    )
    sheet_mode: Literal["selected", "all", "first"] = "all"
    sheets: list[str] = Field(default_factory=list, max_length=100)
    header_row: int = Field(default=1, ge=1, le=10000)

    @field_validator("file_types")
    @classmethod
    def normalize_file_types(
        cls,
        values: list[SpreadsheetFileType],
    ) -> list[SpreadsheetFileType]:
        return list(dict.fromkeys(values))

    @field_validator("sheets")
    @classmethod
    def normalize_sheets(cls, values: list[str]) -> list[str]:
        cleaned = [str(item).strip() for item in values if str(item).strip()]
        if any(len(item) > 120 for item in cleaned):
            raise ValueError("工作表名称最长 120 个字符")
        return list(dict.fromkeys(cleaned))

    @model_validator(mode="after")
    def validate_selected_sheets(self):
        if self.sheet_mode == "selected" and not self.sheets:
            raise ValueError("sheet_mode=selected 时必须至少声明一个 sheets")
        return self


class SpreadsheetEntityRule(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    ref: str = Field(min_length=1, max_length=64)
    entity_type: EntityType = Field(alias="type")
    name: str = Field(min_length=1, max_length=500)
    identity: list[str] = Field(default_factory=list, max_length=64)
    attributes: list[str] = Field(default_factory=list, max_length=128)
    confidence: float = Field(default=0.96, ge=0.0, le=1.0)
    when: str | None = Field(default=None, max_length=500)

    @field_validator("identity", "attributes")
    @classmethod
    def normalize_columns(cls, values: list[str]) -> list[str]:
        return list(dict.fromkeys(item.strip() for item in values if item.strip()))


class SpreadsheetEventRule(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    ref: str = Field(min_length=1, max_length=64)
    event_type: str = Field(alias="type", min_length=1, max_length=260)
    title: str = Field(min_length=1, max_length=700)
    start: str = Field(default="", max_length=500)
    end: str = Field(default="", max_length=500)
    participants: list[str] = Field(default_factory=list, max_length=64)
    location: str = Field(default="", max_length=64)
    attributes: list[str] = Field(default_factory=list, max_length=128)
    confidence: float = Field(default=0.96, ge=0.0, le=1.0)
    when: str | None = Field(default=None, max_length=500)

    @field_validator("participants", "attributes")
    @classmethod
    def normalize_members(cls, values: list[str]) -> list[str]:
        return list(dict.fromkeys(item.strip() for item in values if item.strip()))


class SpreadsheetRelationRule(BaseModel):
    model_config = ConfigDict(extra="forbid")

    subject: str = Field(min_length=1, max_length=64)
    predicate: str = Field(min_length=1, max_length=80)
    object: str = Field(min_length=1, max_length=64)
    modality: Literal[
        "actual",
        "planned",
        "possible",
        "reported",
        "denied",
        "negated",
    ] = "actual"
    source_stance: SourceStance = "own_assessment"
    confidence: float = Field(default=0.96, ge=0.0, le=1.0)
    when: str | None = Field(default=None, max_length=500)

    @field_validator("predicate")
    @classmethod
    def normalize_predicate(cls, value: str) -> str:
        cleaned = value.strip()
        if cleaned in PREDICATE_ALIASES:
            return cleaned
        for canonical, aliases in PREDICATE_ALIASES.items():
            if cleaned in aliases:
                return canonical
        supported = "、".join(sorted(PREDICATE_ALIASES))
        raise ValueError(f"不受支持的关系谓词；可选值为：{supported}")


class SpreadsheetLookupRule(BaseModel):
    model_config = ConfigDict(extra="forbid")

    sheet: str = Field(default="", max_length=120)
    key: str = Field(min_length=1, max_length=80)
    lookup_sheet: str = Field(min_length=1, max_length=120)
    lookup_key: str = Field(default="", max_length=80)
    columns: list[str] = Field(min_length=1, max_length=128)

    @field_validator("columns")
    @classmethod
    def normalize_lookup_columns(cls, values: list[str]) -> list[str]:
        return list(dict.fromkeys(item.strip() for item in values if item.strip()))

    @model_validator(mode="after")
    def default_lookup_key(self):
        if not self.lookup_key:
            self.lookup_key = self.key
        return self


class SpreadsheetDedupRule(BaseModel):
    model_config = ConfigDict(extra="forbid")

    entity_key: list[str] = Field(
        default_factory=lambda: ["type", "identity"],
        max_length=64,
    )
    event_key: list[str] = Field(default_factory=list, max_length=64)
    location_geometry_tolerance: float = Field(default=0.0005, ge=0.0, le=1.0)
    location_merge_policy: Literal["merge", "keep_separate", "review"] = "merge"

    @field_validator("entity_key", "event_key")
    @classmethod
    def normalize_keys(cls, values: list[str]) -> list[str]:
        return list(dict.fromkeys(item.strip() for item in values if item.strip()))


_COLUMN_KEY_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_.-]{0,63}$")


def _validate_template_references(
    template: str,
    columns: set[str],
    *,
    label: str,
) -> None:
    unknown = [
        field
        for field in template_fields(template, field_name=label)
        if field not in columns
    ]
    if unknown:
        raise ValueError(f"{label} 引用了未定义列：{', '.join(unknown)}")


def _validate_column_references(
    values: list[str],
    columns: set[str],
    *,
    label: str,
) -> None:
    unknown = [value for value in values if value not in columns]
    if unknown:
        raise ValueError(f"{label} 引用了未定义列：{', '.join(unknown)}")


def _validate_condition_references(
    expression: str | None,
    columns: set[str],
    *,
    label: str,
) -> None:
    if not expression:
        return
    try:
        compiled = compile_condition(expression)
    except ValueError as error:
        raise ValueError(f"{label} 无效：{error}") from error
    unknown = [field for field in condition_fields(compiled) if field not in columns]
    if unknown:
        raise ValueError(f"{label} 引用了未定义列：{', '.join(unknown)}")


class AdapterRuleDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["1"] = ADAPTER_SCHEMA_VERSION
    kind: Literal["adapter_rule"] = "adapter_rule"
    name: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=2000)
    adapter: AdapterName
    application_mode: Literal["extend", "replace"] = "extend"
    rule_mode: Literal["agent", "no_agent"] | None = None

    field_aliases: dict[str, list[str]] = Field(default_factory=dict)
    required_columns: list[str] = Field(default_factory=list, max_length=64)
    geometry_tolerance: float | None = Field(default=None, ge=0.0, le=1.0)
    merge_policy: dict[str, Any] = Field(default_factory=dict)

    hull_patterns: list[str] = Field(default_factory=list, max_length=ADAPTER_MAX_PATTERNS)
    ship_classes: dict[str, str] = Field(default_factory=dict)
    activities: list[str] = Field(default_factory=list, max_length=500)
    locations: list[str] = Field(default_factory=list, max_length=500)
    exclusions: list[str] = Field(default_factory=list, max_length=500)
    thresholds: dict[str, float] = Field(default_factory=dict)

    entity_rules: list[EntityRuleDocument] = Field(default_factory=list, max_length=200)
    relation_rules: list[RelationRuleDocument] = Field(default_factory=list, max_length=200)
    event_rules: list[EventRuleDocument] = Field(default_factory=list, max_length=200)

    source: SpreadsheetSourceRule | None = None
    columns: dict[str, list[str]] = Field(default_factory=dict)
    entities: list[SpreadsheetEntityRule] = Field(default_factory=list, max_length=200)
    events: list[SpreadsheetEventRule] = Field(default_factory=list, max_length=200)
    relations: list[SpreadsheetRelationRule] = Field(default_factory=list, max_length=200)
    lookups: list[SpreadsheetLookupRule] = Field(
        default_factory=list,
        max_length=ADAPTER_MAX_LOOKUPS,
    )
    dedup: SpreadsheetDedupRule | None = None

    @field_validator("field_aliases")
    @classmethod
    def validate_field_aliases(cls, values: dict[str, list[str]]) -> dict[str, list[str]]:
        total = 0
        normalized: dict[str, list[str]] = {}
        for key, aliases in values.items():
            canonical = str(key).strip()
            cleaned = [str(alias).strip() for alias in aliases if str(alias).strip()]
            total += len(cleaned)
            normalized[canonical] = list(dict.fromkeys(cleaned))
        if total > ADAPTER_MAX_ALIASES:
            raise ValueError(f"表头别名最多 {ADAPTER_MAX_ALIASES} 个")
        return normalized

    @field_validator("required_columns")
    @classmethod
    def validate_required_columns(cls, values: list[str]) -> list[str]:
        return list(dict.fromkeys(str(item).strip() for item in values if str(item).strip()))

    @field_validator("columns")
    @classmethod
    def validate_columns(cls, values: dict[str, list[str]]) -> dict[str, list[str]]:
        total = 0
        normalized: dict[str, list[str]] = {}
        for raw_key, aliases in values.items():
            key = str(raw_key).strip()
            if not _COLUMN_KEY_PATTERN.fullmatch(key):
                raise ValueError(
                    f"列标识“{key}”必须以字母或下划线开头，"
                    "且只能包含字母、数字、下划线、横线和点"
                )
            cleaned = [str(alias).strip() for alias in aliases if str(alias).strip()]
            total += len(cleaned)
            normalized[key] = list(dict.fromkeys(cleaned))
        if len(normalized) > ADAPTER_MAX_COLUMNS:
            raise ValueError(f"列映射最多 {ADAPTER_MAX_COLUMNS} 个字段")
        if total > ADAPTER_MAX_ALIASES:
            raise ValueError(f"表头别名最多 {ADAPTER_MAX_ALIASES} 个")
        return normalized

    @field_validator("hull_patterns")
    @classmethod
    def validate_hull_patterns(cls, values: list[str]) -> list[str]:
        return [
            _validate_regex(value, field_name=f"hull_patterns[{index}]")
            for index, value in enumerate(values)
        ]

    @field_validator("thresholds")
    @classmethod
    def validate_thresholds(cls, values: dict[str, float]) -> dict[str, float]:
        allowed = {
            "rectangle_match_min_score",
            "rectangle_ambiguity_margin",
            "duplicate_text_distance_px",
        }
        invalid = sorted(set(values) - allowed)
        if invalid:
            raise ValueError(f"不支持的阈值字段：{', '.join(invalid)}")
        normalized: dict[str, float] = {}
        for key, value in values.items():
            number = float(value)
            if key.endswith("margin") or key.endswith("score"):
                if not 0.0 <= number <= 1.0:
                    raise ValueError(f"{key} 必须在 0 到 1 之间")
            if number < 0:
                raise ValueError(f"{key} 不能为负数")
            normalized[key] = number
        return normalized

    @field_validator("merge_policy")
    @classmethod
    def validate_merge_policy(cls, values: dict[str, Any]) -> dict[str, Any]:
        allowed_keys = {
            "same_region",
            "duplicate_event",
            "duplicate_entity",
            "duplicate_relation",
            "ambiguous_candidate",
        }
        allowed_actions = {"merge", "skip", "review", "keep_separate"}
        invalid_keys = sorted(set(values) - allowed_keys)
        if invalid_keys:
            raise ValueError(f"不支持的合并策略：{', '.join(invalid_keys)}")
        normalized: dict[str, Any] = {}
        for key, value in values.items():
            action = str(value).strip().lower()
            if action not in allowed_actions:
                raise ValueError(
                    f"merge_policy.{key} 只能是 "
                    f"{' / '.join(sorted(allowed_actions))}"
                )
            normalized[key] = action
        return normalized

    @model_validator(mode="after")
    def validate_adapter_specific(self):
        if self.adapter == "shooting_bulletin":
            invalid_fields = sorted(set(self.field_aliases) - SHOOTING_BULLETIN_FIELDS)
            if invalid_fields:
                raise ValueError(f"不支持的表头字段：{', '.join(invalid_fields)}")
            invalid_required = sorted(
                set(self.required_columns) - SHOOTING_BULLETIN_FIELDS
            )
            if invalid_required:
                raise ValueError(
                    f"必需列包含未知字段：{', '.join(invalid_required)}"
                )
            if self.hull_patterns or self.ship_classes or self.activities or self.locations:
                raise ValueError("射击公告规则不能配置图片识别词典")
            if (
                self.source is not None
                or self.columns
                or self.entities
                or self.events
                or self.relations
                or self.lookups
                or self.dedup is not None
            ):
                raise ValueError("射击公告规则不能配置通用表格映射")
        elif self.adapter == "annotated_image":
            if self.field_aliases or self.required_columns:
                raise ValueError("带标注图片规则不能配置表格列映射")
            if (
                self.source is not None
                or self.columns
                or self.entities
                or self.events
                or self.relations
                or self.lookups
                or self.dedup is not None
            ):
                raise ValueError("带标注图片规则不能配置通用表格映射")
        else:
            self.validate_spreadsheet_table_rule()
        rule_ids = [
            item.id
            for item in (
                *self.entity_rules,
                *self.relation_rules,
                *self.event_rules,
            )
        ]
        if len(rule_ids) != len(set(rule_ids)):
            raise ValueError("实体、关系和事件规则 id 必须全局唯一")
        seen_aliases: dict[str, str] = {}
        for canonical, aliases in self.field_aliases.items():
            for alias in (canonical, *aliases):
                normalized = str(alias).strip().casefold()
                if not normalized:
                    continue
                previous = seen_aliases.get(normalized)
                if previous is not None and previous != canonical:
                    raise ValueError(
                        f"表头别名“{alias}”同时映射到 {previous} 和 {canonical}"
                    )
                seen_aliases[normalized] = canonical
        return self

    def validate_spreadsheet_table_rule(self) -> None:
        if (
            self.field_aliases
            or self.hull_patterns
            or self.ship_classes
            or self.activities
            or self.locations
            or self.exclusions
        ):
            raise ValueError("通用表格规则不能混用射击公告或图片适配器字段")
        if not self.columns:
            raise ValueError("通用表格规则必须配置 columns 列映射")
        if not self.entities:
            raise ValueError("通用表格规则至少需要配置一个 entities 实体映射")
        if self.source is None:
            self.source = SpreadsheetSourceRule()
        if self.dedup is None:
            self.dedup = SpreadsheetDedupRule()

        column_keys = set(self.columns)
        unknown_required = sorted(set(self.required_columns) - column_keys)
        if unknown_required:
            raise ValueError(
                f"必需列包含未定义字段：{', '.join(unknown_required)}"
            )

        seen_aliases: dict[str, str] = {}
        for canonical, aliases in self.columns.items():
            for alias in (canonical, *aliases):
                normalized = normalize_header(alias)
                if not normalized:
                    continue
                previous = seen_aliases.get(normalized)
                if previous is not None and previous != canonical:
                    raise ValueError(
                        f"表头别名“{alias}”同时映射到 {previous} 和 {canonical}"
                    )
                seen_aliases[normalized] = canonical

        entity_refs = {item.ref for item in self.entities}
        if len(entity_refs) != len(self.entities):
            raise ValueError("通用表格实体映射 ref 必须唯一")
        for entity in self.entities:
            _validate_template_references(
                entity.name,
                column_keys,
                label=f"entities.{entity.ref}.name",
            )
            _validate_column_references(
                entity.identity,
                column_keys,
                label=f"entities.{entity.ref}.identity",
            )
            _validate_column_references(
                entity.attributes,
                column_keys,
                label=f"entities.{entity.ref}.attributes",
            )
            _validate_condition_references(
                entity.when,
                column_keys,
                label=f"entities.{entity.ref}.when",
            )

        event_refs = {item.ref for item in self.events}
        if len(event_refs) != len(self.events):
            raise ValueError("通用表格事件映射 ref 必须唯一")
        for event in self.events:
            _validate_template_references(
                event.event_type,
                column_keys,
                label=f"events.{event.ref}.type",
            )
            _validate_template_references(
                event.title,
                column_keys,
                label=f"events.{event.ref}.title",
            )
            for field_name, value in (("start", event.start), ("end", event.end)):
                if value and value not in column_keys:
                    _validate_template_references(
                        value,
                        column_keys,
                        label=f"events.{event.ref}.{field_name}",
                    )
            unknown_participants = sorted(set(event.participants) - entity_refs)
            if unknown_participants:
                raise ValueError(
                    f"events.{event.ref}.participants 引用了未知实体："
                    + ", ".join(unknown_participants)
                )
            if event.location and event.location not in entity_refs:
                raise ValueError(
                    f"events.{event.ref}.location 引用了未知实体：{event.location}"
                )
            _validate_column_references(
                event.attributes,
                column_keys,
                label=f"events.{event.ref}.attributes",
            )
            _validate_condition_references(
                event.when,
                column_keys,
                label=f"events.{event.ref}.when",
            )

        for index, relation in enumerate(self.relations):
            for field_name in ("subject", "object"):
                ref = getattr(relation, field_name)
                if ref not in entity_refs:
                    raise ValueError(
                        f"relations[{index}].{field_name} 引用了未知实体：{ref}"
                    )
            _validate_condition_references(
                relation.when,
                column_keys,
                label=f"relations[{index}].when",
            )

        for index, lookup in enumerate(self.lookups):
            for field_name, value in (
                ("key", lookup.key),
                ("lookup_key", lookup.lookup_key),
            ):
                if value not in column_keys:
                    raise ValueError(
                        f"lookups[{index}].{field_name} 引用了未定义列：{value}"
                    )
            _validate_column_references(
                lookup.columns,
                column_keys,
                label=f"lookups[{index}].columns",
            )

        for key in self.dedup.entity_key:
            if key not in {"type", "name", "identity"} and key not in column_keys:
                raise ValueError(
                    f"dedup.entity_key 引用了未定义字段：{key}"
                )
        for key in self.dedup.event_key:
            if key not in column_keys:
                _validate_template_references(
                    key,
                    column_keys,
                    label="dedup.event_key",
                )

    @property
    def has_structured_rules(self) -> bool:
        return bool(self.entity_rules or self.relation_rules or self.event_rules)


@dataclass(frozen=True)
class CompiledAdapterRule:
    document: AdapterRuleDocument
    normalized_content: str
    checksum: str
    metadata: dict[str, Any]
    structured_pack: StructuredRulePack | None = None

    @property
    def adapter(self) -> str:
        return self.document.adapter

    @property
    def application_mode(self) -> str:
        return self.document.application_mode

    @property
    def applicable_file_types(self) -> list[str]:
        return adapter_applicable_file_types(self.document)


def adapter_applicable_file_types(
    document: AdapterRuleDocument | None,
    *,
    adapter: str = "",
) -> list[str]:
    resolved = (
        str(document.adapter)
        if document is not None
        else str(adapter or "").strip()
    )
    if resolved == "shooting_bulletin":
        return ["csv", "xlsx", "xlsm", "zip"]
    if resolved == "annotated_image":
        return ["jpg", "jpeg", "png", "webp", "bmp", "tif", "tiff", "zip"]
    if resolved == "spreadsheet_table":
        if document is not None and document.source is not None:
            return [*document.source.file_types, "zip"]
        return ["csv", "xlsx", "xlsm", "zip"]
    return []


def parse_adapter_rule_document(
    content: bytes | str,
    *,
    file_name: str = "",
) -> tuple[AdapterRuleDocument, str]:
    raw = content if isinstance(content, bytes) else content.encode("utf-8")
    if len(raw) > ADAPTER_MAX_CONTENT_BYTES:
        raise AdapterRuleError("适配器规则文件过大")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as error:
        raise AdapterRuleError("适配器规则文件必须使用 UTF-8 编码") from error
    try:
        payload = yaml.safe_load(text)
    except yaml.YAMLError as error:
        raise AdapterRuleError(f"无法解析适配器规则文件：{error}") from error
    if not isinstance(payload, dict):
        raise AdapterRuleError("适配器规则文件顶层必须是对象")
    if not payload.get("name") and file_name:
        payload["name"] = file_name
    try:
        document = AdapterRuleDocument.model_validate(payload)
    except ValidationError as error:
        raise AdapterRuleError(str(error)) from error
    normalized = json.dumps(
        document.model_dump(mode="json"),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return document, normalized


def compile_adapter_rule(
    content: bytes | str,
    *,
    file_name: str = "",
) -> CompiledAdapterRule:
    document, normalized = parse_adapter_rule_document(content, file_name=file_name)
    checksum = sha256(normalized.encode("utf-8")).hexdigest()
    structured_pack = None
    if document.has_structured_rules:
        structured = StructuredRuleDocument(
            name=document.name,
            description=document.description,
            application_mode=document.application_mode,
            entity_rules=document.entity_rules,
            relation_rules=document.relation_rules,
            event_rules=document.event_rules,
        )
        structured_pack = compile_structured_rule(
            json.dumps(
                structured.model_dump(mode="json"),
                ensure_ascii=False,
                sort_keys=True,
            )
        )
    resolved_mode = document.rule_mode or "no_agent"
    metadata = {
        "rule_format": ADAPTER_RULE_FORMAT,
        "schema_version": document.schema_version,
        "kind": "adapter_rule",
        "adapter": document.adapter,
        "applicable_file_types": adapter_applicable_file_types(document),
        "no_agent_compatible": resolved_mode == "no_agent",
        "agent_compatible": resolved_mode == "agent" or document.rule_mode is None,
        "application_mode": document.application_mode,
        "rule_mode": resolved_mode,
    }
    return CompiledAdapterRule(
        document=document,
        normalized_content=normalized,
        checksum=checksum,
        metadata=metadata,
        structured_pack=structured_pack,
    )


def looks_like_adapter_rule(content: bytes | str) -> bool:
    raw = content if isinstance(content, bytes) else content.encode("utf-8")
    try:
        payload = yaml.safe_load(raw.decode("utf-8"))
    except Exception:
        return False
    if not isinstance(payload, dict):
        return False
    adapter = payload.get("adapter")
    if adapter not in {"shooting_bulletin", "annotated_image", "spreadsheet_table"}:
        return False
    return payload.get("kind") == "adapter_rule" or any(
        key in payload
        for key in (
            "field_aliases",
            "required_columns",
            "hull_patterns",
            "ship_classes",
            "activities",
            "locations",
            "source",
            "columns",
            "entities",
            "events",
            "relations",
            "dedup",
        )
    )


def adapter_rule_example(
    adapter: str = "shooting_bulletin",
    rule_format: str = "yaml",
    *,
    mode: str = "no_agent",
) -> dict[str, str]:
    if mode not in {"agent", "no_agent"}:
        raise ValueError("规则模式必须是 agent 或 no_agent")
    if adapter == "spreadsheet_table":
        example: dict[str, Any] = {
            "schema_version": "1",
            "kind": "adapter_rule",
            "name": "舰艇活动通用表规则",
            "description": "按列映射生成实体、事件、关系和去重键。",
            "adapter": "spreadsheet_table",
            "application_mode": "extend",
            "rule_mode": mode,
            "source": {
                "file_types": ["csv", "xlsx", "xlsm"],
                "sheet_mode": "selected",
                "sheets": ["舰艇动态"],
                "header_row": 1,
            },
            "columns": {
                "ship_no": ["舷号", "舰号", "ShipNo"],
                "unit": ["单位", "所属单位"],
                "location": ["地点", "所在海域", "位置"],
                "start": ["开始时间", "开始日期"],
                "end": ["结束时间", "结束日期"],
                "activity": ["活动", "状态", "任务"],
            },
            "entities": [
                {
                    "ref": "ship",
                    "type": "Equipment",
                    "name": "{ship_no}",
                    "identity": ["ship_no"],
                    "attributes": ["ship_no", "unit"],
                },
                {
                    "ref": "location",
                    "type": "Location",
                    "name": "{location}",
                    "identity": ["location"],
                    "attributes": ["location"],
                },
            ],
            "events": [
                {
                    "ref": "activity_event",
                    "type": "{activity}",
                    "title": "{ship_no}{activity}",
                    "start": "start",
                    "end": "end",
                    "participants": ["ship"],
                    "location": "location",
                }
            ],
            "relations": [
                {
                    "subject": "ship",
                    "predicate": "位于",
                    "object": "location",
                    "modality": "actual",
                    "source_stance": "own_assessment",
                    "when": "location is not empty",
                }
            ],
            "lookups": [],
            "dedup": {
                "entity_key": ["type", "identity"],
                "event_key": [
                    "ship_no",
                    "start",
                    "end",
                    "location",
                    "activity",
                ],
                "location_geometry_tolerance": 0.0005,
                "location_merge_policy": "merge",
            },
            "entity_rules": [],
            "relation_rules": [],
            "event_rules": [],
        }
        filename = "spreadsheet-table-adapter-rules"
    elif adapter == "annotated_image":
        example: dict[str, Any] = {
            "schema_version": "1",
            "kind": "adapter_rule",
            "name": "带标注图片示例规则",
            "description": "扩展舰船分类、活动类型和地点词典。",
            "adapter": "annotated_image",
            "application_mode": "extend",
            "rule_mode": mode,
            "hull_patterns": [r"(?<![A-Z0-9])(5-\d{4})(?![A-Z0-9])"],
            "ship_classes": {"驱逐": "驱逐舰", "巡防": "巡防舰"},
            "activities": ["靠泊补给", "出港警戒", "航行"],
            "locations": ["北湾内泊位", "主航道", "南部主码头"],
            "exclusions": [],
            "thresholds": {
                "rectangle_match_min_score": 0.34,
                "rectangle_ambiguity_margin": 0.05,
            },
            "entity_rules": [],
            "relation_rules": [],
            "event_rules": [],
        }
        filename = "annotated-image-adapter-rules"
    else:
        example = {
            "schema_version": "1",
            "kind": "adapter_rule",
            "name": "射击公告 Excel 示例规则",
            "description": "扩展表头别名并声明必需列。",
            "adapter": "shooting_bulletin",
            "application_mode": "extend",
            "rule_mode": mode,
            "field_aliases": {
                "announce_no": ["通告代号", "通报代号"],
                "area": ["限制海域", "警戒区"],
                "central": ["中心坐标", "区域中心点"],
            },
            "required_columns": ["date", "area"],
            "geometry_tolerance": 0.0005,
            "merge_policy": {"same_region": "merge"},
            "entity_rules": [],
            "relation_rules": [],
            "event_rules": [],
        }
        filename = "shooting-bulletin-adapter-rules"
    if rule_format == "json":
        return {
            "filename": f"{filename}.json",
            "content": json.dumps(example, ensure_ascii=False, indent=2),
        }
    if mode == "agent":
        comment = (
            "# Agent 模式适配器规则模板\n"
            "# 仅用于 Agent 模式的确定性适配器；不会自动生效，需明确选择。\n"
        )
    else:
        comment = (
            "# 无 Agent 模式适配器规则模板\n"
            "# 仅用于无 Agent 确定性抽取；不会自动生效，需明确选择。\n"
        )
    return {
        "filename": f"{filename}.yaml",
        "content": comment + yaml.safe_dump(example, allow_unicode=True, sort_keys=False),
    }


_FIELD_ALIAS_KEYWORDS: dict[str, str] = {
    "公告": "announce",
    "公告名称": "announce",
    "公告编号": "announce_no",
    "通知编号": "announce_no",
    "通报代号": "announce_no",
    "单位": "unit",
    "日期": "date",
    "开始时间": "start",
    "结束时间": "end",
    "开始日期": "start_date",
    "结束日期": "end_date",
    "原因": "cause",
    "类别": "category",
    "中心": "central",
    "中心坐标": "central",
    "区域": "area",
    "海域": "area",
    "限制海域": "area",
    "坐标系": "crs",
    "高度": "height",
    "链接": "url",
    "电话": "phone",
    "最小经度": "lon_min",
    "最大经度": "lon_max",
    "最小纬度": "lat_min",
    "最大纬度": "lat_max",
}


def _split_natural_list(value: str) -> list[str]:
    return [
        item.strip().strip("`'\"")
        for item in re.split(r"[、,，;；|]+", value)
        if item.strip().strip("`'\"")
    ]


def _split_pipe_fields(value: str) -> list[str]:
    return [item.strip() for item in re.split(r"[|｜]", value)]


def _first_natural_assignment(value: str) -> tuple[str, str]:
    match = re.match(r"^([^=＝:：]+?)\s*[=＝:：]\s*(.+)$", value)
    if match is None:
        return "", value
    return match.group(1).strip(), match.group(2).strip()


def compile_natural_language_adapter_draft(
    text: str,
    *,
    adapter: str,
    name: str = "",
) -> dict[str, Any]:
    """Compile a conservative, reviewable adapter rule draft from NL text.

    The converter only recognizes explicit key/value lines and never executes
    user text. Unrecognized lines are returned as warnings for human review.
    """
    if adapter not in {
        "shooting_bulletin",
        "annotated_image",
        "spreadsheet_table",
    }:
        raise AdapterRuleError("不支持的适配器类型")
    title = name.strip() or "自然语言规则编译草稿"
    payload: dict[str, Any] = {
        "schema_version": ADAPTER_SCHEMA_VERSION,
        "kind": "adapter_rule",
        "name": title[:120],
        "description": "由自然语言规则编译生成，保存前需人工确认。",
        "adapter": adapter,
        "application_mode": "extend",
    }
    if adapter == "shooting_bulletin":
        payload.update(
            {
                "field_aliases": {},
                "required_columns": [],
                "geometry_tolerance": None,
                "merge_policy": {"same_region": "merge"},
            }
        )
    elif adapter == "annotated_image":
        payload.update(
            {
                "hull_patterns": [],
                "ship_classes": {},
                "activities": [],
                "locations": [],
                "exclusions": [],
                "thresholds": {},
            }
        )
    else:
        payload.update(
            {
                "source": {
                    "file_types": ["csv", "xlsx", "xlsm"],
                    "sheet_mode": "all",
                    "sheets": [],
                    "header_row": 1,
                },
                "columns": {},
                "entities": [],
                "events": [],
                "relations": [],
                "lookups": [],
                "dedup": {
                    "entity_key": ["type", "identity"],
                    "event_key": [],
                    "location_geometry_tolerance": 0.0005,
                    "location_merge_policy": "merge",
                },
            }
        )
    warnings: list[str] = []
    recognized = 0
    for raw_line in text.splitlines():
        line = raw_line.strip().lstrip("-*• ").strip()
        if not line or line.startswith("#"):
            continue
        match = re.match(r"^([^:：=]+?)\s*[:：=]\s*(.+)$", line)
        if not match:
            warnings.append(f"未识别的规则行：{line[:160]}")
            continue
        key, value = match.group(1).strip(), match.group(2).strip()
        normalized_key = re.sub(r"\s+", "", key).casefold()
        handled = False
        if adapter == "shooting_bulletin":
            canonical = _FIELD_ALIAS_KEYWORDS.get(normalized_key)
            if canonical is None:
                for keyword, field in _FIELD_ALIAS_KEYWORDS.items():
                    if keyword in normalized_key:
                        canonical = field
                        break
            if canonical is not None:
                aliases = _split_natural_list(value)
                if aliases:
                    bucket = payload["field_aliases"].setdefault(canonical, [])
                    for alias in aliases:
                        if alias not in bucket:
                            bucket.append(alias)
                    recognized += 1
                    handled = True
            if "容差" in normalized_key:
                try:
                    payload["geometry_tolerance"] = max(
                        0.0,
                        min(1.0, float(re.search(r"-?\d+(?:\.\d+)?", value).group(0))),
                    )
                    recognized += 1
                    handled = True
                except Exception:
                    warnings.append(f"几何容差无法解析：{value[:120]}")
                    handled = True
        elif adapter == "annotated_image":
            if any(token in normalized_key for token in ("舰号", "舷号", "编号正则")):
                for pattern in _split_natural_list(value):
                    cleaned = pattern.removeprefix("regex:").strip()
                    try:
                        _validate_regex(cleaned, field_name="hull_patterns")
                        if cleaned not in payload["hull_patterns"]:
                            payload["hull_patterns"].append(cleaned)
                        recognized += 1
                    except ValueError as error:
                        warnings.append(str(error))
                handled = True
            elif "分类" in normalized_key or "舰船类型" in normalized_key:
                for item in _split_natural_list(value):
                    pair = re.split(r"->|=>|=|→", item, maxsplit=1)
                    if len(pair) == 2 and pair[0].strip() and pair[1].strip():
                        payload["ship_classes"][pair[0].strip()] = pair[1].strip()
                        recognized += 1
                    else:
                        warnings.append(f"舰船分类映射无法解析：{item[:120]}")
                handled = True
            elif "活动" in normalized_key:
                for item in _split_natural_list(value):
                    if item not in payload["activities"]:
                        payload["activities"].append(item)
                        recognized += 1
                handled = True
            elif "地点" in normalized_key or "位置" in normalized_key:
                for item in _split_natural_list(value):
                    if item not in payload["locations"]:
                        payload["locations"].append(item)
                        recognized += 1
                handled = True
            elif "排除" in normalized_key:
                for item in _split_natural_list(value):
                    if item not in payload["exclusions"]:
                        payload["exclusions"].append(item)
                        recognized += 1
                handled = True
            elif "阈值" in normalized_key or "匹配分数" in normalized_key:
                try:
                    number = float(re.search(r"-?\d+(?:\.\d+)?", value).group(0))
                    payload["thresholds"]["rectangle_match_min_score"] = number
                    recognized += 1
                    handled = True
                except Exception:
                    warnings.append(f"匹配阈值无法解析：{value[:120]}")
                    handled = True
        else:
            if any(
                token in normalized_key
                for token in ("工作表", "sheet", "sheets")
            ) and "lookup" not in normalized_key:
                sheets = _split_natural_list(value)
                if sheets:
                    payload["source"]["sheet_mode"] = "selected"
                    payload["source"]["sheets"] = list(
                        dict.fromkeys([*payload["source"]["sheets"], *sheets])
                    )
                    recognized += 1
                handled = True
            elif any(token in normalized_key for token in ("表头行", "headerrow")):
                try:
                    header_row = int(re.search(r"\d+", value).group(0))
                    if header_row < 1:
                        raise ValueError
                    payload["source"]["header_row"] = header_row
                    recognized += 1
                except Exception:
                    warnings.append(f"表头行无法解析：{value[:120]}")
                handled = True
            elif any(token in normalized_key for token in ("文件类型", "filetypes")):
                file_types = [
                    item.casefold().lstrip(".")
                    for item in _split_natural_list(value)
                    if item.casefold().lstrip(".") in {"csv", "xlsx", "xlsm"}
                ]
                if file_types:
                    payload["source"]["file_types"] = list(dict.fromkeys(file_types))
                    recognized += 1
                else:
                    warnings.append(f"文件类型无法解析：{value[:120]}")
                handled = True
            elif re.match(
                r"^(?:列映射|列名|列|column)\b",
                key,
                re.IGNORECASE,
            ):
                trailing = re.sub(
                    r"^(?:列映射|列名|列|column)\s*",
                    "",
                    key,
                    flags=re.IGNORECASE,
                ).strip()
                assigned_key, assigned_value = _first_natural_assignment(value)
                column_key = trailing or assigned_key
                alias_text = assigned_value if assigned_key else value
                aliases = _split_natural_list(alias_text)
                if (
                    column_key
                    and _COLUMN_KEY_PATTERN.fullmatch(column_key)
                    and aliases
                ):
                    payload["columns"][column_key] = list(
                        dict.fromkeys(
                            [*payload["columns"].get(column_key, []), *aliases]
                        )
                    )
                    recognized += 1
                else:
                    warnings.append(
                        f"列映射无法解析：{key[:120]}；请使用“列 ship_no: 舷号、舰号”"
                    )
                handled = True
            elif re.match(r"^(?:实体|entity)\b", key, re.IGNORECASE):
                trailing = re.sub(
                    r"^(?:实体|entity)\s*",
                    "",
                    key,
                    flags=re.IGNORECASE,
                ).strip()
                assigned_ref, assigned_value = _first_natural_assignment(value)
                ref = trailing or assigned_ref
                body = assigned_value if assigned_ref else value
                parts = _split_pipe_fields(body)
                if (
                    ref
                    and len(parts) >= 2
                    and parts[0] in {
                        "Person",
                        "Organization",
                        "Country",
                        "Location",
                        "Facility",
                        "Equipment",
                    }
                    and parts[1]
                ):
                    identity = (
                        _split_natural_list(parts[2]) if len(parts) > 2 else []
                    )
                    attributes = (
                        _split_natural_list(parts[3]) if len(parts) > 3 else []
                    )
                    pending = payload["entities"]
                    pending[:] = [item for item in pending if item.get("ref") != ref]
                    pending.append(
                        {
                            "ref": ref,
                            "type": parts[0],
                            "name": parts[1],
                            "identity": identity,
                            "attributes": attributes,
                        }
                    )
                    recognized += 1
                else:
                    warnings.append(
                        "实体映射无法解析；请使用“实体 ship: Equipment | "
                        "{ship_no} | ship_no | ship_no,unit”"
                    )
                handled = True
            elif re.match(r"^(?:事件|event)\b", key, re.IGNORECASE):
                trailing = re.sub(
                    r"^(?:事件|event)\s*",
                    "",
                    key,
                    flags=re.IGNORECASE,
                ).strip()
                assigned_ref, assigned_value = _first_natural_assignment(value)
                ref = trailing or assigned_ref or f"event_{len(payload['events']) + 1}"
                body = assigned_value if assigned_ref else value
                parts = _split_pipe_fields(body)
                if len(parts) >= 2 and parts[0] and parts[1]:
                    pending = payload["events"]
                    pending[:] = [item for item in pending if item.get("ref") != ref]
                    pending.append(
                        {
                            "ref": ref,
                            "type": parts[0],
                            "title": parts[1],
                            "start": parts[2] if len(parts) > 2 else "",
                            "end": parts[3] if len(parts) > 3 else "",
                            "participants": (
                                _split_natural_list(parts[4]) if len(parts) > 4 else []
                            ),
                            "location": parts[5] if len(parts) > 5 else "",
                        }
                    )
                    recognized += 1
                else:
                    warnings.append(
                        "事件映射无法解析；请使用“事件 activity_event: "
                        "{activity} | {ship_no}{activity} | start | end | ship | location”"
                    )
                handled = True
            elif re.match(r"^(?:关系|relation)\b", key, re.IGNORECASE):
                parts = _split_pipe_fields(value)
                if len(parts) >= 3 and all(parts[:3]):
                    payload["relations"].append(
                        {
                            "subject": parts[0],
                            "predicate": parts[1],
                            "object": parts[2],
                            "modality": parts[3] if len(parts) > 3 and parts[3] else "actual",
                            "source_stance": (
                                parts[4]
                                if len(parts) > 4 and parts[4]
                                else "own_assessment"
                            ),
                            "when": parts[5] if len(parts) > 5 and parts[5] else None,
                        }
                    )
                    recognized += 1
                else:
                    warnings.append(
                        "关系映射无法解析；请使用“关系: ship | 位于 | location | actual”"
                    )
                handled = True
            elif re.match(r"^(?:查找|lookup)\b", key, re.IGNORECASE):
                parts = _split_pipe_fields(value)
                if len(parts) >= 4 and parts[0] and parts[1] and parts[2]:
                    payload["lookups"].append(
                        {
                            "sheet": parts[4] if len(parts) > 4 else "",
                            "key": parts[0],
                            "lookup_sheet": parts[1],
                            "lookup_key": parts[2],
                            "columns": _split_natural_list(parts[3]),
                        }
                    )
                    recognized += 1
                else:
                    warnings.append(
                        "跨表关联无法解析；请使用“查找: ship_no | 舰艇台账 | ship_no | unit”"
                    )
                handled = True
        if not handled:
            warnings.append(f"当前适配器未识别该规则项：{key}")

    try:
        document, normalized = parse_adapter_rule_document(
            json.dumps(payload, ensure_ascii=False, sort_keys=True),
            file_name=title,
        )
    except Exception as error:
        raise AdapterRuleError(f"编译草稿校验失败：{error}") from error
    if recognized == 0:
        warnings.append("未识别到可自动映射的规则项，请先人工补充后再确认保存")
    return {
        "adapter": adapter,
        "application_mode": document.application_mode,
        "document": document.model_dump(mode="json"),
        "content": yaml.safe_dump(
            document.model_dump(mode="json"),
            allow_unicode=True,
            sort_keys=False,
        ),
        "checksum": sha256(normalized.encode("utf-8")).hexdigest(),
        "warnings": warnings,
        "requires_confirmation": True,
        "recognized_items": recognized,
    }


def compile_adapter_rule_metadata(
    db: Session,
    *,
    space_id: str,
    rule_metadata: dict[str, Any],
) -> CompiledAdapterRule | None:
    if str(rule_metadata.get("source") or "") != "user":
        return None
    profile_id = str(rule_metadata.get("profile_id") or "").strip()
    if not profile_id:
        return None
    snapshot_content = str(rule_metadata.get("content") or "")
    if snapshot_content:
        if str(rule_metadata.get("rule_format") or "") != ADAPTER_RULE_FORMAT:
            return None
        compiled = compile_adapter_rule(
            snapshot_content,
            file_name=str(rule_metadata.get("file_name") or ""),
        )
    else:
        profile = db.get(ExtractionRuleProfile, profile_id)
        if profile is None or profile.space_id != space_id:
            return None
        if str((profile.metadata_json or {}).get("rule_format") or "") != ADAPTER_RULE_FORMAT:
            return None
        compiled = compile_adapter_rule(profile.content, file_name=profile.file_name)
    expected = str(rule_metadata.get("checksum") or "")
    if expected and expected != compiled.checksum:
        raise AdapterRuleError("适配器规则校验值发生变化，拒绝执行")
    return CompiledAdapterRule(
        document=compiled.document,
        normalized_content=compiled.normalized_content,
        checksum=compiled.checksum,
        metadata={
            **compiled.metadata,
            "profile_id": profile_id,
            "version": str(rule_metadata.get("version") or ""),
        },
        structured_pack=compiled.structured_pack,
    )
