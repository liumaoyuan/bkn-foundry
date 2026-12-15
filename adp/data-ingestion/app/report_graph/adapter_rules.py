# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
import re
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator
from sqlalchemy.orm import Session
import yaml

from .models import ExtractionRuleProfile
from .structured_rules import (
    EntityRuleDocument,
    EventRuleDocument,
    RelationRuleDocument,
    StructuredRuleDocument,
    StructuredRulePack,
    compile_structured_rule,
)


ADAPTER_RULE_FORMAT = "adapter-v1"
ADAPTER_SCHEMA_VERSION = "1"
ADAPTER_MAX_CONTENT_BYTES = 256 * 1024
ADAPTER_MAX_PATTERNS = 100
ADAPTER_MAX_PATTERN_LENGTH = 600
ADAPTER_MAX_ALIASES = 500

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

AdapterName = Literal["shooting_bulletin", "annotated_image"]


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


class AdapterRuleDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["1"] = ADAPTER_SCHEMA_VERSION
    kind: Literal["adapter_rule"] = "adapter_rule"
    name: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=2000)
    adapter: AdapterName
    application_mode: Literal["extend", "replace"] = "extend"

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

    @field_validator("field_aliases")
    @classmethod
    def validate_field_aliases(cls, values: dict[str, list[str]]) -> dict[str, list[str]]:
        total = 0
        normalized: dict[str, list[str]] = {}
        for key, aliases in values.items():
            canonical = str(key).strip()
            if canonical not in SHOOTING_BULLETIN_FIELDS:
                raise ValueError(f"不支持的表头字段：{canonical}")
            cleaned = [str(alias).strip() for alias in aliases if str(alias).strip()]
            total += len(cleaned)
            normalized[canonical] = list(dict.fromkeys(cleaned))
        if total > ADAPTER_MAX_ALIASES:
            raise ValueError(f"表头别名最多 {ADAPTER_MAX_ALIASES} 个")
        return normalized

    @field_validator("required_columns")
    @classmethod
    def validate_required_columns(cls, values: list[str]) -> list[str]:
        invalid = [item for item in values if item not in SHOOTING_BULLETIN_FIELDS]
        if invalid:
            raise ValueError(f"必需列包含未知字段：{', '.join(invalid)}")
        return list(dict.fromkeys(values))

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
            if self.hull_patterns or self.ship_classes or self.activities or self.locations:
                raise ValueError("射击公告规则不能配置图片识别词典")
        else:
            if self.field_aliases or self.required_columns:
                raise ValueError("带标注图片规则不能配置表格列映射")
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
    metadata = {
        "rule_format": ADAPTER_RULE_FORMAT,
        "schema_version": document.schema_version,
        "kind": "adapter_rule",
        "adapter": document.adapter,
        "no_agent_compatible": True,
        "application_mode": document.application_mode,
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
    return payload.get("kind") == "adapter_rule" or (
        payload.get("adapter") in {"shooting_bulletin", "annotated_image"}
        and "field_aliases" in payload
        or (
            payload.get("adapter") in {"shooting_bulletin", "annotated_image"}
            and any(
                key in payload
                for key in (
                    "required_columns",
                    "hull_patterns",
                    "ship_classes",
                    "activities",
                    "locations",
                )
            )
        )
    )


def adapter_rule_example(
    adapter: str = "shooting_bulletin",
    rule_format: str = "yaml",
) -> dict[str, str]:
    if adapter == "annotated_image":
        example: dict[str, Any] = {
            "schema_version": "1",
            "kind": "adapter_rule",
            "name": "带标注图片示例规则",
            "description": "扩展舰船分类、活动类型和地点词典。",
            "adapter": "annotated_image",
            "application_mode": "extend",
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
    return {
        "filename": f"{filename}.yaml",
        "content": yaml.safe_dump(example, allow_unicode=True, sort_keys=False),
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
    if adapter not in {"shooting_bulletin", "annotated_image"}:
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
    else:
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
        else:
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
    return compiled
