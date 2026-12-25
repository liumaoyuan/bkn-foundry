# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import hashlib
import html
import json
import math
import operator
import re
import unicodedata
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from zoneinfo import ZoneInfo

from .config import TEXT_PREVIEW_MAX_CHARS


DEFAULT_CLEANING_RULES: dict[str, Any] = {
    "trim_fields": True,
    "trim_strings": True,
    "collapse_whitespace": True,
    "unicode_normalize": "NFKC",
    "empty_to_null": True,
    "drop_empty_rows": True,
    "strip_html": False,
    "strip_markdown": False,
    "merge_newlines": False,
    "boolean_values": {
        "true": True,
        "false": False,
        "yes": True,
        "no": False,
        "y": True,
        "n": False,
        "是": True,
        "否": False,
        "1": True,
        "0": False,
    },
    "field_aliases": {},
    "field_types": {},
    "enum_maps": {},
    "enum_values": {},
    "required_fields": [],
    "field_rules": {},
    "reject_invalid_rows": True,
    "deduplicate_rows": False,
    "blank_values": ["", "null", "none", "nil"],
    "auto_infer_rules": True,
    "strip_currency": True,
    "unique_keys": [],
    "foreign_keys": {},
    "cross_field_rules": [],
    "enum_common_values": {},
    "min_inference_rows": 3,
}

_MAX_REJECTED_DETAIL = 200
_MAX_CHANGE_SAMPLES = 20
_MARKDOWN_LINK = re.compile(r"!?\[([^\]]+)\]\([^)]+\)")
_MARKDOWN_MARKS = re.compile(r"(^|\s)[#>*_`~-]+")
_HTML_TAGS = re.compile(r"<[^>]+>")
_DATE_PATTERNS = (
    "%Y-%m-%d",
    "%Y/%m/%d",
    "%Y.%m.%d",
    "%Y年%m月%d日",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%d %H:%M",
    "%Y.%m.%d %H:%M:%S",
    "%Y.%m.%d %H:%M",
    "%Y-%m-%dT%H:%M:%S",
    "%Y年%m月%d日 %H:%M:%S",
    "%Y年%m月%d日 %H:%M",
)
_CURRENCY_MARKS = "¥￥$€£元"
_IDENTIFIER_EXACT = {
    "id",
    "sku",
    "mmsi",
    "imo",
    "phone",
    "mobile",
    "tel",
    "email",
}
_IDENTIFIER_SUFFIXES = ("_id", "_no", "_code", "_key", "_number")
_IDENTIFIER_CHINESE = ("编号", "单号", "编码", "主键", "证件号")
_ENUM_TOKENS = (
    "status",
    "state",
    "type",
    "category",
    "kind",
    "level",
    "grade",
    "stage",
)
_ENUM_CHINESE = ("状态", "类型", "类别", "等级", "级别", "阶段")
_REQUIRED_CORE_TOKENS = (
    "name",
    "title",
    "status",
    "state",
    "type",
    "category",
    "kind",
    "level",
    "grade",
    "stage",
    "amount",
    "price",
    "cost",
    "fee",
    "total",
    "quantity",
    "qty",
    "count",
    "stock",
    "created_at",
    "created_date",
    "owner",
)
_REQUIRED_CORE_CHINESE = (
    "名称",
    "标题",
    "状态",
    "类型",
    "类别",
    "等级",
    "金额",
    "价格",
    "数量",
    "库存",
    "创建时间",
    "负责人",
)
_INTEGER_TOKENS = (
    "quantity",
    "qty",
    "count",
    "stock",
    "number",
    "num",
    "age",
    "sequence",
    "seq",
)
_NUMERIC_TOKENS = (
    *_INTEGER_TOKENS,
    "amount",
    "price",
    "cost",
    "fee",
    "total",
    "balance",
    "rate",
    "ratio",
    "weight",
    "height",
    "width",
    "length",
    "score",
    "percent",
    "adjustment",
    "difference",
    "delta",
    "discount",
    "tax",
)
_NUMERIC_CHINESE = (
    "数量",
    "金额",
    "价格",
    "费用",
    "重量",
    "高度",
    "宽度",
    "长度",
    "年龄",
    "比例",
)
_NONNEGATIVE_TOKENS = (
    "amount",
    "price",
    "cost",
    "fee",
    "total",
    "quantity",
    "qty",
    "count",
    "stock",
    "weight",
    "height",
    "width",
    "length",
    "age",
)
_NONNEGATIVE_CHINESE = (
    "金额",
    "价格",
    "费用",
    "数量",
    "库存",
    "重量",
    "高度",
    "宽度",
    "长度",
    "年龄",
)
_DATE_HINT_TOKENS = ("date", "datetime", "timestamp", "time")
_DATE_STEM_TOKENS = (
    "created",
    "updated",
    "shipped",
    "signed",
    "resolved",
    "start",
    "end",
)
_DATE_CHINESE_SUFFIXES = ("时间", "日期", "时点", "时间戳")
_BOOLEAN_HINTS = ("enabled", "active", "flag", "boolean")
_OPERATORS = {
    "<": operator.lt,
    "<=": operator.le,
    ">": operator.gt,
    ">=": operator.ge,
    "==": operator.eq,
    "!=": operator.ne,
}


@dataclass(frozen=True)
class CleaningResult:
    rows: list[dict[str, Any]]
    raw_rows: list[dict[str, Any]]
    rejected_rows: list[dict[str, Any]]
    change_samples: list[dict[str, Any]]
    stats: dict[str, Any]
    config: dict[str, Any]
    rule_version: str


def _merge_rules(base: dict[str, Any], override: dict[str, Any] | None) -> dict[str, Any]:
    merged = json.loads(json.dumps(base, ensure_ascii=False))
    for key, value in (override or {}).items():
        if key == "cleaning_rules" and isinstance(value, dict):
            merged = _merge_rules(merged, value)
        elif isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = {**merged[key], **value}
        else:
            merged[key] = value
    return merged


def cleaning_rule_version(config: dict[str, Any]) -> str:
    digest = hashlib.sha256(
        json.dumps(
            config,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        ).encode("utf-8")
    ).hexdigest()[:12]
    return f"clean-v1:{digest}"


def resolve_cleaning_rules(
    *,
    pipeline_defaults: dict[str, Any] | None = None,
    table_metadata: dict[str, Any] | None = None,
    run_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    config = _merge_rules(DEFAULT_CLEANING_RULES, pipeline_defaults)
    table_rules = (table_metadata or {}).get("cleaning_rules")
    if isinstance(table_rules, dict):
        config = _merge_rules(config, table_rules)
    context_rules = (run_context or {}).get("cleaning_rules")
    if isinstance(context_rules, dict):
        config = _merge_rules(config, context_rules)
    structured_snapshot = (run_context or {}).get("structured_profile")
    if isinstance(structured_snapshot, dict):
        profile_config = structured_snapshot.get("config")
        if not isinstance(profile_config, dict):
            profile_config = structured_snapshot
        profile_cleaning = profile_config.get("cleaning_rules")
        if isinstance(profile_cleaning, dict):
            config = _merge_rules(config, profile_cleaning)
        profile_timezone = str(profile_config.get("timezone") or "").strip()
        if profile_timezone:
            config["timezone"] = profile_timezone
        profile_types = profile_config.get("type_rules")
        if isinstance(profile_types, dict):
            config["field_types"] = {
                **dict(config.get("field_types") or {}),
                **{
                    str(field): str(value)
                    for field, value in profile_types.items()
                    if str(field).strip() and str(value).strip()
                },
            }
        identifiers = profile_config.get("identifier_fields")
        if isinstance(identifiers, (list, tuple)):
            config["identifier_fields"] = [
                str(field or "").strip()
                for field in identifiers
                if str(field or "").strip()
            ]
            for field in identifiers:
                name = str(field or "").strip()
                if name:
                    config.setdefault("field_types", {}).setdefault(
                        name,
                        "string",
                    )
        primary_key = profile_config.get("primary_key")
        if isinstance(primary_key, (list, tuple)):
            resolved_primary = [
                str(item).strip()
                for item in primary_key
                if str(item).strip()
            ]
            if resolved_primary:
                config["primary_key_fields"] = resolved_primary
    return config


def _normalize_text(
    value: str,
    config: dict[str, Any],
) -> str:
    text = value
    form = str(config.get("unicode_normalize") or "").strip().upper()
    if form in {"NFC", "NFKC", "NFD", "NFKD"}:
        text = unicodedata.normalize(form, text)
    text = text.replace("\ufeff", "").replace("\x00", "")
    if config.get("strip_html"):
        text = html.unescape(_HTML_TAGS.sub(" ", text))
    if config.get("strip_markdown"):
        text = _MARKDOWN_LINK.sub(r"\1", text)
        text = _MARKDOWN_MARKS.sub(r"\1", text).replace("**", "")
    if config.get("merge_newlines"):
        text = re.sub(r"[ \t]*\r?\n[ \t]*", " ", text)
    else:
        text = text.replace("\r\n", "\n").replace("\r", "\n")
    if config.get("collapse_whitespace"):
        if "\n" in text:
            text = "\n".join(
                " ".join(line.split()) for line in text.split("\n")
            )
        else:
            text = " ".join(text.split())
    if config.get("trim_strings", True):
        text = text.strip()
    return text


def _normalize_field_name(
    value: str,
    *,
    seen: dict[str, int],
    config: dict[str, Any],
) -> str:
    name = str(value or "")
    form = str(config.get("unicode_normalize") or "").strip().upper()
    if form in {"NFC", "NFKC", "NFD", "NFKD"}:
        name = unicodedata.normalize(form, name)
    name = name.replace("\ufeff", "").replace("\x00", "")
    if config.get("trim_fields", True):
        name = " ".join(name.split())
    aliases = config.get("field_aliases") or {}
    if name in aliases:
        name = str(aliases[name])
    if not name:
        name = "column"
    folded = name.casefold()
    count = seen.get(folded, 0) + 1
    seen[folded] = count
    if count == 1:
        return name
    return f"{name}_{count}"


def _blank_set(config: dict[str, Any]) -> set[str]:
    return {
        str(item).casefold()
        for item in (config.get("blank_values") or [])
    }


def _parse_boolean(value: Any, config: dict[str, Any]) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in {0, 1}:
        return bool(value)
    key = str(value).strip().casefold()
    mapping = {
        str(name).casefold(): result
        for name, result in (config.get("boolean_values") or {}).items()
    }
    return mapping.get(key)


def _parse_number(
    value: Any,
    *,
    integer: bool,
    strip_currency: bool = True,
) -> int | float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number: int | float = value
    else:
        text = unicodedata.normalize("NFKC", str(value)).strip()
        if not text:
            return None
        negative_parenthesized = text.startswith("(") and text.endswith(")")
        if negative_parenthesized:
            text = text[1:-1].strip()
        text = (
            text.replace(",", "")
            .replace(" ", "")
            .replace("\u00a0", "")
        )
        if strip_currency:
            for symbol in _CURRENCY_MARKS:
                text = text.replace(symbol, "")
        if not text:
            return None
        if text.startswith("+"):
            text = text[1:]
        try:
            number = float(text)
        except ValueError:
            return None
        if negative_parenthesized:
            number = -abs(number)
    if isinstance(number, float) and not math.isfinite(number):
        return None
    if integer:
        if isinstance(number, float) and not number.is_integer():
            return None
        return int(number)
    return number


def _parse_date(value: Any, *, timezone: str = "UTC") -> str | None:
    if isinstance(value, datetime):
        parsed = value
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=ZoneInfo(timezone or "UTC"))
        return parsed.isoformat()
    text = unicodedata.normalize("NFKC", str(value)).strip()
    if not text:
        return None
    if re.fullmatch(r"[+-]?\d+(?:\.\d+)?", text):
        return None
    iso_candidate = text.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(iso_candidate)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=ZoneInfo(timezone or "UTC"))
        return parsed.isoformat()
    except ValueError:
        pass
    for pattern in _DATE_PATTERNS:
        try:
            parsed = datetime.strptime(text, pattern)
            return parsed.replace(
                tzinfo=ZoneInfo(timezone or "UTC")
            ).isoformat()
        except ValueError:
            continue
    return None


def _convert_value(
    value: Any,
    *,
    field: str,
    config: dict[str, Any],
) -> tuple[Any, list[dict[str, Any]]]:
    issues: list[dict[str, Any]] = []
    result = value
    if isinstance(result, str):
        result = _normalize_text(result, config)
        if config.get("empty_to_null") and result.casefold() in _blank_set(config):
            result = None

    identifier_fields = {
        str(item).casefold()
        for item in (config.get("identifier_fields") or [])
        if str(item).strip()
    }
    if (
        result is not None
        and field.casefold() in identifier_fields
        and not isinstance(result, str)
    ):
        if isinstance(result, bool):
            result = "true" if result else "false"
        elif isinstance(result, (dict, list)):
            result = json.dumps(result, ensure_ascii=False, separators=(",", ":"))
        else:
            result = str(result)

    expected_type = str(
        (config.get("field_types") or {}).get(field) or ""
    ).strip().casefold()
    if result is not None and expected_type:
        if expected_type in {"integer", "int"}:
            converted = _parse_number(
                result,
                integer=True,
                strip_currency=bool(config.get("strip_currency", True)),
            )
            if converted is None:
                issues.append(
                    {
                        "code": "type_conversion_failed",
                        "severity": "error",
                        "field": field,
                        "rule": "field_types",
                        "message": f"{field} 无法转换为整数",
                        "value": _short_value(result),
                    }
                )
            else:
                result = converted
        elif expected_type in {"number", "float", "decimal"}:
            converted = _parse_number(
                result,
                integer=False,
                strip_currency=bool(config.get("strip_currency", True)),
            )
            if converted is None:
                issues.append(
                    {
                        "code": "type_conversion_failed",
                        "severity": "error",
                        "field": field,
                        "rule": "field_types",
                        "message": f"{field} 无法转换为数字",
                        "value": _short_value(result),
                    }
                )
            else:
                result = converted
        elif expected_type in {"boolean", "bool"}:
            converted_bool = _parse_boolean(result, config)
            if converted_bool is None:
                issues.append(
                    {
                        "code": "type_conversion_failed",
                        "severity": "error",
                        "field": field,
                        "rule": "field_types",
                        "message": f"{field} 无法转换为布尔值",
                        "value": _short_value(result),
                    }
                )
            else:
                result = converted_bool
        elif expected_type in {"date", "datetime"}:
            converted_date = _parse_date(
                result,
                timezone=str(config.get("timezone") or "UTC"),
            )
            if converted_date is None:
                issues.append(
                    {
                        "code": "type_conversion_failed",
                        "severity": "error",
                        "field": field,
                        "rule": "field_types",
                        "message": f"{field} 无法转换为日期时间",
                        "value": _short_value(result),
                    }
                )
            else:
                result = converted_date

    enum_map = (config.get("enum_maps") or {}).get(field)
    if result is not None and isinstance(enum_map, dict):
        mapped = enum_map.get(str(result), enum_map.get(str(result).casefold()))
        if mapped is not None:
            result = mapped

    return result, issues


def _short_value(value: Any, limit: int = 240) -> Any:
    if isinstance(value, (str, int, float, bool)) or value is None:
        if isinstance(value, str) and len(value) > limit:
            return value[: limit - 3] + "..."
        return value
    try:
        serialized = json.dumps(value, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        serialized = str(value)
    return serialized[:limit] + ("..." if len(serialized) > limit else "")


def _normalized_name(value: str) -> str:
    text = str(value or "")
    text = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", text)
    text = re.sub(r"(?<=[A-Z])(?=[A-Z][a-z])", "_", text)
    text = unicodedata.normalize("NFKC", text).strip().casefold()
    return re.sub(r"[^0-9a-z\u4e00-\u9fff]+", "_", text).strip("_")


def _name_has(name: str, tokens: tuple[str, ...]) -> bool:
    normalized = _normalized_name(name)
    segments = set(normalized.split("_"))
    return any(token == normalized or token in segments for token in tokens)


def _is_identifier_field(name: str) -> bool:
    normalized = _normalized_name(name)
    if not normalized:
        return False
    if normalized in _IDENTIFIER_EXACT:
        return True
    if normalized.endswith(_IDENTIFIER_SUFFIXES):
        return True
    return any(token in normalized for token in _IDENTIFIER_CHINESE)


def _is_nested_field(name: str) -> bool:
    text = str(name or "")
    return "." in text or "[" in text or text.startswith("@")


def _is_enum_field(name: str) -> bool:
    return _name_has(name, _ENUM_TOKENS) or any(
        token in str(name or "") for token in _ENUM_CHINESE
    )


def _is_required_core_field(name: str) -> bool:
    normalized = _normalized_name(name)
    if normalized in {"name", "title", "status", "state", "type", "owner"}:
        return True
    if normalized.endswith(("_name", "_title", "_status", "_state", "_type")):
        return True
    return _name_has(name, _REQUIRED_CORE_TOKENS) or any(
        token in str(name or "") for token in _REQUIRED_CORE_CHINESE
    )


def _is_date_hint(name: str) -> bool:
    normalized = _normalized_name(name)
    segments = normalized.split("_")
    raw_name = str(name or "").strip()
    return (
        normalized.endswith(("_at", "_date", "_time", "_datetime", "_timestamp"))
        or normalized in _DATE_HINT_TOKENS
        or bool(segments and segments[-1] in _DATE_STEM_TOKENS)
        or raw_name.endswith(_DATE_CHINESE_SUFFIXES)
    )


def _is_numeric_hint(name: str) -> bool:
    return _name_has(name, _NUMERIC_TOKENS) or any(
        token in str(name or "") for token in _NUMERIC_CHINESE
    )


def _is_integer_hint(name: str) -> bool:
    normalized = _normalized_name(name)
    return (
        _name_has(name, _INTEGER_TOKENS)
        or normalized.endswith(("_count", "_qty", "_quantity"))
        or any(
            token in str(name or "")
            for token in ("数量", "个数", "人数", "次数")
        )
    )


def _is_nonnegative_hint(name: str) -> bool:
    return _name_has(name, _NONNEGATIVE_TOKENS) or any(
        token in str(name or "") for token in _NONNEGATIVE_CHINESE
    )


def _is_boolean_hint(name: str) -> bool:
    normalized = _normalized_name(name)
    return normalized.startswith(("is_", "has_")) or _name_has(
        name,
        _BOOLEAN_HINTS,
    ) or "是否" in str(name or "")


def _normalized_cell(value: Any, config: dict[str, Any]) -> Any:
    if value is None:
        return None
    if isinstance(value, str):
        cleaned = _normalize_text(value, config)
        if not cleaned or cleaned.casefold() in _blank_set(config):
            return None
        return cleaned
    return value


def _canonical_key_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if math.isfinite(value) and value.is_integer():
            return str(int(value))
        return str(value)
    if value is None:
        return ""
    return str(value).strip().casefold()


def _unique_key_value(
    fields: list[str],
    row: dict[str, Any],
) -> str | None:
    if any(row.get(field) in (None, "") for field in fields):
        return None
    return json.dumps(
        [_canonical_key_value(row.get(field)) for field in fields],
        ensure_ascii=False,
        separators=(",", ":"),
    )


def _payload_hash(payload: dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        ).encode("utf-8")
    ).hexdigest()


def _normalized_reference_payload(
    row: dict[str, Any],
    config: dict[str, Any],
) -> dict[str, Any]:
    cleaned: dict[str, Any] = {}
    seen_names: dict[str, int] = {}
    for raw_key, raw_value in row.items():
        if str(raw_key).startswith("__"):
            continue
        key = _normalize_field_name(
            str(raw_key),
            seen=seen_names,
            config=config,
        )
        value, _ = _convert_value(
            raw_value,
            field=key,
            config=config,
        )
        if value is not None or config.get("keep_null_fields", True):
            cleaned[key] = value
    return cleaned


def _normalize_unique_keys(items: Any) -> list[list[str]]:
    normalized: list[list[str]] = []
    seen: set[tuple[str, ...]] = set()
    for item in items or []:
        if isinstance(item, str):
            fields = [item.strip()] if item.strip() else []
        elif isinstance(item, (list, tuple)):
            fields = [str(value).strip() for value in item if str(value).strip()]
        else:
            continue
        signature = tuple(fields)
        if not fields or signature in seen:
            continue
        seen.add(signature)
        normalized.append(fields)
    return normalized


def _infer_field_types(
    rows: list[dict[str, Any]],
    columns: list[str],
    *,
    config: dict[str, Any],
    field_schema: list[dict[str, Any]] | None,
) -> dict[str, str]:
    schema_types = {
        _normalized_name(str(item.get("name") or "")): str(
            item.get("data_type") or ""
        ).casefold()
        for item in (field_schema or [])
        if isinstance(item, dict)
    }
    inferred: dict[str, str] = {}
    for column in columns:
        if _is_identifier_field(column):
            continue
        values = [
            value
            for row in rows
            if (value := _normalized_cell(row.get(column), config)) is not None
        ]
        if not values:
            continue
        schema_type = schema_types.get(_normalized_name(column), "")
        boolean_hint = _is_boolean_hint(column)
        date_hint = _is_date_hint(column)
        numeric_hint = _is_numeric_hint(column)
        integer_hint = _is_integer_hint(column)
        enum_hint = _is_enum_field(column)
        numerator = len(values)
        declared_boolean = schema_type in {"boolean", "bool"}
        declared_date = schema_type in {"date", "datetime"}
        declared_integer = schema_type in {"integer", "int"}
        declared_number = schema_type in {"number", "float", "decimal"}
        declared_text = schema_type in {
            "string",
            "text",
            "varchar",
            "char",
            "keyword",
        }

        # An explicit textual schema is authoritative. Name hints must not
        # override it and create conversion failures for unit-bearing values.
        if declared_text:
            continue

        if declared_boolean or boolean_hint:
            parsed_bool = sum(
                1
                for item in values
                if _parse_boolean(item, config) is not None
            )
            boolean_ratio = parsed_bool / numerator
            if declared_boolean or boolean_ratio >= 0.6:
                inferred[column] = "boolean"
                continue
            if boolean_hint:
                continue

        if declared_date or date_hint:
            parsed_date = sum(
                1
                for item in values
                if _parse_date(item) is not None
            )
            date_ratio = parsed_date / numerator
            if declared_date or date_ratio >= 0.6:
                inferred[column] = "date" if schema_type == "date" else "datetime"
                continue
            if date_hint:
                continue

        if numeric_hint or declared_integer or declared_number:
            integer_values = sum(
                1
                for item in values
                if _parse_number(
                    item,
                    integer=True,
                    strip_currency=bool(config.get("strip_currency", True)),
                )
                is not None
            )
            number_values = sum(
                1
                for item in values
                if _parse_number(
                    item,
                    integer=False,
                    strip_currency=bool(config.get("strip_currency", True)),
                )
                is not None
            )
            numeric_ratio = number_values / numerator
            if declared_integer:
                inferred[column] = "integer"
            elif declared_number:
                inferred[column] = "number"
            elif enum_hint and numeric_ratio < 0.6:
                # A name such as stock_level contains the numeric token stock,
                # but level is an enum cue. Keep predominantly textual values
                # as text instead of rejecting every row during conversion.
                continue
            elif numeric_ratio < 0.6:
                # Column names such as length/speed may contain units or mixed
                # human-readable text ("64.41公尺", "28节"). Name hints can
                # only choose a numeric subtype; they must not turn mostly
                # non-numeric data into a type-conversion failure.
                continue
            elif integer_hint and integer_values / numerator >= 0.6:
                inferred[column] = "integer"
            elif integer_hint and number_values > 0:
                inferred[column] = "number"
            elif integer_hint and number_values == 0:
                inferred[column] = "integer"
            else:
                inferred[column] = "number"
    return inferred


def _normalized_key_rows(
    rows: list[dict[str, Any]],
    fields: list[str],
    *,
    config: dict[str, Any],
) -> list[tuple[Any, ...]]:
    values: list[tuple[Any, ...]] = []
    for row in rows:
        normalized = tuple(
            _normalized_cell(row.get(field), config) for field in fields
        )
        if any(item in (None, "") for item in normalized):
            continue
        values.append(
            tuple(_canonical_key_value(item) for item in normalized)
        )
    return values


def _infer_unique_keys(
    rows: list[dict[str, Any]],
    columns: list[str],
    *,
    config: dict[str, Any],
    primary_key_fields: list[str] | None,
) -> list[list[str]]:
    keys: list[list[str]] = []
    seen: set[tuple[str, ...]] = set()

    def add(fields: list[str]) -> None:
        signature = tuple(fields)
        if fields and signature not in seen:
            seen.add(signature)
            keys.append(fields)

    if primary_key_fields:
        add(primary_key_fields)
    for fields in _normalize_unique_keys(config.get("unique_keys")):
        add(fields)

    identifier_columns = [
        column
        for column in columns
        if _is_identifier_field(column) and not _is_nested_field(column)
    ]
    selected_singles: set[str] = {
        fields[0] for fields in keys if len(fields) == 1
    }

    for column in identifier_columns:
        if column in selected_singles:
            continue
        values = _normalized_key_rows(rows, [column], config=config)
        if len(values) < 2:
            continue
        distinct = len(set(values))
        if distinct >= 2 and distinct / len(values) >= 0.9:
            add([column])
            selected_singles.add(column)

    remaining = [
        column
        for column in identifier_columns
        if column not in selected_singles
    ]
    if len(remaining) >= 2:
        for left_index, left in enumerate(remaining):
            for right in remaining[left_index + 1 :]:
                values = _normalized_key_rows(
                    rows,
                    [left, right],
                    config=config,
                )
                if len(values) < 3:
                    continue
                distinct = len(set(values))
                if distinct >= 2 and distinct / len(values) >= 0.9:
                    add([left, right])
    return keys


def _time_role(field: str) -> str:
    if _name_has(
        field,
        (
            "sign",
            "signed",
            "deliver",
            "delivered",
            "complete",
            "completed",
            "finish",
            "finished",
            "resolve",
            "resolved",
            "close",
            "closed",
            "end",
            "ended",
        ),
    ) or any(
        token in str(field or "")
        for token in ("签收", "送达", "完成", "解决", "关闭", "结束")
    ):
        return "end"
    if _name_has(
        field,
        (
            "ship",
            "shipped",
            "dispatch",
            "dispatched",
            "depart",
            "departed",
        ),
    ) or any(
        token in str(field or "")
        for token in ("发货", "出库", "离开")
    ):
        return "ship"
    if _name_has(
        field,
        ("create", "created", "start", "started", "order", "ordered", "open", "opened"),
    ) or any(
        token in str(field or "")
        for token in ("创建", "开始", "下单", "打开")
    ):
        return "start"
    if _name_has(field, ("update", "updated")) or "更新" in str(field or ""):
        return "update"
    return ""


def _completion_tokens(field: str) -> dict[str, Any]:
    if _name_has(
        field,
        ("sign", "signed", "deliver", "delivered", "signature"),
    ) or "签收" in str(field or "") or "送达" in str(field or ""):
        return {
            "contains_any": [
                "签收",
                "送达",
                "signed",
                "delivered",
                "completed",
                "已完成",
            ]
        }
    return {
        "contains_any": [
            "已解决",
            "已关闭",
            "已完成",
            "resolved",
            "closed",
            "completed",
            "finished",
            "done",
        ]
    }


def _infer_cross_field_rules(
    columns: list[str],
    field_types: dict[str, str],
    *,
    reference_rows: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    rules: list[dict[str, Any]] = []
    seen: set[str] = set()

    def add(rule: dict[str, Any]) -> None:
        signature = json.dumps(
            rule,
            ensure_ascii=False,
            sort_keys=True,
            default=str,
        )
        if signature not in seen:
            seen.add(signature)
            rules.append(rule)

    date_fields = [
        field
        for field in columns
        if field_types.get(field) in {"date", "datetime"}
    ]
    status_field = next(
        (
            field
            for field in columns
            if _normalized_name(field) in {"status", "state"}
            or "status" in _normalized_name(field)
            or "状态" in str(field or "")
        ),
        "",
    )
    for field in date_fields:
        role = _time_role(field)
        if role == "end":
            if status_field:
                condition = {
                    "field": status_field,
                    **_completion_tokens(field),
                }
                add(
                    {
                        "type": "required_when",
                        "when": condition,
                        "required": [field],
                        "code": "cross_field_required_missing",
                        "message": (
                            f"{status_field} 已完成时，{field} 不能为空"
                        ),
                    }
                )
                add(
                    {
                        "type": "forbidden_when",
                        "when": {
                            "field": status_field,
                            "not_contains_any": condition["contains_any"],
                        },
                        "forbidden": [field],
                        "code": "cross_field_forbidden_value",
                        "message": (
                            f"{status_field} 未完成时，{field} 应为空"
                        ),
                    }
                )
            for earlier in date_fields:
                earlier_role = _time_role(earlier)
                if earlier == field:
                    continue
                if earlier_role in {"start", "ship", "update"} and (
                    earlier_role != "update" or "created" in earlier
                ):
                    add(
                        {
                            "type": "date_order",
                            "left": earlier,
                            "op": "<=",
                            "right": field,
                            "code": "cross_field_time_order_invalid",
                            "message": f"{field} 不能早于 {earlier}",
                        }
                    )
    if "created_at" in date_fields and "updated_at" in date_fields:
        add(
            {
                "type": "date_order",
                "left": "created_at",
                "op": "<=",
                "right": "updated_at",
                "code": "cross_field_time_order_invalid",
                "message": "updated_at 不能早于 created_at",
            }
        )

    numeric_fields = [
        field
        for field in columns
        if field_types.get(field) in {"integer", "number"}
    ]
    available = next(
        (
            field
            for field in numeric_fields
            if "available" in _normalized_name(field)
            or "可用" in str(field or "")
        ),
        "",
    )
    reserved = next(
        (
            field
            for field in numeric_fields
            if any(
                token in _normalized_name(field)
                for token in ("reserved", "allocated", "locked", "used")
            )
            or any(token in str(field or "") for token in ("预占", "占用", "已用"))
        ),
        "",
    )
    if available and reserved and available != reserved:
        add(
            {
                "type": "compare",
                "left": available,
                "op": ">=",
                "right": reserved,
                "allow_left_zero": True,
                "code": "cross_field_compare_invalid",
                "message": f"{available} 不能小于 {reserved}",
            }
        )
    if not reference_rows:
        return rules
    supported: list[dict[str, Any]] = []
    for rule in rules:
        if any(
            _cross_field_issues(
                row,
                {"cross_field_rules": [rule]},
            )
            for row in reference_rows
            if isinstance(row, dict)
        ):
            if rule.get("type") != "compare":
                continue
            continue
        supported.append(rule)
    return supported


def infer_cleaning_rules(
    rows: list[dict[str, Any]],
    *,
    config: dict[str, Any],
    field_schema: list[dict[str, Any]] | None = None,
    primary_key_fields: list[str] | None = None,
    reference_rows: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Fill safe deterministic cleaning rules when explicit rules are absent."""
    effective = _merge_rules(config, {})
    if not effective.get("auto_infer_rules", True) or not rows:
        return effective

    columns: list[str] = []
    seen_columns: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        for raw_key in row:
            key = str(raw_key)
            if not key or key.startswith("__") or key in seen_columns:
                continue
            seen_columns.add(key)
            columns.append(key)
    if not columns:
        return effective

    field_types = _infer_field_types(
        rows,
        columns,
        config=effective,
        field_schema=field_schema,
    )
    effective["field_types"] = {
        **field_types,
        **dict(effective.get("field_types") or {}),
    }
    inferred_types = effective["field_types"]

    primary_fields = [
        str(item).strip()
        for item in (primary_key_fields or [])
        if str(item).strip()
    ]
    effective["primary_key_fields"] = primary_fields
    configured_unique_keys = _normalize_unique_keys(
        effective.get("unique_keys")
    )
    unique_keys = _infer_unique_keys(
        rows,
        columns,
        config=effective,
        primary_key_fields=primary_fields,
    )
    effective["unique_keys"] = _normalize_unique_keys(unique_keys)
    configured_signatures = {
        tuple(fields) for fields in configured_unique_keys
    }
    effective["inferred_unique_keys"] = [
        list(fields)
        for fields in effective["unique_keys"]
        if tuple(fields) not in configured_signatures
    ]

    required_fields = list(effective.get("required_fields") or [])
    inferred_required: list[str] = []
    minimum_rows = max(1, int(effective.get("min_inference_rows") or 3))
    for column in columns:
        non_empty = sum(
            1
            for row in rows
            if _normalized_cell(row.get(column), effective) is not None
        )
        ratio = non_empty / len(rows)
        if _is_identifier_field(column) and not _is_nested_field(column):
            inferred_required.append(column)
        elif _is_required_core_field(column) and non_empty >= minimum_rows:
            # Inferred required means "observed complete in this sample".
            # A field with any null cannot safely be made mandatory by name
            # heuristics; explicit required rules remain supported.
            if ratio >= 1.0:
                inferred_required.append(column)
    for fields in effective["unique_keys"]:
        inferred_required.extend(
            field for field in fields if field in seen_columns
        )
    effective["required_fields"] = list(
        dict.fromkeys(
            [
                str(item)
                for item in [*required_fields, *inferred_required]
                if str(item).strip()
            ]
        )
    )

    field_rules = {
        str(field): dict(rules)
        for field, rules in (effective.get("field_rules") or {}).items()
        if isinstance(rules, dict)
    }
    for field, data_type in inferred_types.items():
        if (
            data_type in {"integer", "number"}
            and _is_nonnegative_hint(field)
        ):
            field_rules.setdefault(field, {}).setdefault("min", 0)
    effective["field_rules"] = field_rules

    existing_cross_rules = list(effective.get("cross_field_rules") or [])
    inferred_cross_rules = _infer_cross_field_rules(
        columns,
        inferred_types,
        reference_rows=reference_rows,
    )
    cross_rules: list[dict[str, Any]] = []
    seen_cross: set[str] = set()
    for rule in [*existing_cross_rules, *inferred_cross_rules]:
        if not isinstance(rule, dict):
            continue
        signature = json.dumps(
            rule,
            ensure_ascii=False,
            sort_keys=True,
            default=str,
        )
        if signature in seen_cross:
            continue
        seen_cross.add(signature)
        cross_rules.append(dict(rule))
    effective["cross_field_rules"] = cross_rules

    enum_values = {
        str(field): list(values)
        for field, values in (effective.get("enum_values") or {}).items()
        if isinstance(values, (list, tuple, set))
    }
    enum_common_values = {
        str(field): list(values)
        for field, values in (effective.get("enum_common_values") or {}).items()
        if isinstance(values, (list, tuple, set))
    }
    for column in columns:
        if not _is_enum_field(column) or column in enum_values:
            continue
        incoming_counts = Counter(
            str(value)
            for row in rows
            if (value := _normalized_cell(row.get(column), effective)) is not None
        )
        reference_counts = Counter(
            str(value)
            for row in (reference_rows or [])
            if (value := _normalized_cell(row.get(column), effective)) is not None
        )
        if reference_counts and len(reference_counts) <= 50:
            enum_common_values[column] = sorted(reference_counts)
        elif sum(incoming_counts.values()) >= 8 and 2 <= len(incoming_counts) <= 20:
            frequent = sorted(
                value
                for value, count in incoming_counts.items()
                if count >= 2
            )
            if len(frequent) >= 2:
                enum_common_values[column] = frequent
    effective["enum_values"] = enum_values
    effective["enum_common_values"] = enum_common_values
    return effective


def _condition_matches(
    row: dict[str, Any],
    condition: dict[str, Any],
) -> bool:
    field = str(condition.get("field") or "")
    if not field:
        return False
    raw = row.get(field)
    text = str(raw or "").strip()
    folded = text.casefold()

    def matches_option(expected: Any) -> bool:
        return folded == str(expected or "").strip().casefold()

    if "equals" in condition:
        return matches_option(condition.get("equals"))
    if isinstance(condition.get("in"), list):
        return any(matches_option(item) for item in condition["in"])
    if isinstance(condition.get("not_in"), list):
        return all(not matches_option(item) for item in condition["not_in"])
    if isinstance(condition.get("contains_any"), list):
        return any(
            str(item).casefold() in folded
            for item in condition["contains_any"]
        )
    if isinstance(condition.get("not_contains_any"), list):
        return all(
            str(item).casefold() not in folded
            for item in condition["not_contains_any"]
        )
    if condition.get("empty") is True:
        return raw in (None, "", [], {})
    if condition.get("nonempty") is True:
        return raw not in (None, "", [], {})
    return False


def _comparison_value(value: Any) -> Any:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text:
        return None
    number = _parse_number(text, integer=False)
    if number is not None:
        return float(number)
    parsed_date = _parse_date(text)
    if parsed_date is not None:
        try:
            parsed = datetime.fromisoformat(parsed_date)
        except ValueError:
            return None
        return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
    return text.casefold()


def _cross_field_issues(
    row: dict[str, Any],
    config: dict[str, Any],
) -> list[dict[str, Any]]:
    issues: list[dict[str, Any]] = []
    for rule in config.get("cross_field_rules") or []:
        if not isinstance(rule, dict):
            continue
        rule_type = str(rule.get("type") or "").strip().lower()
        code = str(rule.get("code") or "cross_field_invalid")
        message = str(rule.get("message") or "跨字段校验失败")
        if rule_type in {"compare", "date_order"}:
            left_field = str(rule.get("left") or "")
            right_field = str(rule.get("right") or "")
            left = _comparison_value(row.get(left_field))
            right = _comparison_value(row.get(right_field))
            if left is None or right is None:
                continue
            if type(left) is not type(right):
                try:
                    left_value = float(left)
                    right_value = float(right)
                except (TypeError, ValueError):
                    continue
            else:
                left_value = left
                right_value = right
            if (
                rule.get("allow_left_zero")
                and isinstance(left_value, (int, float))
                and not isinstance(left_value, bool)
                and left_value == 0
            ):
                continue
            op = _OPERATORS.get(str(rule.get("op") or "<="))
            if op is None:
                continue
            try:
                valid = op(left_value, right_value)
            except TypeError:
                continue
            if not valid:
                issues.append(
                    {
                        "code": code,
                        "severity": str(rule.get("severity") or "error"),
                        "field": f"{left_field},{right_field}",
                        "rule": f"cross_field_rules.{rule_type}",
                        "message": message,
                        "value": {
                            left_field: _short_value(row.get(left_field)),
                            right_field: _short_value(row.get(right_field)),
                        },
                    }
                )
        elif rule_type == "required_when":
            condition = rule.get("when")
            if not isinstance(condition, dict) or not _condition_matches(
                row,
                condition,
            ):
                continue
            for field in rule.get("required") or []:
                if row.get(field) in (None, "", [], {}):
                    issues.append(
                        {
                            "code": code,
                            "severity": str(rule.get("severity") or "error"),
                            "field": str(field),
                            "rule": "cross_field_rules.required_when",
                            "message": message,
                        }
                    )
        elif rule_type == "forbidden_when":
            condition = rule.get("when")
            if not isinstance(condition, dict) or not _condition_matches(
                row,
                condition,
            ):
                continue
            for field in rule.get("forbidden") or []:
                if row.get(field) not in (None, "", [], {}):
                    issues.append(
                        {
                            "code": code,
                            "severity": str(rule.get("severity") or "error"),
                            "field": str(field),
                            "rule": "cross_field_rules.forbidden_when",
                            "message": message,
                            "value": _short_value(row.get(field)),
                        }
                    )
    return issues


def _validate_row(
    row: dict[str, Any],
    config: dict[str, Any],
    reference_values: dict[str, set[str]] | None = None,
) -> list[dict[str, Any]]:
    issues: list[dict[str, Any]] = []
    required = [
        str(item) for item in (config.get("required_fields") or []) if str(item)
    ]
    for field in required:
        if row.get(field) in (None, ""):
            issues.append(
                {
                    "code": "required_field_missing",
                    "severity": "error",
                    "field": field,
                    "rule": "required_fields",
                    "message": f"必填字段 {field} 为空",
                }
            )
    enum_values = config.get("enum_values") or {}
    enum_common_values = config.get("enum_common_values") or {}
    foreign_keys = config.get("foreign_keys") or {}
    field_rules = config.get("field_rules") or {}
    for field, value in row.items():
        if value is None:
            continue
        allowed = enum_values.get(field)
        if isinstance(allowed, list) and not any(
            _canonical_key_value(value) == _canonical_key_value(item)
            for item in allowed
        ):
            issues.append(
                {
                    "code": "enum_value_invalid",
                    "severity": "error",
                    "field": field,
                    "rule": "enum_values",
                    "message": f"{field} 的值 {value!r} 不在允许枚举中",
                    "value": _short_value(value),
                }
            )
        common = enum_common_values.get(field)
        if (
            field not in enum_values
            and isinstance(common, list)
            and not any(
                _canonical_key_value(value) == _canonical_key_value(item)
                for item in common
            )
        ):
            issues.append(
                {
                    "code": "enum_value_rare",
                    "severity": "warning",
                    "field": field,
                    "rule": "enum_common_values",
                    "message": (
                        f"{field} 的值 {value!r} 属于低频值，请确认是否为异常枚举"
                    ),
                    "value": _short_value(value),
                }
            )
        foreign_key_rule = foreign_keys.get(field)
        if (
            isinstance(foreign_key_rule, dict)
            and reference_values is not None
            and str(field) in reference_values
            and value not in (None, "")
        ):
            expected_values = reference_values[str(field)]
            if _canonical_key_value(value) not in expected_values:
                issues.append(
                    {
                        "code": "foreign_key_violation",
                        "severity": "error",
                        "field": field,
                        "rule": "foreign_keys",
                        "message": (
                            f"{field}={value!r} 在引用表 "
                            f"{foreign_key_rule.get('table') or ''} 中不存在"
                        ),
                        "value": _short_value(value),
                        "reference": {
                            "table": foreign_key_rule.get("table") or "",
                            "column": foreign_key_rule.get("column") or "",
                        },
                    }
                )
        rules = field_rules.get(field)
        if not isinstance(rules, dict):
            continue
        text = str(value)
        min_length = rules.get("min_length")
        max_length = rules.get("max_length")
        if isinstance(min_length, int) and len(text) < min_length:
            issues.append(
                {
                    "code": "min_length_invalid",
                    "severity": "error",
                    "field": field,
                    "rule": "field_rules.min_length",
                    "message": f"{field} 长度小于 {min_length}",
                    "value": _short_value(value),
                }
            )
        if isinstance(max_length, int) and len(text) > max_length:
            issues.append(
                {
                    "code": "max_length_invalid",
                    "severity": "error",
                    "field": field,
                    "rule": "field_rules.max_length",
                    "message": f"{field} 长度超过 {max_length}",
                    "value": _short_value(value),
                }
            )
        pattern = rules.get("pattern")
        if pattern and re.fullmatch(str(pattern), text) is None:
            issues.append(
                {
                    "code": "pattern_invalid",
                    "severity": "error",
                    "field": field,
                    "rule": "field_rules.pattern",
                    "message": f"{field} 不匹配格式 {pattern}",
                    "value": _short_value(value),
                }
            )
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            minimum = rules.get("min")
            maximum = rules.get("max")
            if isinstance(minimum, (int, float)) and value < minimum:
                issues.append(
                    {
                        "code": "range_min_invalid",
                        "severity": "error",
                        "field": field,
                        "rule": "field_rules.min",
                        "message": f"{field} 小于最小值 {minimum}",
                        "value": value,
                    }
                )
            if isinstance(maximum, (int, float)) and value > maximum:
                issues.append(
                    {
                        "code": "range_max_invalid",
                        "severity": "error",
                        "field": field,
                        "rule": "field_rules.max",
                        "message": f"{field} 大于最大值 {maximum}",
                        "value": value,
                    }
                )
    issues.extend(_cross_field_issues(row, config))
    return issues


def clean_records(
    rows: list[dict[str, Any]],
    *,
    config: dict[str, Any],
    raw_rows: list[dict[str, Any]] | None = None,
    reference_values: dict[str, set[str]] | None = None,
    reference_rows: list[dict[str, Any]] | None = None,
) -> CleaningResult:
    """Apply the shared deterministic cleaning/validation framework."""
    raw_rows = raw_rows or rows
    cleaned_rows: list[dict[str, Any]] = []
    aligned_raw_rows: list[dict[str, Any]] = []
    rejected_rows: list[dict[str, Any]] = []
    change_samples: list[dict[str, Any]] = []
    rule_impacts: dict[str, int] = {}
    seen_duplicates: set[str] = set()
    changed_fields = 0
    warning_count = 0
    skipped_empty_rows = 0
    duplicate_rows = 0
    rejected_row_count = 0
    null_field_count = 0
    type_conversion_count = 0
    reject_invalid = bool(config.get("reject_invalid_rows", True))
    unique_keys = _normalize_unique_keys(config.get("unique_keys"))
    primary_key_groups = {
        tuple(
            str(field).strip()
            for field in (config.get("primary_key_fields") or [])
            if str(field).strip()
        )
    }
    primary_key_groups.discard(())
    primary_key_group = next(iter(primary_key_groups), ())
    inferred_unique_groups = {
        tuple(str(field) for field in fields)
        for fields in (config.get("inferred_unique_keys") or [])
        if isinstance(fields, (list, tuple))
    }
    seen_unique_rows: dict[tuple[tuple[str, ...], str], str] = {}
    reference_unique_rows: dict[
        tuple[tuple[str, ...], str],
        list[tuple[str, str | None]],
    ] = {}
    for reference_row in reference_rows or []:
        if not isinstance(reference_row, dict):
            continue
        normalized_reference = _normalized_reference_payload(
            reference_row,
            config,
        )
        if not normalized_reference:
            continue
        reference_hash = _payload_hash(normalized_reference)
        reference_primary = (
            _unique_key_value(list(primary_key_group), normalized_reference)
            if primary_key_group
            else None
        )
        for key_fields in unique_keys:
            key_group = tuple(key_fields)
            if key_group in primary_key_groups:
                continue
            if (
                not primary_key_groups
                and key_group in inferred_unique_groups
            ):
                continue
            key_value = _unique_key_value(key_fields, normalized_reference)
            if key_value is None:
                continue
            reference_unique_rows.setdefault(
                (key_group, key_value),
                [],
            ).append((reference_hash, reference_primary))

    for row_index, source_row in enumerate(rows):
        if not isinstance(source_row, dict):
            continue
        original_snapshot = json.loads(
            json.dumps(source_row, ensure_ascii=False, default=str)
        )
        seen_names: dict[str, int] = {}
        cleaned: dict[str, Any] = {}
        row_issues: list[dict[str, Any]] = []
        row_changed = 0
        source_field_map: dict[str, str] = {}
        for raw_key, raw_value in source_row.items():
            if str(raw_key).startswith("__"):
                continue
            key = _normalize_field_name(
                str(raw_key),
                seen=seen_names,
                config=config,
            )
            source_field_map[key] = str(raw_key)
            if key != str(raw_key):
                rule_impacts["field_name"] = rule_impacts.get("field_name", 0) + 1
                row_changed += 1
            value, issues = _convert_value(
                raw_value,
                field=key,
                config=config,
            )
            if value is None:
                null_field_count += 1
            expected_type = str(
                (config.get("field_types") or {}).get(key) or ""
            ).strip().casefold()
            if (
                value is not None
                and value != raw_value
                and expected_type
                in {
                    "integer",
                    "int",
                    "number",
                    "float",
                    "decimal",
                    "boolean",
                    "bool",
                    "date",
                    "datetime",
                }
            ):
                type_conversion_count += 1
            if value != raw_value:
                row_changed += 1
                rule_impacts["value_transform"] = (
                    rule_impacts.get("value_transform", 0) + 1
                )
            row_issues.extend(issues)
            if value is not None or config.get("keep_null_fields", True):
                cleaned[key] = value

        if config.get("drop_empty_rows", True) and not any(
            value not in (None, "", [], {}) for value in cleaned.values()
        ):
            skipped_empty_rows += 1
            rule_impacts["empty_row"] = rule_impacts.get("empty_row", 0) + 1
            continue

        row_issues.extend(
            _validate_row(
                cleaned,
                config,
                reference_values=reference_values,
            )
        )
        row_hash = _payload_hash(cleaned)
        for key_fields in unique_keys:
            key_group = tuple(key_fields)
            key_value = _unique_key_value(key_fields, cleaned)
            if key_value is None:
                continue
            conflict_scope = ""
            stored_hash = seen_unique_rows.get((key_group, key_value))
            if stored_hash is not None and stored_hash != row_hash:
                conflict_scope = "当前文件"
            if (
                not conflict_scope
                and key_group not in primary_key_groups
                and not (
                    not primary_key_groups
                    and key_group in inferred_unique_groups
                )
            ):
                incoming_primary = (
                    _unique_key_value(list(primary_key_group), cleaned)
                    if primary_key_group
                    else None
                )
                for reference_hash, reference_primary in (
                    reference_unique_rows.get((key_group, key_value)) or []
                ):
                    same_record = (
                        incoming_primary is not None
                        and reference_primary == incoming_primary
                    )
                    if not same_record and reference_hash != row_hash:
                        conflict_scope = "已有目标表记录"
                        break
            if conflict_scope:
                row_issues.append(
                    {
                        "code": "unique_key_conflict",
                        "severity": "error",
                        "field": ",".join(key_fields),
                        "rule": "unique_keys",
                        "message": (
                            f"唯一键 {'+'.join(key_fields)}={key_value}"
                            f" 在{conflict_scope}中对应了不同内容"
                        ),
                        "conflict_scope": conflict_scope,
                        "value": [
                            _short_value(cleaned.get(field))
                            for field in key_fields
                        ],
                    }
                )
        error_issues = [
            issue for issue in row_issues if issue["severity"] == "error"
        ]
        warning_issues = [
            issue for issue in row_issues if issue["severity"] != "error"
        ]
        warning_count += len(warning_issues)
        if error_issues:
            if reject_invalid:
                rejected_row_count += 1
                raw_value = (
                    raw_rows[row_index]
                    if row_index < len(raw_rows)
                    else original_snapshot
                )
                if len(rejected_rows) < _MAX_REJECTED_DETAIL:
                    rejected_rows.append(
                        {
                            "row_number": row_index + 1,
                            "raw": _short_value(raw_value, TEXT_PREVIEW_MAX_CHARS),
                            "cleaned": _short_value(cleaned, TEXT_PREVIEW_MAX_CHARS),
                            "errors": error_issues,
                        }
                    )
                for issue in error_issues:
                    rule_name = str(issue.get("rule") or issue["code"])
                    rule_impacts[rule_name] = rule_impacts.get(rule_name, 0) + 1
                continue
            rule_impacts["row_validation_warning"] = (
                rule_impacts.get("row_validation_warning", 0) + 1
            )
            warning_issues.extend(error_issues)
            warning_count += len(error_issues)

        if config.get("deduplicate_rows", True):
            if row_hash in seen_duplicates:
                duplicate_rows += 1
                rule_impacts["duplicate_row"] = (
                    rule_impacts.get("duplicate_row", 0) + 1
                )
                continue
            seen_duplicates.add(row_hash)

        changed_fields += row_changed
        cleaned_rows.append(cleaned)
        aligned_raw_rows.append(
            raw_rows[row_index]
            if row_index < len(raw_rows)
            else original_snapshot
        )
        for key_fields in unique_keys:
            key_value = _unique_key_value(key_fields, cleaned)
            if key_value is None:
                continue
            seen_unique_rows[(tuple(key_fields), key_value)] = row_hash
        if row_changed and len(change_samples) < _MAX_CHANGE_SAMPLES:
            changes = {
                key: {
                    "before": _short_value(
                        source_row.get(source_field_map.get(key, key))
                    ),
                    "after": value,
                }
                for key, value in cleaned.items()
                if source_row.get(source_field_map.get(key, key)) != value
            }
            change_samples.append(
                {
                    "row_number": row_index + 1,
                    "before": _short_value(original_snapshot),
                    "after": _short_value(cleaned),
                    "changed": changes,
                }
            )

    rule_version = cleaning_rule_version(config)
    stats = {
        "input_rows": len(rows),
        "output_rows": len(cleaned_rows),
        "changed_fields": changed_fields,
        "warning_count": warning_count,
        "rejected_count": rejected_row_count,
        "skipped_empty_rows": skipped_empty_rows,
        "duplicate_rows": duplicate_rows,
        "null_field_count": null_field_count,
        "type_conversion_count": type_conversion_count,
        "unique_key_count": len(unique_keys),
        "rule_impacts": rule_impacts,
        "rule_version": rule_version,
        "rejected_truncated": len(rejected_rows) >= _MAX_REJECTED_DETAIL,
    }
    return CleaningResult(
        rows=cleaned_rows,
        raw_rows=aligned_raw_rows,
        rejected_rows=rejected_rows,
        change_samples=change_samples,
        stats=stats,
        config=config,
        rule_version=rule_version,
    )


def _normalize_fullwidth_alphanumerics(text: str) -> str:
    output: list[str] = []
    for char in text:
        code = ord(char)
        if (
            0xFF10 <= code <= 0xFF19
            or 0xFF21 <= code <= 0xFF3A
            or 0xFF41 <= code <= 0xFF5A
        ):
            output.append(unicodedata.normalize("NFKC", char))
        else:
            output.append(char)
    return "".join(output)


def _valid_date_text(year: str, month: str, day: str) -> str | None:
    try:
        parsed = datetime(int(year), int(month), int(day))
    except (TypeError, ValueError):
        return None
    return parsed.strftime("%Y-%m-%d")


def _normalize_dates_in_text(text: str) -> tuple[str, int]:
    replacements = 0

    def replace_range(match: re.Match[str]) -> str:
        nonlocal replacements
        year, month_one, day_one, separator, month_two, day_two = match.groups()
        first = _valid_date_text(year, month_one, day_one)
        second = _valid_date_text(year, month_two, day_two)
        if first is None or second is None:
            return match.group(0)
        replacements += 2
        return f"{first}{separator}{second}"

    normalized = re.sub(
        r"(?<!\d)(\d{4})[/.](\d{1,2})[/.](\d{1,2})"
        r"(\s*[-~—–至]\s*)"
        r"(\d{1,2})[/.](\d{1,2})(?!\d)",
        replace_range,
        text,
    )

    def replace_full_date(match: re.Match[str]) -> str:
        nonlocal replacements
        year, month, day = match.groups()
        formatted = _valid_date_text(year, month, day)
        if formatted is None:
            return match.group(0)
        replacements += 1
        return formatted

    normalized = re.sub(
        r"(?<!\d)(\d{4})[/.](\d{1,2})[/.](\d{1,2})(?!\d)",
        replace_full_date,
        normalized,
    )
    normalized = re.sub(
        r"(?<!\d)(\d{4})年(\d{1,2})月(\d{1,2})日",
        replace_full_date,
        normalized,
    )
    years = Counter(re.findall(r"(?<!\d)(20\d{2})(?!\d)", normalized))
    if len(years) == 1:
        year = next(iter(years))

        def replace_month_day(match: re.Match[str]) -> str:
            nonlocal replacements
            month, day = match.groups()
            formatted = _valid_date_text(year, month, day)
            if formatted is None:
                return match.group(0)
            replacements += 1
            return formatted

        normalized = re.sub(
            r"(?<![\d年-])(\d{1,2})月(\d{1,2})日",
            replace_month_day,
            normalized,
        )
    return normalized, replacements


def _normalize_markdown_table_line(line: str) -> str:
    stripped = line.strip()
    if stripped.count("|") < 2:
        return line
    cells = [cell.strip() for cell in stripped.strip("|").split("|")]
    if not any(cells):
        return line
    return "| " + " | ".join(cells) + " |"


def clean_extracted_text(
    text: str,
    *,
    config: dict[str, Any] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Clean document/OCR text while preserving page/paragraph boundaries."""
    options = dict(config or {})
    normalize_dates = bool(options.get("normalize_dates", True))
    deduplicate_paragraphs = bool(
        options.get("deduplicate_paragraphs", True)
    )
    deduplicate_lines = bool(options.get("deduplicate_lines", False))
    drop_noise_lines = bool(options.get("drop_noise_lines", False))
    normalize_tables = bool(options.get("normalize_markdown_tables", True))

    original_length = len(text)
    normalized = (
        unicodedata.normalize("NFC", text)
        .replace("\r\n", "\n")
        .replace("\r", "\n")
    )
    normalized = _normalize_fullwidth_alphanumerics(normalized)
    normalized = re.sub(r"[\ufeff\x00\u200b-\u200f\u2060]", "", normalized)
    normalized = "".join(
        char
        for char in normalized
        if char in {"\n", "\t"} or unicodedata.category(char)[0] != "C"
    )
    normalized = re.sub(
        r"[ \t]+([，。；：、！？）】》])",
        r"\1",
        normalized,
    )
    normalized = re.sub(r"([（【《])[ \t]+", r"\1", normalized)

    normalized_date_count = 0
    if normalize_dates:
        normalized, normalized_date_count = _normalize_dates_in_text(normalized)

    removed_noise_lines = 0
    removed_duplicate_lines = 0
    normalized_table_lines = 0
    removed_empty_paragraphs = 0
    removed_duplicate_paragraphs = 0
    paragraphs: list[str] = []
    seen_paragraphs: set[str] = set()
    seen_lines: set[str] = set()

    raw_blocks = re.split(r"\n[ \t]*\n+", normalized)
    for block in raw_blocks:
        cleaned_lines: list[str] = []
        for raw_line in block.splitlines():
            line = " ".join(raw_line.split()).strip()
            if not line:
                removed_empty_paragraphs += 1
                continue
            if drop_noise_lines and len(line) <= 4 and not re.search(
                r"[0-9A-Za-z\u4e00-\u9fff]",
                line,
            ):
                removed_noise_lines += 1
                continue
            if deduplicate_lines:
                line_key = line.casefold()
                if line_key in seen_lines:
                    removed_duplicate_lines += 1
                    continue
                seen_lines.add(line_key)
            if normalize_tables and line.count("|") >= 2:
                rewritten = _normalize_markdown_table_line(line)
                if rewritten != line:
                    normalized_table_lines += 1
                line = rewritten
            cleaned_lines.append(line)
        if not cleaned_lines:
            if block.strip():
                removed_empty_paragraphs += 1
            continue
        paragraph = "\n".join(cleaned_lines)
        paragraph_key = " ".join(paragraph.split()).casefold()
        if deduplicate_paragraphs and paragraph_key in seen_paragraphs:
            removed_duplicate_paragraphs += 1
            continue
        seen_paragraphs.add(paragraph_key)
        paragraphs.append(paragraph)

    cleaned = "\n\n".join(paragraphs).strip()
    return cleaned, {
        "input_characters": original_length,
        "output_characters": len(cleaned),
        "removed_characters": max(0, original_length - len(cleaned)),
        "removed_empty_paragraphs": removed_empty_paragraphs,
        "removed_duplicate_paragraphs": removed_duplicate_paragraphs,
        "removed_duplicate_lines": removed_duplicate_lines,
        "removed_noise_lines": removed_noise_lines,
        "normalized_dates": normalized_date_count,
        "normalized_table_lines": normalized_table_lines,
    }
