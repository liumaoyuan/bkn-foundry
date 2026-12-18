# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import hashlib
import html
import json
import re
import unicodedata
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any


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
    "%Y-%m-%d %H:%M:%S",
    "%Y/%m/%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S",
)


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


def _parse_number(value: Any, *, integer: bool) -> int | float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number: int | float = value
    else:
        text = str(value).strip().replace(",", "").replace("，", "")
        if not text:
            return None
        try:
            number = float(text)
        except ValueError:
            return None
    if integer:
        if isinstance(number, float) and not number.is_integer():
            return None
        return int(number)
    return number


def _parse_date(value: Any) -> str | None:
    if isinstance(value, datetime):
        return value.isoformat()
    text = str(value).strip()
    if not text:
        return None
    iso_candidate = text.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(iso_candidate)
        return parsed.isoformat()
    except ValueError:
        pass
    for pattern in _DATE_PATTERNS:
        try:
            parsed = datetime.strptime(text, pattern)
            return parsed.replace(tzinfo=UTC).isoformat()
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

    expected_type = str(
        (config.get("field_types") or {}).get(field) or ""
    ).strip().casefold()
    if result is not None and expected_type:
        if expected_type in {"integer", "int"}:
            converted = _parse_number(result, integer=True)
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
            converted = _parse_number(result, integer=False)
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
            converted_date = _parse_date(result)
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


def _validate_row(
    row: dict[str, Any],
    config: dict[str, Any],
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
    field_rules = config.get("field_rules") or {}
    for field, value in row.items():
        if value is None:
            continue
        allowed = enum_values.get(field)
        if isinstance(allowed, list) and value not in allowed:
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
    return issues


def clean_records(
    rows: list[dict[str, Any]],
    *,
    config: dict[str, Any],
    raw_rows: list[dict[str, Any]] | None = None,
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
    reject_invalid = bool(config.get("reject_invalid_rows", True))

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
        for raw_key, raw_value in source_row.items():
            if str(raw_key).startswith("__"):
                continue
            key = _normalize_field_name(
                str(raw_key),
                seen=seen_names,
                config=config,
            )
            if key != str(raw_key):
                rule_impacts["field_name"] = rule_impacts.get("field_name", 0) + 1
                row_changed += 1
            value, issues = _convert_value(
                raw_value,
                field=key,
                config=config,
            )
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

        row_issues.extend(_validate_row(cleaned, config))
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
                            "raw": _short_value(raw_value, 4000),
                            "cleaned": _short_value(cleaned, 4000),
                            "errors": error_issues,
                        }
                    )
                for issue in error_issues:
                    rule_name = str(issue.get("rule") or issue["code"])
                    rule_impacts[rule_name] = rule_impacts.get(rule_name, 0) + 1
                continue
            warning_issues.extend(error_issues)
            warning_count += len(error_issues)

        if config.get("deduplicate_rows", True):
            duplicate_key = hashlib.sha256(
                json.dumps(
                    cleaned,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                    default=str,
                ).encode("utf-8")
            ).hexdigest()
            if duplicate_key in seen_duplicates:
                duplicate_rows += 1
                rule_impacts["duplicate_row"] = (
                    rule_impacts.get("duplicate_row", 0) + 1
                )
                continue
            seen_duplicates.add(duplicate_key)

        changed_fields += row_changed
        cleaned_rows.append(cleaned)
        aligned_raw_rows.append(
            raw_rows[row_index]
            if row_index < len(raw_rows)
            else original_snapshot
        )
        if row_changed and len(change_samples) < _MAX_CHANGE_SAMPLES:
            changes = {
                key: {"before": _short_value(source_row.get(key)), "after": value}
                for key, value in cleaned.items()
                if source_row.get(key) != value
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


def clean_extracted_text(text: str) -> tuple[str, dict[str, Any]]:
    """Clean document/OCR text while preserving page/paragraph boundaries."""
    original_length = len(text)
    paragraphs: list[str] = []
    for block in text.replace("\r\n", "\n").replace("\r", "\n").split("\n\n"):
        lines = [" ".join(line.split()) for line in block.splitlines()]
        cleaned_lines = [line for line in lines if line]
        if cleaned_lines:
            paragraphs.append("\n".join(cleaned_lines))
    cleaned = "\n\n".join(paragraphs).strip()
    return cleaned, {
        "input_characters": original_length,
        "output_characters": len(cleaned),
        "removed_characters": max(0, original_length - len(cleaned)),
        "removed_empty_paragraphs": sum(
            1 for block in text.split("\n\n") if not block.strip()
        ),
    }
