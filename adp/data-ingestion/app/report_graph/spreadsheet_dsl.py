# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import math
import re
import unicodedata
from typing import Any, Mapping


MAX_TEMPLATE_LENGTH = 500
MAX_CONDITION_LENGTH = 500
MAX_CONDITION_REGEX_LENGTH = 300

_FIELD_PATTERN = re.compile(
    r"(?<!\{)\{(?P<field>[A-Za-z_][A-Za-z0-9_.-]*)"
    r"(?:\|(?P<transform>[a-z_]+))?\}(?!\})"
)
_SUPPORTED_TRANSFORMS = {
    "trim",
    "upper",
    "lower",
    "normalize_space",
    "date",
    "datetime",
    "number",
}
_FIELD_TOKEN = r"(?:[A-Za-z_][A-Za-z0-9_.-]*|\{[A-Za-z_][A-Za-z0-9_.-]*\})"
_EMPTY_PATTERN = re.compile(
    rf"^(?P<field>{_FIELD_TOKEN})\s+is\s+(?P<negated>not\s+)?empty$",
    re.IGNORECASE,
)
_COMPARE_PATTERN = re.compile(
    rf"^(?P<field>{_FIELD_TOKEN})\s*(?P<operator>==|!=)\s*"
    r"(?P<quote>['\"])(?P<value>.*?)(?P=quote)$"
)
_CONTAINS_PATTERN = re.compile(
    rf"^(?P<field>{_FIELD_TOKEN})\s+(?P<negated>not\s+)?contains\s+"
    r"(?P<quote>['\"])(?P<value>.*?)(?P=quote)$",
    re.IGNORECASE,
)
_MATCHES_PATTERN = re.compile(
    rf"^(?P<field>{_FIELD_TOKEN})\s+(?P<negated>not\s+)?matches\s+"
    r"(?P<quote>['\"])(?P<value>.*?)(?P=quote)$",
    re.IGNORECASE,
)


def normalize_header(value: Any) -> str:
    """Normalize a table header for stable alias matching."""

    normalized = unicodedata.normalize("NFKC", str(value or ""))
    return re.sub(r"[\s_\-—–.·/\\]+", "", normalized).casefold()


def header_fingerprint(headers: list[str]) -> str:
    """Return a stable fingerprint for a table header set."""

    normalized = sorted(
        {
            normalize_header(value)
            for value in headers
            if str(value or "").strip()
        }
    )
    return sha256("\n".join(normalized).encode("utf-8")).hexdigest()


def _unescape_template(value: str) -> str:
    return value.replace("{{", "\u0000").replace("}}", "\u0001")


def _escape_template(value: str) -> str:
    return value.replace("\u0000", "{").replace("\u0001", "}")


def template_fields(template: str, *, field_name: str = "template") -> list[str]:
    """Return referenced column names after validating safe template syntax."""

    value = str(template or "")
    if len(value) > MAX_TEMPLATE_LENGTH:
        raise ValueError(f"{field_name} 最长 {MAX_TEMPLATE_LENGTH} 个字符")
    prepared = _unescape_template(value)
    fields: list[str] = []
    for match in _FIELD_PATTERN.finditer(prepared):
        field = match.group("field")
        transform = match.group("transform") or ""
        if transform and transform not in _SUPPORTED_TRANSFORMS:
            raise ValueError(
                f"{field_name} 使用了不支持的转换函数：{transform}"
            )
        fields.append(field)
    leftover = _FIELD_PATTERN.sub("", prepared)
    if "{" in leftover or "}" in leftover:
        raise ValueError(f"{field_name} 包含无效模板占位符")
    return list(dict.fromkeys(fields))


def _date_transform(value: str) -> str:
    text = value.strip()
    if not text:
        return ""
    try:
        return datetime.fromisoformat(text.replace("/", "-")).date().isoformat()
    except ValueError:
        return text


def _datetime_transform(value: str) -> str:
    text = value.strip()
    if not text:
        return ""
    try:
        return datetime.fromisoformat(text.replace("/", "-")).isoformat(
            sep=" ",
            timespec="seconds",
        )
    except ValueError:
        return text


def _number_transform(value: str) -> str:
    text = value.strip()
    if not text:
        return ""
    try:
        number = Decimal(text)
    except InvalidOperation:
        return text
    if not number.is_finite():
        return ""
    rendered = format(number.normalize(), "f")
    return "0" if rendered in {"-0", "+0"} else rendered


def _apply_transform(value: str, transform: str) -> str:
    if transform == "trim":
        return value.strip()
    if transform == "upper":
        return value.upper()
    if transform == "lower":
        return value.lower()
    if transform == "normalize_space":
        return " ".join(value.split())
    if transform == "date":
        return _date_transform(value)
    if transform == "datetime":
        return _datetime_transform(value)
    if transform == "number":
        return _number_transform(value)
    return value


def render_template(template: str, values: Mapping[str, str]) -> str:
    """Render a validated template using only whitelisted transforms."""

    if not template:
        return ""
    prepared = _unescape_template(str(template))

    def replace(match: re.Match[str]) -> str:
        field = match.group("field")
        transform = match.group("transform") or ""
        value = str(values.get(field, "") or "")
        return _apply_transform(value, transform) if transform else value

    rendered = _FIELD_PATTERN.sub(replace, prepared)
    return _escape_template(rendered)


def _safe_regex(pattern: str) -> re.Pattern[str]:
    cleaned = pattern.strip()
    if not cleaned:
        raise ValueError("条件正则不能为空")
    if len(cleaned) > MAX_CONDITION_REGEX_LENGTH:
        raise ValueError(f"条件正则最长 {MAX_CONDITION_REGEX_LENGTH} 个字符")
    if re.search(r"\((?:[^()]|\([^()]*\))*[+*][^()]*\)[+*{]", cleaned):
        raise ValueError("条件正则包含可能导致灾难性回溯的嵌套量词")
    try:
        return re.compile(cleaned)
    except re.error as error:
        raise ValueError(f"条件正则无效：{error}") from error


def _split_condition(expression: str, keyword: str) -> list[str]:
    parts: list[str] = []
    start = 0
    quote = ""
    escaped = False
    lowered = expression.casefold()
    token = f" {keyword.casefold()} "
    index = 0
    while index < len(expression):
        character = expression[index]
        if escaped:
            escaped = False
            index += 1
            continue
        if character == "\\" and quote:
            escaped = True
            index += 1
            continue
        if character in {"'", '"'}:
            if quote == character:
                quote = ""
            elif not quote:
                quote = character
            index += 1
            continue
        if not quote and lowered.startswith(token, index):
            parts.append(expression[start:index].strip())
            start = index + len(token)
            index = start
            continue
        index += 1
    parts.append(expression[start:].strip())
    return [part for part in parts if part]


def _condition_field(raw: str) -> str:
    value = raw.strip()
    if value.startswith("{") and value.endswith("}"):
        value = value[1:-1]
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.-]*", value):
        raise ValueError(f"条件字段无效：{raw}")
    return value


def _validate_term(term: str) -> dict[str, Any]:
    empty = _EMPTY_PATTERN.fullmatch(term)
    if empty:
        return {
            "field": _condition_field(empty.group("field")),
            "operator": "not_empty" if empty.group("negated") else "empty",
        }
    compare = _COMPARE_PATTERN.fullmatch(term)
    if compare:
        return {
            "field": _condition_field(compare.group("field")),
            "operator": compare.group("operator"),
            "value": compare.group("value"),
        }
    contains = _CONTAINS_PATTERN.fullmatch(term)
    if contains:
        return {
            "field": _condition_field(contains.group("field")),
            "operator": "not_contains" if contains.group("negated") else "contains",
            "value": contains.group("value"),
        }
    matches = _MATCHES_PATTERN.fullmatch(term)
    if matches:
        pattern = matches.group("value")
        _safe_regex(pattern)
        return {
            "field": _condition_field(matches.group("field")),
            "operator": "not_matches" if matches.group("negated") else "matches",
            "value": pattern,
        }
    raise ValueError(
        "条件表达式仅支持 is [not] empty、==、!=、[not] contains、[not] matches"
    )


def compile_condition(expression: str | None) -> list[list[dict[str, Any]]]:
    """Compile a safe whitelist condition into DNF terms."""

    value = str(expression or "").strip()
    if not value:
        return []
    if len(value) > MAX_CONDITION_LENGTH:
        raise ValueError(f"条件表达式最长 {MAX_CONDITION_LENGTH} 个字符")
    if "(" in value or ")" in value:
        raise ValueError("条件表达式不支持括号分组")
    or_groups: list[list[dict[str, Any]]] = []
    for or_part in _split_condition(value, "or"):
        and_terms = [
            _validate_term(term)
            for term in _split_condition(or_part, "and")
        ]
        if not and_terms:
            raise ValueError("条件表达式包含空条件")
        or_groups.append(and_terms)
    return or_groups


def evaluate_condition(
    compiled: list[list[dict[str, Any]]],
    values: Mapping[str, str],
) -> bool:
    if not compiled:
        return True

    def evaluate_term(term: dict[str, Any]) -> bool:
        field_value = str(values.get(str(term["field"]), "") or "")
        operator = str(term["operator"])
        expected = str(term.get("value") or "")
        if operator == "empty":
            return not field_value.strip()
        if operator == "not_empty":
            return bool(field_value.strip())
        if operator == "==":
            return field_value.strip() == expected
        if operator == "!=":
            return field_value.strip() != expected
        if operator in {"contains", "not_contains"}:
            matched = expected.casefold() in field_value.casefold()
            return not matched if operator == "not_contains" else matched
        if operator in {"matches", "not_matches"}:
            try:
                matched = bool(_safe_regex(expected).search(field_value))
            except ValueError:
                matched = False
            return not matched if operator == "not_matches" else matched
        return False

    return any(all(evaluate_term(term) for term in group) for group in compiled)


def condition_fields(compiled: list[list[dict[str, Any]]]) -> list[str]:
    fields = [
        str(term["field"])
        for group in compiled
        for term in group
    ]
    return list(dict.fromkeys(fields))


def safe_number(value: Any, *, label: str) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"{label} 必须是数字") from error
    if not math.isfinite(number):
        raise ValueError(f"{label} 必须是有限数字")
    return number
