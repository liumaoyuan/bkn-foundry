# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import json
import math
import re
import unicodedata
from copy import deepcopy
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any


OUTER_READONLY_FIELDS = frozenset(
    {
        "record_id",
        "stable_record_id",
        "fingerprint",
        "record_key",
        "run_id",
        "batch_id",
        "asset_path",
        "source_id",
        "source_object",
        "source_locator",
        "raw_locator",
        "created_at",
        "updated_at",
    }
)

TABLE_RESERVED_FIELDS = frozenset(
    {
        "record_id",
        "stable_record_id",
        "fingerprint",
        "record_key",
        "run_id",
        "batch_id",
        "asset_path",
        "source_id",
        "source_object",
        "source_locator",
        "raw_locator",
    }
)

DOCUMENT_SYSTEM_FIELDS = frozenset(
    {
        "record_type",
        "documentId",
        "fileSha256",
        "chunkIndex",
        "pageNumber",
        "sectionTitle",
        "sectionPath",
        "chunkType",
        "context",
        "filename",
        "size",
        "sha256",
        "text_length",
        "text_truncated",
        "text_preview",
        "artifact_path",
    }
)

OCR_SYSTEM_FIELDS = frozenset(
    {
        "record_type",
        "documentId",
        "page_number",
        "pageIndex",
        "page_count",
        "ocr_engine",
        "ocr_confidence",
        "confidence",
        "blocks",
        "width",
        "height",
        "sha256",
        "fileSha256",
        "source_uri",
        "text_preview",
        "text_length",
        "text_truncated",
    }
)

MEDIA_SYSTEM_FIELDS = frozenset(
    {
        "record_type",
        "mediaId",
        "fileSha256",
        "fileType",
        "mediaType",
        "size",
        "thumbnailPath",
        "previewPath",
        "sourceUri",
    }
)

SUPPORTED_FIELD_TYPES = frozenset(
    {
        "string",
        "integer",
        "number",
        "boolean",
        "date",
        "datetime",
        "json",
        "object",
        "array",
        "unknown",
        "mixed",
    }
)

_TYPE_ALIASES = {
    "str": "string",
    "text": "string",
    "int": "integer",
    "long": "integer",
    "float": "number",
    "double": "number",
    "decimal": "number",
    "bool": "boolean",
    "timestamp": "datetime",
    "date-time": "datetime",
    "dict": "object",
    "list": "array",
}

_DATE_PATTERNS = (
    "%Y/%m/%d",
    "%Y.%m.%d",
    "%Y年%m月%d日",
)

_DATETIME_PATTERNS = (
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%d %H:%M",
    "%Y.%m.%d %H:%M:%S",
    "%Y.%m.%d %H:%M",
    "%Y年%m月%d日 %H:%M:%S",
    "%Y年%m月%d日 %H:%M",
)

_FIELD_NAME_MAX_LENGTH = 128
_STRING_VALUE_MAX_LENGTH = 1_000_000


class RecordValidationError(ValueError):
    """Structured validation error returned by record editing endpoints."""

    def __init__(self, errors: list[dict[str, Any]] | dict[str, Any]) -> None:
        normalized = errors if isinstance(errors, list) else [errors]
        self.errors = [
            {
                "field": str(item.get("field") or ""),
                "value": item.get("value"),
                "expected_type": str(item.get("expected_type") or ""),
                "message": str(item.get("message") or "字段校验失败"),
                "code": str(item.get("code") or "record_validation_failed"),
            }
            for item in normalized
            if isinstance(item, dict)
        ]
        if not self.errors:
            self.errors = [
                {
                    "field": "",
                    "value": None,
                    "expected_type": "",
                    "message": "记录校验失败",
                    "code": "record_validation_failed",
                }
            ]
        super().__init__("；".join(item["message"] for item in self.errors))

    def payload(self) -> dict[str, Any]:
        return {
            "code": self.errors[0]["code"],
            "message": str(self),
            "errors": self.errors,
        }


def _error(
    field: str,
    value: Any,
    expected_type: str,
    message: str,
    *,
    code: str = "record_validation_failed",
) -> dict[str, Any]:
    return {
        "field": field,
        "value": value,
        "expected_type": expected_type,
        "message": message,
        "code": code,
    }


def is_table_system_field(name: str) -> bool:
    return str(name or "").startswith("__")


def is_table_reserved_field(name: str) -> bool:
    normalized = str(name or "").strip()
    folded = normalized.casefold()
    return (
        is_table_system_field(normalized)
        or folded in {item.casefold() for item in TABLE_RESERVED_FIELDS}
        or folded.startswith("source_")
    )


def normalize_field_type(value: Any) -> str:
    normalized = str(value or "").strip().casefold()
    normalized = _TYPE_ALIASES.get(normalized, normalized)
    return normalized if normalized in SUPPORTED_FIELD_TYPES else "unknown"


def normalize_field_name(
    value: Any,
    *,
    position: int = 1,
    allow_reserved: bool = False,
) -> str:
    raw = unicodedata.normalize("NFKC", str(value or ""))
    if any(ord(char) < 32 or ord(char) == 127 for char in raw):
        raise RecordValidationError(
            _error(
                "field_schema",
                value,
                "field_name",
                f"第 {position} 个字段名包含换行或控制字符",
                code="field_name_invalid",
            )
        )
    normalized = " ".join(raw.split()).strip()
    if not normalized:
        raise RecordValidationError(
            _error(
                "field_schema",
                value,
                "field_name",
                f"第 {position} 个字段名不能为空",
                code="field_name_empty",
            )
        )
    if len(normalized) > _FIELD_NAME_MAX_LENGTH:
        raise RecordValidationError(
            _error(
                "field_schema",
                normalized,
                "field_name",
                f"字段名 {normalized} 超过 {_FIELD_NAME_MAX_LENGTH} 个字符",
                code="field_name_too_long",
            )
        )
    if not allow_reserved and is_table_reserved_field(normalized):
        raise RecordValidationError(
            _error(
                normalized,
                normalized,
                "field_name",
                f"{normalized} 是系统保留字段名，不能用作业务字段",
                code="field_name_reserved",
            )
        )
    return normalized


def normalize_field_schema(
    schema: list[dict[str, Any]] | None,
    *,
    allow_reserved: bool = False,
) -> list[dict[str, Any]]:
    normalized_fields: list[dict[str, Any]] = []
    seen: dict[str, str] = {}
    for index, raw in enumerate(schema or [], start=1):
        if not isinstance(raw, dict):
            raise RecordValidationError(
                _error(
                    "field_schema",
                    raw,
                    "field_definition",
                    f"第 {index} 个字段定义必须是对象",
                    code="field_schema_invalid",
                )
            )
        name = normalize_field_name(
            raw.get("name"),
            position=index,
            allow_reserved=allow_reserved,
        )
        folded = name.casefold()
        if folded in seen:
            raise RecordValidationError(
                _error(
                    name,
                    name,
                    "field_name",
                    f"字段名重复：{name} 与 {seen[folded]}",
                    code="field_name_duplicate",
                )
            )
        seen[folded] = name
        item = deepcopy(raw)
        allowed_values = (
            item.get("enum")
            if isinstance(item.get("enum"), list)
            else item.get("allowed_values")
            if isinstance(item.get("allowed_values"), list)
            else item.get("values")
            if isinstance(item.get("values"), list)
            else None
        )
        item["name"] = name
        item["data_type"] = normalize_field_type(item.get("data_type"))
        item["nullable"] = bool(item.get("nullable", True))
        item["primary_key"] = bool(item.get("primary_key", False))
        item["position"] = int(item.get("position") or index)
        if allowed_values is not None:
            item["enum"] = deepcopy(allowed_values)
        if item.get("max_length") is not None:
            try:
                max_length = int(item["max_length"])
            except (TypeError, ValueError):
                max_length = _STRING_VALUE_MAX_LENGTH
            if max_length > 0:
                item["max_length"] = max_length
        normalized_fields.append(item)
    return normalized_fields


def field_schema_diff(
    previous: list[dict[str, Any]] | None,
    current: list[dict[str, Any]] | None,
) -> dict[str, Any]:
    old_fields = {
        str(item.get("name") or ""): normalize_field_type(item.get("data_type"))
        for item in normalize_field_schema(previous, allow_reserved=True)
    }
    new_fields = {
        str(item.get("name") or ""): normalize_field_type(item.get("data_type"))
        for item in normalize_field_schema(current, allow_reserved=True)
    }
    old_folded = {key.casefold(): key for key in old_fields}
    new_folded = {key.casefold(): key for key in new_fields}
    added = [name for folded, name in new_folded.items() if folded not in old_folded]
    removed = [name for folded, name in old_folded.items() if folded not in new_folded]
    changed: list[dict[str, Any]] = []
    for folded, old_name in old_folded.items():
        new_name = new_folded.get(folded)
        if not new_name:
            continue
        if old_fields[old_name] != new_fields[new_name]:
            changed.append(
                {
                    "name": new_name,
                    "previous_type": old_fields[old_name],
                    "current_type": new_fields[new_name],
                }
            )
    return {
        "added": added,
        "removed": removed,
        "type_changed": changed,
        "changed": bool(added or removed or changed),
    }


def _empty_value(value: Any) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


def _parse_boolean(value: Any, field: str) -> bool:
    if isinstance(value, bool):
        return value
    text = unicodedata.normalize("NFKC", str(value)).strip().casefold()
    if text in {"true", "1", "yes", "y", "是"}:
        return True
    if text in {"false", "0", "no", "n", "否"}:
        return False
    raise RecordValidationError(
        _error(field, value, "boolean", f"{field} 必须是布尔值（是/否或 true/false）")
    )


def _numeric_text(value: Any) -> str:
    text = unicodedata.normalize("NFKC", str(value)).strip()
    text = text.replace(",", "").replace(" ", "").replace("\u00a0", "")
    for symbol in "¥￥$€£元":
        text = text.replace(symbol, "")
    if text.startswith("(") and text.endswith(")"):
        text = f"-{text[1:-1]}"
    return text


def _parse_integer(value: Any, field: str) -> int:
    if isinstance(value, bool):
        raise RecordValidationError(
            _error(field, value, "integer", f"{field} 必须是整数")
        )
    if isinstance(value, int):
        return value
    if isinstance(value, float) and math.isfinite(value) and value.is_integer():
        return int(value)
    text = _numeric_text(value)
    if not re.fullmatch(r"[+-]?\d+", text):
        raise RecordValidationError(
            _error(field, value, "integer", f"{field} 必须是整数，不能输入文字或小数")
        )
    return int(text)


def _parse_number(value: Any, field: str) -> int | float:
    if isinstance(value, bool):
        raise RecordValidationError(
            _error(field, value, "number", f"{field} 必须是有限数字")
        )
    if isinstance(value, (int, float)):
        number = Decimal(str(value))
    else:
        try:
            number = Decimal(_numeric_text(value))
        except (InvalidOperation, ValueError):
            raise RecordValidationError(
                _error(field, value, "number", f"{field} 必须是有限数字")
            ) from None
    if not number.is_finite():
        raise RecordValidationError(
            _error(field, value, "number", f"{field} 必须是有限数字")
        )
    return int(number) if number == number.to_integral_value() else float(number)


def _parse_date(value: Any, field: str) -> str:
    text = unicodedata.normalize("NFKC", str(value)).strip()
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        parsed = None
        for pattern in _DATE_PATTERNS:
            try:
                parsed = datetime.strptime(text, pattern)
                break
            except ValueError:
                continue
    if parsed is None or re.search(r"[ T]\d{1,2}:\d{2}", text):
        raise RecordValidationError(
            _error(
                field,
                value,
                "date",
                f"{field} 必须是日期格式（YYYY-MM-DD），不能输入姓名或普通文本",
            )
        )
    return parsed.date().isoformat()


def _parse_datetime(value: Any, field: str) -> str:
    text = unicodedata.normalize("NFKC", str(value)).strip()
    if not text or not re.search(r"[ T]\d{1,2}:\d{2}", text):
        raise RecordValidationError(
            _error(
                field,
                value,
                "datetime",
                f"{field} 必须是日期时间格式，不能输入姓名或普通文本",
            )
        )
    iso = text.replace("Z", "+00:00")
    parsed: datetime | None = None
    try:
        parsed = datetime.fromisoformat(iso)
    except ValueError:
        for pattern in _DATETIME_PATTERNS:
            try:
                parsed = datetime.strptime(text, pattern)
                break
            except ValueError:
                continue
    if parsed is None:
        raise RecordValidationError(
            _error(
                field,
                value,
                "datetime",
                f"{field} 必须是日期时间格式，不能输入姓名或普通文本",
            )
        )
    return parsed.isoformat(timespec="seconds")


def _parse_json_value(value: Any, expected_type: str, field: str) -> Any:
    parsed = value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            raise RecordValidationError(
                _error(field, value, expected_type, f"{field} 必须是合法 JSON")
            ) from None
    if expected_type == "object" and not isinstance(parsed, dict):
        raise RecordValidationError(
            _error(field, value, "object", f"{field} 必须是 JSON 对象")
        )
    if expected_type == "array" and not isinstance(parsed, list):
        raise RecordValidationError(
            _error(field, value, "array", f"{field} 必须是 JSON 数组")
        )
    return parsed


def _enum_values(field: dict[str, Any]) -> list[Any]:
    value = field.get("enum")
    return list(value) if isinstance(value, list) else []


def _enum_contains(values: list[Any], candidate: Any) -> bool:
    for allowed in values:
        if candidate == allowed:
            return True
        if str(candidate).strip().casefold() == str(allowed).strip().casefold():
            return True
    return False


def coerce_field_value(field: dict[str, Any], value: Any) -> Any:
    name = str(field.get("name") or "")
    expected_type = normalize_field_type(field.get("data_type"))
    nullable = bool(field.get("nullable", True))
    primary_key = bool(field.get("primary_key", False))
    if _empty_value(value):
        if primary_key or not nullable:
            raise RecordValidationError(
                _error(name, value, expected_type, f"{name} 不能为空")
            )
        return None if value is None else ("" if expected_type == "string" else None)

    if expected_type in {"integer", "number", "boolean", "date", "datetime", "json", "object", "array"}:
        if expected_type == "integer":
            normalized = _parse_integer(value, name)
        elif expected_type == "number":
            normalized = _parse_number(value, name)
        elif expected_type == "boolean":
            normalized = _parse_boolean(value, name)
        elif expected_type == "date":
            normalized = _parse_date(value, name)
        elif expected_type == "datetime":
            normalized = _parse_datetime(value, name)
        else:
            normalized = _parse_json_value(value, expected_type, name)
    elif expected_type in {"unknown", "mixed"}:
        normalized = value
    else:
        if isinstance(value, (dict, list)):
            raise RecordValidationError(
                _error(name, value, "string", f"{name} 必须是文本")
            )
        normalized = str(value)
        max_length = int(field.get("max_length") or _STRING_VALUE_MAX_LENGTH)
        if len(normalized) > max_length:
            raise RecordValidationError(
                _error(name, value, "string", f"{name} 超过最大长度 {max_length}")
            )

    allowed_values = _enum_values(field)
    if allowed_values and not _enum_contains(allowed_values, normalized):
        raise RecordValidationError(
            _error(
                name,
                value,
                expected_type,
                f"{name} 只能取允许值：{'、'.join(str(item) for item in allowed_values)}",
                code="field_enum_invalid",
            )
        )
    return normalized


def validate_table_record_payload(
    payload: dict[str, Any],
    schema: list[dict[str, Any]] | None,
) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise RecordValidationError(
            _error("payload", payload, "object", "记录内容必须是 JSON 对象")
        )
    normalized_schema = normalize_field_schema(schema, allow_reserved=True)
    system_fields = {
        key: deepcopy(value)
        for key, value in payload.items()
        if is_table_system_field(key)
    }
    business = {
        str(key): value
        for key, value in payload.items()
        if not is_table_system_field(key)
    }
    reserved = sorted(key for key in business if is_table_reserved_field(key))
    if reserved:
        raise RecordValidationError(
            [
                _error(
                    field,
                    business.get(field),
                    "readonly",
                    f"{field} 是系统字段，不能修改",
                    code="system_field_readonly",
                )
                for field in reserved
            ]
        )
    if not normalized_schema:
        return {**system_fields, **business}

    schema_names = {str(field["name"]): field for field in normalized_schema}
    folded_names = {name.casefold(): name for name in schema_names}
    unknown = [
        name
        for name in business
        if name not in schema_names and name.casefold() not in folded_names
    ]
    if unknown:
        raise RecordValidationError(
            [
                _error(
                    field,
                    business.get(field),
                    "field_schema",
                    f"字段 {field} 不在当前字段契约中，请先修改字段契约",
                    code="field_not_in_schema",
                )
                for field in unknown
            ]
        )

    result: dict[str, Any] = dict(system_fields)
    errors: list[dict[str, Any]] = []
    for field in normalized_schema:
        name = str(field["name"])
        source_name = name
        if name not in business:
            folded_name = folded_names.get(name.casefold())
            if folded_name and folded_name in business:
                source_name = folded_name
        if source_name not in business:
            if field.get("primary_key") or not field.get("nullable", True):
                errors.append(
                    _error(
                        name,
                        None,
                        normalize_field_type(field.get("data_type")),
                        f"{name} 不能为空",
                    )
                )
            continue
        try:
            result[name] = coerce_field_value(field, business[source_name])
        except RecordValidationError as error:
            errors.extend(error.errors)
    if errors:
        raise RecordValidationError(errors)
    return result


def resolve_field_contract(
    *,
    current_schema: list[dict[str, Any]] | None,
    requested_schema: list[dict[str, Any]] | None,
    field_mappings: dict[str, str] | None,
    current_primary_keys: list[str],
) -> tuple[list[dict[str, Any]], bool, list[str], dict[str, str]]:
    previous = normalize_field_schema(current_schema, allow_reserved=True)
    if requested_schema is None:
        primary_keys = [
            str(item["name"])
            for item in previous
            if item.get("primary_key")
        ]
        return previous, False, primary_keys or list(current_primary_keys), {}

    next_schema = normalize_field_schema(requested_schema)
    mappings: dict[str, str] = {}
    for raw_old, raw_new in (field_mappings or {}).items():
        old = str(raw_old or "").strip()
        new = str(raw_new or "").strip()
        if old and new and old != new:
            mappings[old] = new
    next_names = {str(item["name"]) for item in next_schema}
    invalid_mapping = next(
        (new for new in mappings.values() if new not in next_names),
        "",
    )
    if invalid_mapping:
        raise RecordValidationError(
            _error(
                "field_schema",
                invalid_mapping,
                "field_name",
                f"字段改名目标不存在：{invalid_mapping}",
                code="field_mapping_invalid",
            )
        )

    primary_keys = [
        str(item["name"]) for item in next_schema if item.get("primary_key")
    ]
    if not primary_keys and current_primary_keys:
        mapped = [mappings.get(key, key) for key in current_primary_keys]
        if all(key in next_names for key in mapped):
            primary_keys = mapped
            for item in next_schema:
                if str(item["name"]) in mapped:
                    item["primary_key"] = True
    if current_primary_keys and not primary_keys:
        raise RecordValidationError(
            _error(
                "field_schema",
                None,
                "primary_key",
                "修改字段契约后必须保留业务主键",
                code="primary_key_required",
            )
        )
    return next_schema, True, primary_keys, mappings


def apply_table_contract(
    records: list[dict[str, Any]],
    *,
    previous_schema: list[dict[str, Any]] | None = None,
    schema: list[dict[str, Any]],
    field_mappings: dict[str, str] | None = None,
    contract_changed: bool = False,
) -> list[dict[str, Any]]:
    previous_fields = {
        str(item["name"]): item
        for item in normalize_field_schema(previous_schema, allow_reserved=True)
    }
    normalized_schema = normalize_field_schema(schema, allow_reserved=True)
    allowed_names = {str(item["name"]) for item in normalized_schema}
    folded_allowed = {name.casefold(): name for name in allowed_names}
    mappings = {
        str(old): str(new)
        for old, new in (field_mappings or {}).items()
        if str(old) and str(new) and str(old) != str(new)
    }
    transformed: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    for record in records:
        item = deepcopy(record)
        payload = item.get("payload") if isinstance(item.get("payload"), dict) else {}
        system = {
            key: deepcopy(value)
            for key, value in payload.items()
            if is_table_system_field(key)
        }
        business = {
            str(key): deepcopy(value)
            for key, value in payload.items()
            if not is_table_system_field(key)
        }
        if contract_changed:
            for old, new in mappings.items():
                if old in business:
                    if new not in business:
                        business[new] = business[old]
                    business.pop(old, None)
            filtered: dict[str, Any] = {}
            for key, value in business.items():
                target_name = key if key in allowed_names else folded_allowed.get(key.casefold())
                if target_name:
                    filtered[target_name] = value
            business = filtered
        try:
            validated_payload = validate_table_record_payload(
                {**system, **business},
                normalized_schema,
            )
        except RecordValidationError as error:
            record_id = str(item.get("id") or item.get("stable_record_id") or "")
            for detail in error.errors:
                detail["message"] = f"记录 {record_id}: {detail['message']}"
            errors.extend(error.errors)
            continue
        if contract_changed:
            renamed_targets = set(mappings.values())
            for field in normalized_schema:
                name = str(field["name"])
                previous_field = previous_fields.get(name)
                if (
                    previous_field is not None
                    and name not in renamed_targets
                    and normalize_field_type(previous_field.get("data_type"))
                    == normalize_field_type(field.get("data_type"))
                    and name in business
                ):
                    validated_payload[name] = deepcopy(business[name])
        item["payload"] = validated_payload
        transformed.append(item)
    if errors:
        raise RecordValidationError(errors)
    return transformed


def validate_business_key_uniqueness(
    records: list[dict[str, Any]],
    primary_keys: list[str],
    *,
    business_key,
) -> None:
    keys = [str(item).strip() for item in primary_keys if str(item).strip()]
    if not keys:
        return
    seen: dict[str, str] = {}
    for record in records:
        payload = record.get("payload") or {}
        key = str(business_key(keys, payload) or "").strip()
        record_id = str(record.get("id") or record.get("stable_record_id") or "")
        if not key:
            raise RecordValidationError(
                _error(
                    keys[0],
                    None,
                    "primary_key",
                    f"记录 {record_id} 的业务主键为空：" + ", ".join(keys),
                    code="primary_key_empty",
                )
            )
        previous = seen.get(key)
        if previous and previous != record_id:
            raise RecordValidationError(
                _error(
                    keys[0],
                    key,
                    "primary_key",
                    f"业务主键 {key} 与其他记录 {previous} 冲突",
                    code="primary_key_duplicate",
                )
            )
        seen[key] = record_id
