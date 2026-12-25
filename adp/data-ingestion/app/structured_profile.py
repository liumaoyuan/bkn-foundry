# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from hashlib import sha256
import json
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .config import (
    STRUCTURED_MAX_DEPTH,
    STRUCTURED_MAX_FIELDS,
    STRUCTURED_MAX_LINE_CHARS,
    STRUCTURED_MAX_RECORDS,
    STRUCTURED_MAX_STAGED_BYTES,
)
from .record_contract import normalize_field_type


STRUCTURED_FORMATS = {"auto", "xml", "json", "jsonl", "yaml", "tsv"}
SCHEMA_EVOLUTION_STRATEGIES = {"union", "strict", "new_table"}
TABLE_MATCH_STRATEGIES = {"schema", "explicit"}
MISSING_COLLECTION_STRATEGIES = {"array", "null"}
NAMESPACE_STRATEGIES = {"uri_prefix", "local"}


class StructuredProfileValidationError(ValueError):
    """Actionable validation error for a structured parsing profile."""


def _string(value: Any, *, limit: int = 500) -> str:
    return str(value or "").strip()[:limit]


def _path(value: Any) -> str:
    raw = _string(value, limit=1000).replace("\\", "/")
    return raw.strip("/")


def _string_list(value: Any, *, limit: int = 500) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, str):
        values = [item.strip() for item in value.split(",")]
    elif isinstance(value, (list, tuple, set)):
        values = [str(item or "").strip() for item in value]
    else:
        raise StructuredProfileValidationError("路径列表必须是字符串数组")
    return tuple(dict.fromkeys(item for item in values if item))[:limit]


def _path_list(value: Any) -> tuple[str, ...]:
    return tuple(
        dict.fromkeys(
            normalized
            for item in _string_list(value)
            if (normalized := _path(item))
        )
    )


def _mapping(value: Any, *, label: str) -> dict[str, str]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise StructuredProfileValidationError(f"{label} 必须是对象")
    result: dict[str, str] = {}
    for raw_key, raw_value in value.items():
        key = _string(raw_key, limit=200)
        item = _string(raw_value, limit=1000)
        if key:
            result[key] = item
    return result


def _context_fields(value: Any) -> dict[str, str]:
    if value is None:
        return {}
    if isinstance(value, (list, tuple, set, str)):
        return {
            source_path: source_path
            for item in _string_list(value)
            if (source_path := _path(item))
        }
    if not isinstance(value, dict):
        raise StructuredProfileValidationError("context_fields 必须是对象或路径数组")
    result: dict[str, str] = {}
    for raw_target, raw_source in value.items():
        target = _string(raw_target, limit=200)
        source = _path(raw_source)
        if target and source:
            result[target] = source
    return result


def _positive_int(value: Any, *, default: int, maximum: int) -> int:
    try:
        resolved = int(value)
    except (TypeError, ValueError):
        resolved = default
    return max(1, min(maximum, resolved))


def _optional_positive_int(value: Any, *, label: str) -> int | None:
    if value in (None, ""):
        return None
    try:
        resolved = int(value)
    except (TypeError, ValueError) as error:
        raise StructuredProfileValidationError(
            f"{label} 必须是整数"
        ) from error
    if resolved < 1:
        raise StructuredProfileValidationError(
            f"{label} 必须大于 0"
        )
    return resolved


def _optional_nonnegative_int(value: Any, *, label: str) -> int:
    if value in (None, ""):
        return 0
    try:
        resolved = int(value)
    except (TypeError, ValueError) as error:
        raise StructuredProfileValidationError(
            f"{label} 必须是整数"
        ) from error
    if resolved < 0:
        raise StructuredProfileValidationError(
            f"{label} 不能小于 0"
        )
    return resolved


@dataclass(frozen=True)
class StructuredParseProfileSpec:
    """Versioned, format-neutral parsing and normalization contract."""

    format: str = "auto"
    record_path: str = ""
    context_fields: dict[str, str] = field(default_factory=dict)
    expand_paths: tuple[str, ...] = ()
    object_paths: tuple[str, ...] = ()
    collection_paths: tuple[str, ...] = ()
    missing_collection_strategy: str = "array"
    namespace_strategy: str = "uri_prefix"
    type_rules: dict[str, str] = field(default_factory=dict)
    identifier_fields: tuple[str, ...] = ()
    field_mappings: dict[str, str] = field(default_factory=dict)
    primary_key: tuple[str, ...] = ()
    schema_evolution_strategy: str = "union"
    table_match_strategy: str = "schema"
    target_table_id: str = ""
    encoding: str = ""
    header_mode: str = "auto"
    header_row: int | None = None
    data_start_row: int | None = None
    timezone: str = "UTC"
    document_indices: tuple[int, ...] = ()
    cleaning_rules: dict[str, Any] = field(default_factory=dict)
    fixed_schema: list[dict[str, Any]] = field(default_factory=list)
    max_records: int = STRUCTURED_MAX_RECORDS
    max_fields: int = STRUCTURED_MAX_FIELDS
    max_depth: int = STRUCTURED_MAX_DEPTH
    max_line_chars: int = STRUCTURED_MAX_LINE_CHARS
    max_staged_bytes: int = STRUCTURED_MAX_STAGED_BYTES
    version: int = 0
    checksum: str = ""

    @classmethod
    def from_value(cls, value: Any) -> "StructuredParseProfileSpec":
        if isinstance(value, cls):
            return value
        if value is None:
            return cls()
        if hasattr(value, "model_dump"):
            value = value.model_dump(mode="json")
        if not isinstance(value, dict):
            raise StructuredProfileValidationError("结构化解析 Profile 必须是对象")
        raw = dict(value)
        if isinstance(raw.get("parse_profile"), dict):
            raw = {**raw, **raw["parse_profile"]}
        raw_format = _string(
            raw.get("format") or raw.get("file_format") or "auto",
            limit=32,
        ).lower()
        type_rules = {
            key: normalize_field_type(item)
            for key, item in _mapping(
                raw.get("type_rules") or raw.get("type_overrides"),
                label="type_rules",
            ).items()
        }
        document_indices: list[int] = []
        for item in raw.get("document_indices") or []:
            try:
                index = int(item)
            except (TypeError, ValueError):
                continue
            if index >= 0 and index not in document_indices:
                document_indices.append(index)
        fixed_schema = raw.get("fixed_schema") or raw.get("schema") or []
        if not isinstance(fixed_schema, list):
            raise StructuredProfileValidationError("fixed_schema 必须是字段数组")
        cleaning_rules = raw.get("cleaning_rules") or {}
        if not isinstance(cleaning_rules, dict):
            raise StructuredProfileValidationError("cleaning_rules 必须是对象")
        spec = cls(
            format=raw_format,
            record_path=_path(raw.get("record_path")),
            context_fields=_context_fields(raw.get("context_fields")),
            expand_paths=_path_list(raw.get("expand_paths")),
            object_paths=_path_list(raw.get("object_paths")),
            collection_paths=_path_list(
                raw.get("collection_paths") or raw.get("collection_nodes")
            ),
            missing_collection_strategy=_string(
                raw.get("missing_collection_strategy")
                or raw.get("missing_collection_policy")
                or "array",
                limit=24,
            ).lower(),
            namespace_strategy=_string(
                raw.get("namespace_strategy") or "uri_prefix",
                limit=24,
            ).lower(),
            type_rules=type_rules,
            identifier_fields=_path_list(
                raw.get("identifier_fields") or raw.get("identifiers")
            ),
            field_mappings=_mapping(
                raw.get("field_mappings") or raw.get("field_mapping"),
                label="field_mappings",
            ),
            primary_key=_path_list(
                raw.get("primary_key") or raw.get("primary_keys")
            ),
            schema_evolution_strategy=_string(
                raw.get("schema_evolution_strategy") or "union",
                limit=32,
            ).lower(),
            table_match_strategy=_string(
                raw.get("table_match_strategy") or "schema",
                limit=32,
            ).lower(),
            target_table_id=_string(raw.get("target_table_id"), limit=64),
            encoding=_string(raw.get("encoding"), limit=64).lower(),
            header_mode=_string(raw.get("header_mode") or "auto", limit=16).lower(),
            header_row=_optional_positive_int(
                raw.get("header_row"),
                label="header_row",
            ),
            data_start_row=_optional_positive_int(
                raw.get("data_start_row"),
                label="data_start_row",
            ),
            timezone=_string(raw.get("timezone") or "UTC", limit=80),
            document_indices=tuple(document_indices),
            cleaning_rules=json.loads(
                json.dumps(cleaning_rules, ensure_ascii=False, default=str)
            ),
            fixed_schema=json.loads(
                json.dumps(fixed_schema, ensure_ascii=False, default=str)
            ),
            max_records=_positive_int(
                raw.get("max_records"),
                default=STRUCTURED_MAX_RECORDS,
                maximum=10_000_000,
            ),
            max_fields=_positive_int(
                raw.get("max_fields"),
                default=STRUCTURED_MAX_FIELDS,
                maximum=20_000,
            ),
            max_depth=_positive_int(
                raw.get("max_depth"),
                default=STRUCTURED_MAX_DEPTH,
                maximum=256,
            ),
            max_line_chars=_positive_int(
                raw.get("max_line_chars"),
                default=STRUCTURED_MAX_LINE_CHARS,
                maximum=50_000_000,
            ),
            max_staged_bytes=_positive_int(
                raw.get("max_staged_bytes"),
                default=STRUCTURED_MAX_STAGED_BYTES,
                maximum=4 * 1024 * 1024 * 1024,
            ),
            version=_optional_nonnegative_int(
                raw.get("version"),
                label="version",
            ),
            checksum=_string(raw.get("checksum"), limit=96),
        )
        spec.validate()
        if not spec.checksum:
            spec = cls(
                **{
                    **asdict(spec),
                    "checksum": spec.compute_checksum(),
                }
            )
        return spec

    def validate(self) -> None:
        if self.format not in STRUCTURED_FORMATS:
            raise StructuredProfileValidationError(
                f"不支持的 Profile 格式：{self.format}"
            )
        if self.missing_collection_strategy not in MISSING_COLLECTION_STRATEGIES:
            raise StructuredProfileValidationError(
                "missing_collection_strategy 只能是 array 或 null"
            )
        if self.namespace_strategy not in NAMESPACE_STRATEGIES:
            raise StructuredProfileValidationError(
                "namespace_strategy 只能是 uri_prefix 或 local"
            )
        if self.header_mode not in {"auto", "manual", "none"}:
            raise StructuredProfileValidationError(
                "header_mode 只能是 auto、manual 或 none"
            )
        if self.header_mode == "manual" and (
            self.header_row is None or self.header_row < 1
        ):
            raise StructuredProfileValidationError(
                "manual 表头模式必须提供大于 0 的 header_row"
            )
        if self.header_row is not None and self.header_row < 1:
            raise StructuredProfileValidationError("header_row 必须大于 0")
        if self.data_start_row is not None and self.data_start_row < 1:
            raise StructuredProfileValidationError("data_start_row 必须大于 0")
        if self.schema_evolution_strategy not in SCHEMA_EVOLUTION_STRATEGIES:
            raise StructuredProfileValidationError(
                "schema_evolution_strategy 只能是 union、strict 或 new_table"
            )
        if self.table_match_strategy not in TABLE_MATCH_STRATEGIES:
            raise StructuredProfileValidationError(
                "table_match_strategy 只能是 schema 或 explicit"
            )
        if self.table_match_strategy == "explicit" and not self.target_table_id:
            raise StructuredProfileValidationError(
                "显式表匹配必须提供 target_table_id"
            )
        overlap = set(self.object_paths) & set(self.collection_paths)
        if overlap:
            raise StructuredProfileValidationError(
                "同一路径不能同时声明为对象容器和集合容器："
                + "、".join(sorted(overlap))
            )
        missing_expand = set(self.expand_paths) - set(self.collection_paths)
        if missing_expand:
            raise StructuredProfileValidationError(
                "展开路径必须先声明为集合容器："
                + "、".join(sorted(missing_expand))
            )
        invalid_types = {
            path: value
            for path, value in self.type_rules.items()
            if value in {"unknown", "mixed"}
        }
        if invalid_types:
            raise StructuredProfileValidationError(
                "type_rules 包含不可写出的类型："
                + "、".join(sorted(invalid_types))
            )
        try:
            ZoneInfo(self.timezone)
        except (ZoneInfoNotFoundError, ValueError) as error:
            raise StructuredProfileValidationError(
                f"无效时区：{self.timezone}"
            ) from error

    def compute_checksum(self) -> str:
        payload = self.with_metadata(version=self.version, checksum="")
        encoded = json.dumps(
            payload.to_dict(include_metadata=False),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return f"sp-v1:{sha256(encoded).hexdigest()[:32]}"

    def with_metadata(self, *, version: int, checksum: str) -> "StructuredParseProfileSpec":
        return StructuredParseProfileSpec(
            **{
                **asdict(self),
                "version": int(version),
                "checksum": checksum,
            }
        )

    def to_dict(self, *, include_metadata: bool = True) -> dict[str, Any]:
        payload = asdict(self)
        payload["context_fields"] = dict(self.context_fields)
        payload["type_rules"] = dict(self.type_rules)
        payload["field_mappings"] = dict(self.field_mappings)
        payload["expand_paths"] = list(self.expand_paths)
        payload["object_paths"] = list(self.object_paths)
        payload["collection_paths"] = list(self.collection_paths)
        payload["identifier_fields"] = list(self.identifier_fields)
        payload["primary_key"] = list(self.primary_key)
        payload["document_indices"] = list(self.document_indices)
        payload["fixed_schema"] = list(self.fixed_schema)
        if not include_metadata:
            payload.pop("version", None)
            payload.pop("checksum", None)
        return payload

    def for_format(self, detected_format: str) -> "StructuredParseProfileSpec":
        self.validate()
        if self.format not in {"auto", detected_format}:
            raise StructuredProfileValidationError(
                f"Profile 仅适用于 {self.format}，当前文件为 {detected_format}"
            )
        if self.format == detected_format:
            return self
        return StructuredParseProfileSpec(
            **{
                **asdict(self),
                "format": detected_format,
            }
        )

