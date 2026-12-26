# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import codecs
from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
import copy
import csv
from dataclasses import dataclass, field
from datetime import datetime
import hashlib
import io
import json
from pathlib import Path
import re
import shutil
import tempfile
from typing import Any, BinaryIO
import unicodedata
from xml.etree import ElementTree

import ijson
from defusedxml.ElementTree import DefusedXMLParser
from defusedxml.common import DefusedXmlException

from .record_contract import normalize_field_schema, normalize_field_type
from .structured_profile import StructuredParseProfileSpec
from .tabular_plan import (
    HEADER_SCAN_LIMIT,
    SheetParsePlan,
    normalize_row,
    parse_tabular_rows,
    unique_columns,
)


STRUCTURED_EXTENSIONS = {
    ".json": "json",
    ".jsonl": "jsonl",
    ".ndjson": "jsonl",
    ".xml": "xml",
    ".yaml": "yaml",
    ".yml": "yaml",
    ".tsv": "tsv",
}
MAX_YAML_BYTES = 20 * 1024 * 1024
MAX_STRUCTURED_DEPTH = 64
MAX_STRUCTURED_COLUMNS = 2000
MAX_STRUCTURED_LINE_CHARS = 1_000_000
MAX_STRUCTURED_REJECTED_DETAILS = 200
_XML_ENCODING = re.compile(
    r"<\?xml[^>]*encoding\s*=\s*['\"]([^'\"]+)['\"]",
    re.I,
)
_DANGEROUS_YAML_TAG = re.compile(r"!!(?:python|java|ruby|perl|object)", re.I)
_LEADING_ZERO_NUMBER = re.compile(r"[+-]?0\d+")


class StructuredParseError(ValueError):
    def __init__(
        self,
        message: str,
        *,
        row_number: int | None = None,
        column: int | None = None,
        path: str = "",
        field: str = "",
        rule: str = "",
        raw_preview: Any = None,
    ) -> None:
        super().__init__(message)
        self.row_number = row_number
        self.column = column
        self.path = path
        self.field = field
        self.rule = rule
        self.raw_preview = raw_preview

    def detail(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "row_number": self.row_number,
            "error": str(self),
        }
        if self.column is not None:
            result["column"] = self.column
        if self.path:
            result["path"] = self.path
        if self.field:
            result["field"] = self.field
        if self.rule:
            result["rule"] = self.rule
        if self.raw_preview is not None:
            result["raw_preview"] = _short_value(self.raw_preview)
        return result


class _DuplicateKeyError(StructuredParseError):
    pass


class _DuplicateKeyDict(dict):
    def __setitem__(self, key: Any, value: Any) -> None:
        if key in self:
            raise _DuplicateKeyError(
                f"对象存在重复键：{key}",
                field=str(key),
                rule="duplicate_key",
            )
        super().__setitem__(key, value)


@dataclass
class StructuredParseStats:
    raw_count: int = 0
    accepted_count: int = 0
    rejected_count: int = 0
    rejected_rows: list[dict[str, Any]] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    record_path: str = ""
    record_mode: str = ""
    record_confidence: float = 0.0
    record_candidates: list[dict[str, Any]] = field(default_factory=list)
    context: dict[str, Any] = field(default_factory=dict)
    encoding: str = "utf-8"
    format: str = ""
    duplicate_nodes: list[str] = field(default_factory=list)
    collection_paths: list[str] = field(default_factory=list)
    container_conflicts: list[dict[str, Any]] = field(default_factory=list)

    def reject(
        self,
        error: StructuredParseError | Exception,
        *,
        row_number: int | None = None,
        raw: Any = None,
    ) -> None:
        self.rejected_count += 1
        if len(self.rejected_rows) >= MAX_STRUCTURED_REJECTED_DETAILS:
            return
        if isinstance(error, StructuredParseError):
            detail = error.detail()
            if row_number is not None and detail.get("row_number") is None:
                detail["row_number"] = row_number
        else:
            detail = {
                "row_number": row_number,
                "error": f"{type(error).__name__}: {error}",
            }
        if raw is not None:
            detail["raw_preview"] = _short_value(raw)
        self.rejected_rows.append(detail)

    def warn(self, message: str) -> None:
        if message and message not in self.warnings:
            self.warnings.append(message)


@dataclass
class _FieldObservation:
    position: int
    observed_types: Counter[str] = field(default_factory=Counter)
    seen_count: int = 0
    non_null_count: int = 0
    array_item_types: dict[str, Counter[str]] = field(default_factory=dict)
    collection: bool = False
    source_paths: set[str] = field(default_factory=set)


class StructuredSchemaAccumulator:
    """Collect a complete, bounded schema while records stream past."""

    def __init__(
        self,
        profile: StructuredParseProfileSpec,
        *,
        preview_size: int = 20,
    ) -> None:
        self.profile = profile
        self.preview_size = max(0, int(preview_size or 0))
        self.fields: dict[str, _FieldObservation] = {}
        self.record_count = 0
        self.late_variant_fields: list[str] = []
        self._late_seen: set[str] = set()
        self.path_conflicts: list[dict[str, Any]] = []
        self._path_conflict_keys: set[tuple[str, str]] = set()
        self._fixed_names = {
            str(item.get("name") or "")
            for item in normalize_field_schema(
                profile.fixed_schema,
                allow_reserved=True,
            )
            if str(item.get("name") or "")
        }

    def add(
        self,
        row: dict[str, Any],
        *,
        row_number: int,
        duplicate_nodes: Iterable[str] = (),
    ) -> None:
        self.record_count += 1
        if self.record_count > self.profile.max_records:
            raise StructuredParseError(
                f"结构化记录超过 Profile 上限 {self.profile.max_records}"
            )
        duplicate_set = set(duplicate_nodes)
        row_names = {str(key) for key in row if str(key)}
        for name in row_names:
            parts = name.split(".")
            for index in range(1, len(parts)):
                parent = ".".join(parts[:index])
                if parent in row_names:
                    conflict_key = (parent, name)
                    if conflict_key not in self._path_conflict_keys:
                        self._path_conflict_keys.add(conflict_key)
                        self.path_conflicts.append(
                            {
                                "row_number": row_number,
                                "kind": "leaf_and_child_in_same_record",
                                "paths": [parent, name],
                            }
                        )
            for existing in self.fields:
                if name == existing:
                    continue
                if name.startswith(existing + ".") or existing.startswith(
                    name + "."
                ):
                    conflict_key = tuple(sorted((existing, name)))
                    if conflict_key not in self._path_conflict_keys:
                        self._path_conflict_keys.add(conflict_key)
                        self.path_conflicts.append(
                            {
                                "row_number": row_number,
                                "kind": "leaf_container_variant_across_records",
                                "paths": list(conflict_key),
                            }
                        )
        for key, value in row.items():
            name = str(key)
            if not name:
                continue
            if (
                self.profile.schema_evolution_strategy == "strict"
                and self._fixed_names
                and name not in self._fixed_names
            ):
                raise StructuredParseError(
                    f"固定 Schema 不接受新字段：{name}",
                    row_number=row_number,
                    field=name,
                    rule="schema_strict",
                    raw_preview=value,
                )
            observation = self.fields.get(name)
            if observation is None:
                if len(self.fields) >= self.profile.max_fields:
                    raise StructuredParseError(
                        f"结构化字段超过 Profile 上限 {self.profile.max_fields}"
                    )
                observation = _FieldObservation(position=len(self.fields) + 1)
                self.fields[name] = observation
                if (
                    self.preview_size
                    and self.record_count > self.preview_size
                    and name not in self._late_seen
                ):
                    self._late_seen.add(name)
                    self.late_variant_fields.append(name)
            observation.seen_count += 1
            observation.source_paths.add(name)
            if name in duplicate_set or any(
                name.endswith(f".{node}") for node in duplicate_set
            ):
                observation.collection = True
            observed_type = _schema_value_type(
                value,
                field=name,
                profile=self.profile,
            )
            if observed_type == "null":
                continue
            observation.non_null_count += 1
            observation.observed_types[observed_type] += 1
            if isinstance(value, list):
                observation.collection = True
                item_observation: dict[str, Counter[str]] = {}
                for item in value:
                    _collect_nested_schema_types(
                        item,
                        prefix="",
                        profile=self.profile,
                        target=item_observation,
                        parent_field=name,
                    )
                for item_name, item_type_counts in item_observation.items():
                    current = observation.array_item_types.setdefault(
                        item_name,
                        Counter(),
                    )
                    current.update(item_type_counts)

    def to_schema(self) -> list[dict[str, Any]]:
        fixed = normalize_field_schema(
            self.profile.fixed_schema,
            allow_reserved=True,
        )
        fixed_by_name = {
            str(item["name"]): dict(item)
            for item in fixed
        }
        fixed_name_set = set(fixed_by_name)
        ordered_names = [
            *[str(item["name"]) for item in fixed],
            *[
                name
                for name in self.fields
                if name not in fixed_name_set
            ],
        ]
        primary_keys = {item.casefold() for item in self.profile.primary_key}
        result: list[dict[str, Any]] = []
        for name in ordered_names:
            observation = self.fields.get(name)
            if name in fixed_by_name:
                field_schema = fixed_by_name[name]
                data_type = normalize_field_type(
                    field_schema.get("data_type")
                )
                primary_key = bool(field_schema.get("primary_key"))
                field_schema["position"] = len(result) + 1
            else:
                if observation is None:
                    continue
                type_override = self.profile.type_rules.get(name)
                if type_override:
                    data_type = normalize_field_type(type_override)
                else:
                    data_type = _merge_observed_types(
                        observation.observed_types
                    )
                primary_key = name.casefold() in primary_keys
                field_schema = {
                    "name": name,
                    "data_type": data_type,
                    "nullable": False if primary_key else True,
                    "primary_key": primary_key,
                    "position": len(result) + 1,
                    "source_paths": sorted(observation.source_paths),
                }
            if observation is not None:
                field_schema["present_count"] = observation.seen_count
                field_schema["non_null_count"] = observation.non_null_count
                field_schema["completeness"] = round(
                    observation.seen_count / max(1, self.record_count),
                    4,
                )
                if observation.collection:
                    field_schema["collection"] = True
                if observation.array_item_types:
                    field_schema["array_item_schema"] = [
                        {
                            "name": item_name,
                            "data_type": _merge_observed_types(item_types),
                            "nullable": True,
                        }
                        for item_name, item_types in observation.array_item_types.items()
                    ]
            if primary_key:
                field_schema["nullable"] = False
            if name in self.profile.type_rules:
                field_schema["data_type"] = normalize_field_type(
                    self.profile.type_rules[name]
                )
            result.append(field_schema)
        return result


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


def _depth(
    value: Any,
    current: int = 0,
    *,
    maximum: int = MAX_STRUCTURED_DEPTH,
) -> int:
    if current > maximum:
        raise StructuredParseError(
            f"结构化数据嵌套超过 {maximum} 层限制"
        )
    if isinstance(value, dict):
        return max(
            (
                _depth(item, current + 1, maximum=maximum)
                for item in value.values()
            ),
            default=current + 1,
        )
    if isinstance(value, list):
        return max(
            (
                _depth(item, current + 1, maximum=maximum)
                for item in value
            ),
            default=current + 1,
        )
    return current


def _split_property_path(value: Any) -> list[str]:
    text = str(value or "").strip().replace("\\", "/")
    if not text:
        return []
    if "/" in text:
        raw_parts = _split_path_segments(text)
        result: list[str] = []
        for raw in raw_parts:
            result.extend(_split_dotted_segment(raw))
        return result
    return _split_dotted_segment(text)


def _split_path_segments(value: str) -> list[str]:
    parts: list[str] = []
    buffer: list[str] = []
    brace_depth = 0
    for char in value.strip("/"):
        if char == "{":
            brace_depth += 1
            buffer.append(char)
            continue
        if char == "}":
            brace_depth = max(0, brace_depth - 1)
            buffer.append(char)
            continue
        if char == "/" and brace_depth == 0:
            token = "".join(buffer).strip()
            if token:
                parts.append(token)
            buffer = []
            continue
        buffer.append(char)
    token = "".join(buffer).strip()
    if token:
        parts.append(token)
    return parts


def _split_dotted_segment(value: str) -> list[str]:
    parts: list[str] = []
    buffer: list[str] = []
    brace_depth = 0
    for char in value:
        if char == "{":
            brace_depth += 1
            buffer.append(char)
            continue
        if char == "}":
            brace_depth = max(0, brace_depth - 1)
            buffer.append(char)
            continue
        if char == "." and brace_depth == 0:
            token = "".join(buffer).strip()
            if token:
                parts.append(token)
            buffer = []
            continue
        buffer.append(char)
    token = "".join(buffer).strip()
    if token:
        parts.append(token)
    return parts


def _normalize_path_key(value: Any) -> str:
    return ".".join(_split_property_path(value))


def _get_nested(record: Any, parts: list[str]) -> tuple[bool, Any]:
    current = record
    for part in parts:
        if not isinstance(current, dict) or part not in current:
            return False, None
        current = current[part]
    return True, current


def _set_nested(record: dict[str, Any], parts: list[str], value: Any) -> None:
    if not parts:
        return
    current = record
    for part in parts[:-1]:
        child = current.get(part)
        if child is None:
            child = {}
            current[part] = child
        if not isinstance(child, dict):
            raise StructuredParseError(
                f"路径 {'.'.join(parts)} 经过非容器节点 {part}",
                path=".".join(parts),
                field=part,
                rule="container_conflict",
            )
        current = child
    current[parts[-1]] = value


def _delete_nested(record: dict[str, Any], parts: list[str]) -> Any:
    if not parts:
        return None
    current: Any = record
    parents: list[tuple[dict[str, Any], str]] = []
    for part in parts[:-1]:
        if not isinstance(current, dict) or part not in current:
            return None
        parents.append((current, part))
        current = current[part]
    if not isinstance(current, dict) or parts[-1] not in current:
        return None
    value = current.pop(parts[-1])
    for parent, key in reversed(parents):
        child = parent.get(key)
        if isinstance(child, dict) and not child:
            parent.pop(key, None)
        else:
            break
    return value


def _flatten_record(
    value: dict[str, Any],
    *,
    prefix: str = "",
    flatten_arrays: bool = False,
) -> dict[str, Any]:
    flattened: dict[str, Any] = {}
    for key, item in value.items():
        name = f"{prefix}.{key}" if prefix else str(key)
        if isinstance(item, dict):
            flattened.update(
                _flatten_record(
                    item,
                    prefix=name,
                    flatten_arrays=flatten_arrays,
                )
            )
        elif isinstance(item, list) and flatten_arrays:
            for index, child in enumerate(item):
                child_name = f"{name}[{index}]"
                if isinstance(child, dict):
                    flattened.update(
                        _flatten_record(
                            child,
                            prefix=child_name,
                            flatten_arrays=flatten_arrays,
                        )
                    )
                else:
                    flattened[child_name] = child
        else:
            flattened[name] = copy.deepcopy(item)
    return flattened


def _record_variant_key(value: Any) -> tuple[str, list[dict[str, Any]]]:
    issues: list[dict[str, Any]] = []
    if value is None:
        return "null", issues
    if isinstance(value, bool):
        return "boolean", issues
    if isinstance(value, int):
        return "integer", issues
    if isinstance(value, float):
        return "number", issues
    if isinstance(value, list):
        return "array", issues
    if isinstance(value, dict):
        return "object", issues
    text = unicodedata.normalize("NFKC", str(value)).strip()
    if not text:
        return "null", issues
    if _LEADING_ZERO_NUMBER.fullmatch(text):
        return "string", issues
    lowered = text.casefold()
    if lowered in {"true", "false", "yes", "no", "y", "n", "是", "否"}:
        return "boolean", issues
    numeric_text = (
        text.replace(",", "")
        .replace(" ", "")
        .replace("\u00a0", "")
    )
    for symbol in "¥￥$€£元":
        numeric_text = numeric_text.replace(symbol, "")
    if numeric_text.startswith("(") and numeric_text.endswith(")"):
        numeric_text = numeric_text[1:-1]
    if re.fullmatch(r"[+-]?\d+", numeric_text):
        return "integer", issues
    if re.fullmatch(r"[+-]?(?:\d+\.\d*|\d*\.\d+)", numeric_text):
        return "number", issues
    iso_candidate = text.replace("Z", "+00:00")
    try:
        datetime.fromisoformat(iso_candidate)
        return (
            "datetime"
            if re.search(r"[ T]\d{2}:\d{2}", text)
            else "date"
        ), issues
    except ValueError:
        pass
    for pattern in (
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d %H:%M",
        "%Y.%m.%d %H:%M:%S",
        "%Y.%m.%d %H:%M",
        "%Y年%m月%d日 %H:%M:%S",
        "%Y年%m月%d日 %H:%M",
    ):
        try:
            datetime.strptime(text, pattern)
            return "datetime", issues
        except ValueError:
            continue
    for pattern in ("%Y/%m/%d", "%Y.%m.%d", "%Y年%m月%d日"):
        try:
            datetime.strptime(text, pattern)
            return "date", issues
        except ValueError:
            continue
    return "string", issues


def _schema_value_type(
    value: Any,
    *,
    field: str,
    profile: StructuredParseProfileSpec,
) -> str:
    normalized_field = _normalize_path_key(field)
    override = profile.type_rules.get(normalized_field)
    if override:
        return normalize_field_type(override)
    if normalized_field in {
        _normalize_path_key(item)
        for item in profile.identifier_fields
    }:
        return "string" if value not in (None, "") else "null"
    value_type, _ = _record_variant_key(value)
    return value_type


def _collect_nested_schema_types(
    value: Any,
    *,
    prefix: str,
    profile: StructuredParseProfileSpec,
    target: dict[str, Counter[str]],
    parent_field: str,
) -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            name = f"{prefix}.{key}" if prefix else str(key)
            if isinstance(item, dict):
                _collect_nested_schema_types(
                    item,
                    prefix=name,
                    profile=profile,
                    target=target,
                    parent_field=parent_field,
                )
            else:
                item_type = _schema_value_type(
                    item,
                    field=f"{parent_field}.{name}",
                    profile=profile,
                )
                target.setdefault(name, Counter())[item_type] += 1
    elif value is not None:
        item_name = prefix or "_value"
        item_type = _schema_value_type(
            value,
            field=f"{parent_field}.{item_name}",
            profile=profile,
        )
        target.setdefault(item_name, Counter())[item_type] += 1


def _merge_observed_types(observed: Counter[str]) -> str:
    concrete = {key for key, count in observed.items() if key != "null" and count}
    if not concrete:
        return "string"
    if concrete <= {"integer", "number"}:
        return "number" if "number" in concrete else "integer"
    if concrete <= {"date", "datetime"}:
        return "datetime" if "datetime" in concrete else "date"
    if len(concrete) == 1:
        return next(iter(concrete))
    return "string"


def schema_signature(field_schema: list[dict[str, Any]]) -> str:
    canonical = [
        {
            "name": str(item.get("name") or "").casefold(),
            "data_type": normalize_field_type(item.get("data_type")),
            "nullable": bool(item.get("nullable", True)),
            "primary_key": bool(item.get("primary_key", False)),
        }
        for item in field_schema
        if str(item.get("name") or "").strip()
    ]
    canonical.sort(key=lambda item: (item["name"], item["data_type"]))
    digest = hashlib.sha256(
        json.dumps(
            canonical,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
    ).hexdigest()
    return f"schema-v1:{digest[:32]}"


class _SourceProvider:
    def __init__(self, source: bytes | bytearray | Path | str | BinaryIO) -> None:
        self._owned_temp: BinaryIO | None = None
        if isinstance(source, (bytes, bytearray)):
            self._kind = "bytes"
            self._value: Any = bytes(source)
        elif isinstance(source, (str, Path)):
            self._kind = "path"
            self._value = Path(source)
        elif hasattr(source, "read"):
            stream = source
            try:
                position = stream.tell()
            except Exception:
                position = 0
            temporary = tempfile.SpooledTemporaryFile(
                max_size=8 * 1024 * 1024,
                mode="w+b",
            )
            try:
                stream.seek(position)
            except Exception:
                pass
            shutil.copyfileobj(stream, temporary, length=1024 * 1024)
            temporary.seek(0)
            self._kind = "stream"
            self._value = temporary
            self._owned_temp = temporary
        else:
            raise TypeError("结构化数据源必须是字节、文件路径或二进制流")

    @contextmanager
    def open_binary(self) -> Iterator[BinaryIO]:
        if self._kind == "bytes":
            yield io.BytesIO(self._value)
            return
        if self._kind == "path":
            with self._value.open("rb") as handle:
                yield handle
            return
        self._value.seek(0)
        yield self._value
        self._value.seek(0)

    @contextmanager
    def open_text(self, encoding: str) -> Iterator[io.TextIOBase]:
        with self.open_binary() as binary:
            wrapper = io.TextIOWrapper(
                binary,
                encoding=encoding,
                errors="strict",
                newline="",
            )
            try:
                yield wrapper
            finally:
                try:
                    wrapper.detach()
                except Exception:
                    pass

    def close(self) -> None:
        if self._owned_temp is not None:
            self._owned_temp.close()
            self._owned_temp = None


class _Utf8BinaryReader:
    """Expose a decoded text stream to ijson as bounded UTF-8 byte chunks."""

    def __init__(self, stream: io.TextIOBase) -> None:
        self._stream = stream
        self._buffer = bytearray()
        self._eof = False

    def read(self, size: int = -1) -> bytes:
        if size == 0:
            return b""
        if size < 0:
            chunks = [bytes(self._buffer)]
            self._buffer.clear()
            remainder = self._stream.read()
            if remainder:
                chunks.append(remainder.encode("utf-8"))
            self._eof = True
            return b"".join(chunks)
        while len(self._buffer) < size and not self._eof:
            text = self._stream.read(max(1024, size - len(self._buffer)))
            if not text:
                self._eof = True
                break
            self._buffer.extend(text.encode("utf-8"))
        chunk = bytes(self._buffer[:size])
        del self._buffer[:size]
        return chunk


def decode_text(content: bytes, *, encoding: str = "") -> str:
    candidates = (
        [encoding]
        if encoding
        else ["utf-8-sig", "utf-8", "gb18030", "big5"]
    )
    for candidate in candidates:
        try:
            return content.decode(candidate)
        except (LookupError, UnicodeDecodeError):
            continue
    raise StructuredParseError(
        "文本编码无法识别或内容无法严格解码；请在 Profile 中显式配置 encoding"
    )


def structured_format(filename: str) -> str:
    return STRUCTURED_EXTENSIONS.get(Path(filename).suffix.lower(), "")


def _strict_decode_stream(
    provider: _SourceProvider,
    encoding: str,
) -> bool:
    decoder = codecs.getincrementaldecoder(encoding)("strict")
    try:
        with provider.open_binary() as stream:
            while chunk := stream.read(1024 * 1024):
                decoder.decode(chunk, final=False)
            decoder.decode(b"", final=True)
    except (LookupError, UnicodeDecodeError):
        return False
    return True


def _detect_encoding(
    provider: _SourceProvider,
    *,
    file_format: str,
    profile: StructuredParseProfileSpec,
) -> tuple[str, list[str]]:
    warnings: list[str] = []
    with provider.open_binary() as stream:
        prefix = stream.read(65536)
    if profile.encoding:
        try:
            codecs.lookup(profile.encoding)
        except LookupError as error:
            raise StructuredParseError(
                f"Profile encoding 无效：{profile.encoding}"
            ) from error
        if not _strict_decode_stream(provider, profile.encoding):
            raise StructuredParseError(
                f"文件无法按 Profile encoding={profile.encoding} 严格解码"
            )
        return profile.encoding, warnings
    if prefix.startswith(codecs.BOM_UTF8):
        detected = "utf-8-sig"
    elif prefix.startswith(codecs.BOM_UTF16_LE):
        detected = "utf-16"
    elif prefix.startswith(codecs.BOM_UTF16_BE):
        detected = "utf-16"
    else:
        detected = ""
    if not detected and file_format == "xml":
        for decoded_prefix in (
            prefix.decode("ascii", errors="ignore"),
            prefix.decode("latin-1", errors="ignore"),
        ):
            match = _XML_ENCODING.search(decoded_prefix)
            if match:
                detected = match.group(1).strip().lower()
                break
    if detected:
        try:
            codecs.lookup(detected)
        except LookupError as error:
            raise StructuredParseError(f"XML 声明了无效编码：{detected}") from error
        if not _strict_decode_stream(provider, detected):
            raise StructuredParseError(
                f"文件无法按声明的 {detected} 严格解码"
            )
        return detected, warnings
    for candidate in ("utf-8", "gb18030", "big5"):
        if _strict_decode_stream(provider, candidate):
            if candidate != "utf-8":
                warnings.append(
                    f"文件不是 UTF-8，已严格按 {candidate} 解码；请在 Profile 中确认 encoding。"
                )
            return candidate, warnings
    raise StructuredParseError(
        "无法严格解码文本文件；请在 Profile 中显式设置 encoding"
    )


def _path_part_equal(left: str, right: str, file_format: str) -> bool:
    if file_format == "xml":
        if "{" in left and "{" in right:
            return left == right
        return _extract_xml_local_name(left) == _extract_xml_local_name(right)
    return left == right


def _normalize_relative_paths(
    values: Iterable[str],
    *,
    record_path: str,
    file_format: str,
) -> list[tuple[str, ...]]:
    record_parts = (
        _xml_path_parts(record_path)
        if file_format == "xml"
        else _split_property_path(record_path)
    )
    result: list[tuple[str, ...]] = []
    for value in values:
        parts = (
            _xml_path_parts(value)
            if file_format == "xml"
            else _split_property_path(value)
        )
        if record_parts and len(parts) >= len(record_parts):
            prefix_matches = all(
                _path_part_equal(parts[index], record_parts[index], file_format)
                for index in range(len(record_parts))
            )
            if prefix_matches:
                parts = parts[len(record_parts) :]
        if parts:
            result.append(tuple(parts))
    return result


def _extract_json_path(value: Any, path: str) -> Any:
    parts = _split_property_path(path)
    if not parts:
        return value
    current = value
    for segment in parts:
        if isinstance(current, dict):
            if segment not in current:
                raise StructuredParseError(
                    f"JSON 记录路径不存在：{path}",
                    path=path,
                )
            current = current[segment]
            continue
        if isinstance(current, list) and segment.isdigit():
            index = int(segment)
            if index >= len(current):
                raise StructuredParseError(
                    f"JSON 记录路径越界：{path}",
                    path=path,
                )
            current = current[index]
            continue
        raise StructuredParseError(
            f"JSON 记录路径无法定位：{path}",
            path=path,
        )
    return current


def _apply_declared_containers(
    record: dict[str, Any],
    *,
    object_paths: list[tuple[str, ...]],
    collection_paths: list[tuple[str, ...]],
    missing_strategy: str,
    stats: StructuredParseStats,
    row_number: int,
) -> None:
    for parts in object_paths:
        exists, value = _get_nested(record, list(parts))
        if not exists or value is None:
            _set_nested(record, list(parts), {})
            continue
        if not isinstance(value, dict):
            _set_nested(record, list(parts), {"_text": value})
            stats.container_conflicts.append(
                {
                    "row_number": row_number,
                    "path": ".".join(parts),
                    "declared": "object",
                    "actual": type(value).__name__,
                }
            )
            stats.warn(
                f"第 {row_number} 条记录路径 {'.'.join(parts)} 声明为对象容器，"
                "实际为叶子值，已按对象规则归一化。"
            )
    for parts in collection_paths:
        exists, value = _get_nested(record, list(parts))
        if not exists:
            _set_nested(
                record,
                list(parts),
                [] if missing_strategy == "array" else None,
            )
            continue
        if value is None:
            if missing_strategy == "array":
                _set_nested(record, list(parts), [])
            continue
        if not isinstance(value, list):
            _set_nested(record, list(parts), [value])
            stats.container_conflicts.append(
                {
                    "row_number": row_number,
                    "path": ".".join(parts),
                    "declared": "collection",
                    "actual": type(value).__name__,
                }
            )
            stats.warn(
                f"第 {row_number} 条记录路径 {'.'.join(parts)} 声明为集合容器，"
                "实际为单个值或叶子，已按数组规则归一化。"
            )


def _expand_record_paths(
    record: dict[str, Any],
    paths: list[tuple[str, ...]],
) -> list[dict[str, Any]]:
    rows = [copy.deepcopy(record)]
    for parts in paths:
        expanded: list[dict[str, Any]] = []
        for row in rows:
            exists, value = _get_nested(row, list(parts))
            if not exists:
                expanded.append(row)
                continue
            parent = copy.deepcopy(row)
            _delete_nested(parent, list(parts))
            values = value if isinstance(value, list) else [value]
            if not values:
                expanded.append(parent)
                continue
            for element in values:
                item = copy.deepcopy(parent)
                if isinstance(element, dict):
                    for key, child_value in element.items():
                        _set_nested(
                            item,
                            [*parts, str(key)],
                            copy.deepcopy(child_value),
                        )
                else:
                    _set_nested(item, list(parts), copy.deepcopy(element))
                expanded.append(item)
        rows = expanded
    return rows


def _apply_context_fields(
    record: dict[str, Any],
    *,
    context: dict[str, Any],
    context_fields: dict[str, str],
) -> None:
    for output_name, source_path in context_fields.items():
        normalized_source = _normalize_path_key(source_path)
        if normalized_source not in context and source_path not in context:
            continue
        value = context.get(normalized_source, context.get(source_path))
        target_parts = _split_property_path(output_name)
        if not target_parts:
            continue
        exists, _ = _get_nested(record, target_parts)
        if not exists:
            _set_nested(record, target_parts, copy.deepcopy(value))


def _apply_field_mappings(
    row: dict[str, Any],
    profile: StructuredParseProfileSpec,
) -> dict[str, Any]:
    mappings = {
        _normalize_path_key(old): _normalize_path_key(new)
        for old, new in profile.field_mappings.items()
        if str(old).strip() and str(new).strip()
    }
    if not mappings:
        return row
    result = dict(row)
    for old, new in mappings.items():
        if old not in result:
            continue
        value = result.pop(old)
        if new in result and result[new] != value:
            raise StructuredParseError(
                f"字段映射冲突：{old} -> {new}，目标字段已有不同值",
                field=new,
                rule="field_mapping_conflict",
                raw_preview=value,
            )
        result[new] = value
    ordered: dict[str, Any] = {}
    for mapped_name in mappings.values():
        if mapped_name in result:
            ordered[mapped_name] = result.pop(mapped_name)
    ordered.update(result)
    return ordered


def _list_paths(value: Any, prefix: str = "") -> list[str]:
    result: list[str] = []
    if isinstance(value, dict):
        for key, item in value.items():
            name = f"{prefix}.{key}" if prefix else str(key)
            if isinstance(item, list):
                result.append(name)
                continue
            if isinstance(item, dict):
                result.extend(_list_paths(item, name))
    return result


def _normalize_record(
    raw: Any,
    *,
    row_number: int,
    profile: StructuredParseProfileSpec,
    context: dict[str, Any],
    object_paths: list[tuple[str, ...]],
    collection_paths: list[tuple[str, ...]],
    expand_paths: list[tuple[str, ...]],
    stats: StructuredParseStats,
    flatten_arrays: bool,
) -> tuple[list[dict[str, Any]], list[str]]:
    if not isinstance(raw, dict):
        raise StructuredParseError(
            "记录必须是对象",
            row_number=row_number,
            rule="record_type",
            raw_preview=raw,
        )
    _depth(raw, maximum=profile.max_depth)
    record = copy.deepcopy(raw)
    _apply_context_fields(
        record,
        context=context,
        context_fields=profile.context_fields,
    )
    _apply_declared_containers(
        record,
        object_paths=object_paths,
        collection_paths=collection_paths,
        missing_strategy=profile.missing_collection_strategy,
        stats=stats,
        row_number=row_number,
    )
    expanded = _expand_record_paths(record, expand_paths)
    result: list[dict[str, Any]] = []
    duplicate_nodes = _list_paths(expanded[0]) if expanded else []
    for item in expanded:
        mapped = _apply_field_mappings(
            _flatten_record(item, flatten_arrays=flatten_arrays),
            profile,
        )
        result.append(mapped)
    return result, duplicate_nodes


def _extract_xml_local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _xml_tag_key(tag: str, strategy: str) -> str:
    if strategy == "local" or not tag.startswith("{"):
        return _extract_xml_local_name(tag)
    uri, local = tag[1:].split("}", 1)
    return f"{{{uri}}}{local}"


def _xml_path_parts(value: str) -> list[str]:
    return _split_path_segments(str(value or ""))


def _xml_stack_matches(stack: list[str], desired: list[str]) -> bool:
    if not desired or len(stack) < len(desired):
        return False
    return all(
        _path_part_equal(left, right, "xml")
        for left, right in zip(stack[-len(desired) :], desired)
    )


def _xml_element_value(
    element: ElementTree.Element,
    *,
    strategy: str,
    object_paths: set[tuple[str, ...]],
    collection_paths: set[tuple[str, ...]],
    stats: StructuredParseStats,
    relative_parts: tuple[str, ...] = (),
    row_number: int = 0,
    maximum_depth: int = MAX_STRUCTURED_DEPTH,
) -> Any:
    if len(relative_parts) > maximum_depth:
        raise StructuredParseError(
            f"XML 记录嵌套超过 {maximum_depth} 层限制",
            row_number=row_number,
            path="/".join(relative_parts),
        )
    children = list(element)
    attributes = {
        f"@{_xml_tag_key(key, strategy)}": value
        for key, value in element.attrib.items()
    }
    text = (element.text or "").strip()
    declared_object = relative_parts in object_paths
    declared_collection = relative_parts in collection_paths
    if not children:
        if text and (declared_object or declared_collection):
            stats.container_conflicts.append(
                {
                    "row_number": row_number,
                    "path": ".".join(relative_parts),
                    "declared": "object" if declared_object else "collection",
                    "actual": "leaf",
                }
            )
            stats.warn(
                f"XML 路径 {'/'.join(relative_parts)} 声明为容器，"
                "但数据表现为叶子值，已按声明的容器规则归一化。"
            )
        if attributes:
            value: dict[str, Any] = dict(attributes)
            if text:
                value["_text"] = text
            return value
        if text:
            if declared_object or declared_collection:
                return {"_text": text}
            return text
        if declared_object:
            return {}
        return None

    value = dict(attributes)
    if text:
        value["_text"] = text
        if declared_object or declared_collection:
            stats.container_conflicts.append(
                {
                    "row_number": row_number,
                    "path": ".".join(relative_parts),
                    "declared": "object" if declared_object else "collection",
                    "actual": "leaf_and_children",
                }
            )
            stats.warn(
                f"XML 路径 {'/'.join(relative_parts)} 同时包含文本和子节点，"
                "文本已保存在 _text 字段。"
            )
    counts = Counter(
        _xml_tag_key(child.tag, strategy)
        for child in children
    )
    if strategy == "local":
        namespaces_by_local: dict[str, set[str]] = {}
        for child in children:
            if not child.tag.startswith("{"):
                continue
            uri, local = child.tag[1:].split("}", 1)
            namespaces_by_local.setdefault(local, set()).add(uri)
        for local, uris in namespaces_by_local.items():
            if len(uris) > 1:
                stats.warn(
                    f"XML 本地名 {local} 对应多个命名空间："
                    + "、".join(sorted(uris))
                    + "；当前 namespace_strategy=local 会合并同名节点。"
                )
    for child in children:
        key = _xml_tag_key(child.tag, strategy)
        child_rel = (*relative_parts, key)
        child_value = _xml_element_value(
            child,
            strategy=strategy,
            object_paths=object_paths,
            collection_paths=collection_paths,
            stats=stats,
            relative_parts=child_rel,
            row_number=row_number,
            maximum_depth=maximum_depth,
        )
        repeated = child_rel in collection_paths or counts[key] > 1
        if repeated:
            if key not in stats.duplicate_nodes:
                stats.duplicate_nodes.append(key)
            existing = value.get(key)
            if not isinstance(existing, list):
                existing = [] if existing is None else [existing]
                value[key] = existing
            existing.append(child_value)
        else:
            value[key] = child_value
    return value


def _xml_iterparse(source: BinaryIO):
    parser = DefusedXMLParser(
        target=ElementTree.TreeBuilder(),
        forbid_dtd=True,
        forbid_entities=True,
        forbid_external=True,
    )
    return ElementTree.iterparse(
        source,
        events=("start", "end"),
        parser=parser,
    )


def _xml_discover_and_context(
    provider: _SourceProvider,
    profile: StructuredParseProfileSpec,
    *,
    stats: StructuredParseStats,
    cancel_check: Callable[[], None] | None,
) -> tuple[str, str, float, list[dict[str, Any]], dict[str, Any]]:
    path_counts: Counter[tuple[str, ...]] = Counter()
    parent_paths: dict[tuple[str, ...], tuple[str, ...]] = {}
    complexity: Counter[tuple[str, ...]] = Counter()
    stack: list[str] = []
    context: dict[str, Any] = {}
    configured_context = {
        _normalize_path_key(value): _xml_path_parts(value)
        for value in profile.context_fields.values()
        if str(value).strip()
    }
    with provider.open_binary() as stream:
        try:
            for event, element in _xml_iterparse(stream):
                if cancel_check is not None:
                    cancel_check()
                tag = _xml_tag_key(element.tag, profile.namespace_strategy)
                if event == "start":
                    stack.append(tag)
                    continue
                current = tuple(stack)
                path_counts[current] += 1
                parent_paths[current] = current[:-1]
                if element.attrib or len(element):
                    complexity[current] = max(
                        complexity[current],
                        len(element) + len(element.attrib),
                    )
                for source_path, configured_parts in configured_context.items():
                    if source_path not in context and _xml_stack_matches(
                        stack,
                        configured_parts,
                    ):
                        try:
                            context[source_path] = _xml_element_value(
                                element,
                                strategy=profile.namespace_strategy,
                                object_paths=set(),
                                collection_paths=set(),
                                stats=stats,
                            )
                        except Exception:
                            pass
                stack.pop()
        except DefusedXmlException as error:
            raise StructuredParseError(
                f"XML 安全校验失败：{error}",
                rule="xml_security",
            ) from error
        except ElementTree.ParseError as error:
            raise StructuredParseError(
                f"XML 第 {error.position[0]} 行第 {error.position[1]} 列解析失败：{error}",
                row_number=error.position[0],
                column=error.position[1],
            ) from error
    if not path_counts:
        raise StructuredParseError("XML 文件为空或不存在根节点")
    candidates: list[dict[str, Any]] = []
    for parts, count in path_counts.items():
        if not parts:
            continue
        parent = parent_paths.get(parts, ())
        parent_count = max(1, int(path_counts.get(parent, 0)))
        repetition = count / parent_count
        if count < 2 and complexity.get(parts, 0) <= 0:
            continue
        score = (
            repetition
            + min(25.0, count * 0.15)
            + min(2.0, complexity.get(parts, 0) * 0.1)
        )
        candidates.append(
            {
                "record_path": "/" + "/".join(parts),
                "record_count": count,
                "confidence": round(
                    min(0.99, 0.55 + min(0.4, repetition / 20.0)),
                    4,
                ),
                "score": round(score, 4),
                "depth": len(parts),
            }
        )
    candidates.sort(
        key=lambda item: (
            -float(item["score"]),
            int(item["depth"]),
            str(item["record_path"]),
        )
    )
    repeated = [
        item
        for item in candidates
        if int(item["record_count"]) > 1 and float(item["score"]) > 1.2
    ]
    if repeated:
        best = repeated[0]
        return (
            str(best["record_path"]),
            "repeated",
            float(best["confidence"]),
            candidates[:10],
            context,
        )
    root_parts = min(path_counts, key=len)
    root_path = "/" + "/".join(root_parts)
    if candidates and float(candidates[0]["score"]) > 1.2:
        best = candidates[0]
        if str(best["record_path"]) != root_path:
            return (
                str(best["record_path"]),
                "single",
                max(0.8, float(best["confidence"])),
                candidates[:10],
                context,
            )
    return (
        root_path,
        "root",
        0.98,
        [
            {
                "record_path": root_path,
                "record_count": 1,
                "confidence": 0.98,
                "score": 1.0,
                "depth": len(_xml_path_parts(root_path)),
            },
            *candidates[:9],
        ],
        context,
    )


def _emit_normalized(
    raw: Any,
    *,
    row_number: int,
    profile: StructuredParseProfileSpec,
    context: dict[str, Any],
    object_paths: list[tuple[str, ...]],
    collection_paths: list[tuple[str, ...]],
    expand_paths: list[tuple[str, ...]],
    stats: StructuredParseStats,
    flatten_arrays: bool,
    schema: StructuredSchemaAccumulator | None,
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    stats.raw_count += 1
    try:
        rows, duplicate_nodes = _normalize_record(
            raw,
            row_number=row_number,
            profile=profile,
            context=context,
            object_paths=object_paths,
            collection_paths=collection_paths,
            expand_paths=expand_paths,
            stats=stats,
            flatten_arrays=flatten_arrays,
        )
    except Exception as error:
        stats.reject(error, row_number=row_number, raw=raw)
        return []
    output: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for row in rows:
        stats.accepted_count += 1
        if schema is not None:
            try:
                schema.add(
                    row,
                    row_number=stats.accepted_count,
                    duplicate_nodes=duplicate_nodes,
                )
            except Exception as error:
                stats.accepted_count -= 1
                stats.reject(error, row_number=row_number, raw=raw)
                continue
        output.append(
            (
                row,
                {
                    "row_number": row_number,
                    "source_path": stats.record_path,
                    "format": stats.format,
                },
            )
        )
    return output


def _json_value_from_events(events: list[tuple[str, str, Any]]) -> Any:
    if not events:
        return None
    first_event = events[0][1]
    if first_event not in {"start_map", "start_array"}:
        return events[0][2]
    stack: list[dict[str, Any]] = []
    result: Any = None
    for _prefix, event, value in events:
        if event == "start_map":
            stack.append(
                {
                    "kind": "map",
                    "value": _DuplicateKeyDict(),
                    "key": None,
                }
            )
        elif event == "start_array":
            stack.append(
                {
                    "kind": "array",
                    "value": [],
                    "key": None,
                }
            )
        elif event == "map_key":
            if not stack or stack[-1]["kind"] != "map":
                raise StructuredParseError("JSON 对象事件结构无效")
            stack[-1]["key"] = value
        elif event in {"number", "string", "boolean", "null"}:
            if not stack:
                result = value
                continue
            frame = stack[-1]
            if frame["kind"] == "map":
                key = frame["key"]
                if key is None:
                    raise StructuredParseError("JSON 对象缺少键")
                frame["value"][key] = value
                frame["key"] = None
            else:
                frame["value"].append(value)
        elif event in {"end_map", "end_array"}:
            if not stack:
                raise StructuredParseError("JSON 容器结束事件无匹配开始")
            frame = stack.pop()
            container = frame["value"]
            if not stack:
                result = container
                continue
            parent = stack[-1]
            if parent["kind"] == "map":
                key = parent["key"]
                if key is None:
                    raise StructuredParseError("JSON 对象缺少键")
                parent["value"][key] = container
                parent["key"] = None
            else:
                parent["value"].append(container)
    return result


def _json_discover_and_context(
    provider: _SourceProvider,
    encoding: str,
    profile: StructuredParseProfileSpec,
    *,
    cancel_check: Callable[[], None] | None,
    stats: StructuredParseStats | None = None,
) -> tuple[
    str,
    str,
    float,
    list[dict[str, Any]],
    dict[str, Any],
    dict[str, str],
]:
    array_object_counts: Counter[str] = Counter()
    path_kinds: dict[str, str] = {}
    root_kind = "object"
    array_paths: set[str] = set()
    context: dict[str, Any] = {}
    context_events: dict[str, list[tuple[str, str, Any]]] = {}
    context_paths = {
        _normalize_path_key(value)
        for value in profile.context_fields.values()
        if str(value).strip()
    }
    parse_failure: Exception | None = None
    with provider.open_text(encoding) as stream:
        try:
            for prefix, event, value in ijson.parse(_Utf8BinaryReader(stream)):
                if cancel_check is not None:
                    cancel_check()
                if event == "start_array":
                    array_paths.add(prefix)
                    path_kinds[prefix] = "array"
                    if prefix == "":
                        root_kind = "array"
                elif event == "start_map":
                    path_kinds[prefix] = "object"
                    parent = ""
                    if prefix == "item":
                        parent = ""
                    elif prefix.endswith(".item"):
                        parent = prefix[:-5]
                    if (
                        parent in array_paths
                        and ".item." not in prefix
                        and not prefix.startswith("item.")
                    ):
                        array_object_counts[parent] += 1
                for context_path in context_paths:
                    if prefix == context_path or (
                        prefix.startswith(context_path + ".")
                    ):
                        context_events.setdefault(context_path, []).append(
                            (prefix, event, value)
                        )
        except Exception as error:
            parse_failure = error
    if parse_failure is not None and stats is not None:
        stats.warn(
            "JSON 文档存在无法继续解析的片段："
            f"{type(parse_failure).__name__}: {parse_failure}；"
            "已保留其之前的合法记录。"
        )
    for path, events in context_events.items():
        try:
            context[path] = _json_value_from_events(events)
        except Exception:
            continue
    candidates = [
        {
            "record_path": path,
            "record_count": count,
            "confidence": round(min(0.99, 0.72 + min(0.25, count / 1000)), 4),
            "score": float(count),
            "mode": "array",
        }
        for path, count in array_object_counts.items()
    ]
    candidates.sort(
        key=lambda item: (
            -int(item["record_count"]),
            len(_split_property_path(str(item["record_path"]))),
            str(item["record_path"]),
        )
    )
    if root_kind == "object" and (parse_failure is None or not candidates):
        # A JSON object without an explicit record_path is one business record.
        # Object arrays nested inside it remain arrays (or are exposed as
        # candidates for an explicit Profile record_path).
        return (
            "",
            "object",
            0.99,
            [
                {
                    "record_path": "",
                    "record_count": 1,
                    "confidence": 0.99,
                    "score": 1,
                    "mode": "object",
                },
                *candidates[:9],
            ],
            context,
            path_kinds,
        )
    if candidates:
        best = candidates[0]
        return (
            str(best["record_path"]),
            "array",
            float(best["confidence"]),
            candidates[:10],
            context,
            path_kinds,
        )
    if root_kind == "array":
        return (
            "",
            "array",
            0.85,
            [
                {
                    "record_path": "",
                    "record_count": 0,
                    "confidence": 0.85,
                    "score": 0,
                    "mode": "array",
                }
            ],
            context,
            path_kinds,
        )
    return "", "object", 0.99, [], context, path_kinds


def _json_record_events(
    provider: _SourceProvider,
    encoding: str,
    *,
    record_path: str,
    record_mode: str,
    cancel_check: Callable[[], None] | None,
    stats: StructuredParseStats | None = None,
) -> Iterator[tuple[Any, int]]:
    normalized_path = _normalize_path_key(record_path)
    record_prefix = (
        ""
        if record_mode == "object"
        else (
            f"{normalized_path}.item"
            if normalized_path
            else "item"
        )
    )
    with provider.open_text(encoding) as stream:
        try:
            parser = ijson.parse(_Utf8BinaryReader(stream))
            active = False
            depth = 0
            events: list[tuple[str, str, Any]] = []
            row_number = 0
            emitted_count = 0
            for prefix, event, value in parser:
                if cancel_check is not None:
                    cancel_check()
                if (
                    not active
                    and prefix == record_prefix
                    and event
                    in {
                        "start_map",
                        "start_array",
                        "number",
                        "string",
                        "boolean",
                        "null",
                    }
                ):
                    row_number += 1
                    if event in {"number", "string", "boolean", "null"}:
                        emitted_count += 1
                        yield value, row_number
                        continue
                    active = True
                    depth = 1
                    events = [(prefix, event, value)]
                    continue
                if not active:
                    continue
                events.append((prefix, event, value))
                if event in {"start_map", "start_array"}:
                    depth += 1
                elif event in {"end_map", "end_array"}:
                    depth -= 1
                    if depth == 0:
                        active = False
                        current_events = events
                        events = []
                        try:
                            current_value = _json_value_from_events(
                                current_events
                            )
                        except StructuredParseError as error:
                            if stats is not None:
                                stats.raw_count += 1
                                stats.reject(
                                    error,
                                    row_number=row_number,
                                )
                            continue
                        emitted_count += 1
                        yield current_value, row_number
                if len(events) > 2_000_000:
                    raise StructuredParseError(
                        "单条 JSON 记录的事件数量超过安全限制",
                        row_number=row_number,
                    )
        except StructuredParseError:
            raise
        except Exception as error:
            if emitted_count <= 0:
                raise StructuredParseError(
                    f"JSON 流式解析失败：{type(error).__name__}: {error}"
                ) from error
            if stats is not None:
                stats.raw_count += 1
                stats.reject(
                    StructuredParseError(
                        f"JSON 文档后部解析失败：{type(error).__name__}: {error}",
                        rule="json_parse",
                    )
                )


def _jsonl_records(
    provider: _SourceProvider,
    encoding: str,
    *,
    profile: StructuredParseProfileSpec,
    stats: StructuredParseStats,
    cancel_check: Callable[[], None] | None,
) -> Iterator[tuple[Any, int]]:
    line_number = 0
    with provider.open_text(encoding) as stream:
        try:
            for line_number, raw_line in enumerate(stream, start=1):
                if cancel_check is not None:
                    cancel_check()
                line = raw_line.rstrip("\r\n")
                if len(line) > profile.max_line_chars:
                    stats.raw_count += 1
                    stats.reject(
                        StructuredParseError(
                            f"第 {line_number} 行超过 {profile.max_line_chars} 字符限制",
                            row_number=line_number,
                            rule="line_length",
                            raw_preview=line,
                        ),
                        row_number=line_number,
                    )
                    continue
                if not line.strip():
                    continue
                try:
                    parsed = json.loads(line, object_pairs_hook=_DuplicateKeyDict)
                    if profile.record_path:
                        selected = _extract_json_path(parsed, profile.record_path)
                        if isinstance(selected, list):
                            for offset, item in enumerate(selected, start=1):
                                yield item, line_number * 1000 + offset
                        else:
                            yield selected, line_number
                    else:
                        yield parsed, line_number
                except Exception as error:
                    stats.raw_count += 1
                    stats.reject(
                        error
                        if isinstance(error, StructuredParseError)
                        else StructuredParseError(
                            f"JSONL 第 {line_number} 行解析失败：{error}",
                            row_number=line_number,
                            rule="jsonl_parse",
                            raw_preview=line,
                        ),
                        row_number=line_number,
                        raw=line,
                    )
        except UnicodeDecodeError as error:
            raise StructuredParseError(
                f"JSONL 第 {line_number + 1} 行无法按 {encoding} 严格解码"
            ) from error


def _yaml_loader():
    import yaml

    class UniqueKeySafeLoader(yaml.SafeLoader):
        pass

    def construct_mapping(loader, node, deep=False):
        loader.flatten_mapping(node)
        mapping = _DuplicateKeyDict()
        for key_node, value_node in node.value:
            key = loader.construct_object(key_node, deep=deep)
            try:
                hash(key)
            except TypeError as error:
                raise StructuredParseError(
                    "YAML 映射键必须是可哈希标量",
                    rule="yaml_key",
                ) from error
            if key in mapping:
                raise _DuplicateKeyError(
                    f"YAML 映射存在重复键：{key}",
                    field=str(key),
                    rule="duplicate_key",
                )
            mapping[key] = loader.construct_object(value_node, deep=deep)
        return mapping

    UniqueKeySafeLoader.add_constructor(
        yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
        construct_mapping,
    )
    return yaml, UniqueKeySafeLoader


def _yaml_records(
    provider: _SourceProvider,
    encoding: str,
    profile: StructuredParseProfileSpec,
    stats: StructuredParseStats | None = None,
) -> Iterator[tuple[Any, int, dict[str, Any]]]:
    yaml, loader = _yaml_loader()
    with provider.open_binary() as binary:
        content = binary.read()
    if len(content) > min(MAX_YAML_BYTES, profile.max_staged_bytes):
        raise StructuredParseError(
            f"YAML 文件超过 {min(MAX_YAML_BYTES, profile.max_staged_bytes) // (1024 * 1024)} MB 安全限制"
        )
    text = decode_text(content, encoding=encoding)
    if _DANGEROUS_YAML_TAG.search(text):
        raise StructuredParseError("YAML 禁止危险标签或任意对象反序列化")
    anchors = 0
    aliases = 0
    try:
        for event in yaml.parse(text):
            if getattr(event, "anchor", None):
                anchors += 1
            if isinstance(event, yaml.events.AliasEvent):
                aliases += 1
            if anchors > 100 or aliases > 100:
                raise StructuredParseError(
                    "YAML 锚点或别名数量超过安全限制"
                )
    except StructuredParseError:
        raise
    except Exception as error:
        raise StructuredParseError(
            f"YAML 语法解析失败：{type(error).__name__}: {error}"
        ) from error
    selected_indices = set(profile.document_indices)
    try:
        for index, document in enumerate(yaml.load_all(text, Loader=loader)):
            if selected_indices and index not in selected_indices:
                continue
            _depth(document, maximum=profile.max_depth)
            document_context: dict[str, Any] = {}
            for source_path in profile.context_fields.values():
                try:
                    document_context[_normalize_path_key(source_path)] = (
                        _extract_json_path(document, source_path)
                    )
                except StructuredParseError:
                    continue
            selected = (
                _extract_json_path(document, profile.record_path)
                if profile.record_path
                else document
            )
            discovered_path = ""
            if (
                not profile.record_path
                and isinstance(selected, dict)
                and len(selected) == 1
            ):
                only_key, only_value = next(iter(selected.items()))
                if (
                    isinstance(only_value, list)
                    and only_value
                    and all(isinstance(item, dict) for item in only_value)
                ):
                    discovered_path = str(only_key)
                    selected = only_value
            if isinstance(selected, list):
                if stats is not None and discovered_path:
                    stats.record_path = discovered_path
                    stats.record_mode = "array"
                    stats.record_confidence = 0.95
                    stats.record_candidates = [
                        {
                            "record_path": discovered_path,
                            "record_count": len(selected),
                            "confidence": 0.95,
                            "mode": "array",
                        }
                    ]
                for offset, item in enumerate(selected, start=1):
                    yield item, index * 1000 + offset, document_context
            else:
                yield selected, index + 1, document_context
    except StructuredParseError:
        raise
    except Exception as error:
        raise StructuredParseError(
            f"YAML 解析失败：{type(error).__name__}: {error}"
        ) from error


def _iter_tsv_records(
    provider: _SourceProvider,
    encoding: str,
    profile: StructuredParseProfileSpec,
    *,
    stats: StructuredParseStats,
    cancel_check: Callable[[], None] | None,
    metadata_out: dict[str, Any],
) -> Iterator[tuple[dict[str, Any], int]]:
    """Detect TSV headers from a bounded sample, then stream the remaining rows."""

    plan = SheetParsePlan.from_value(
        {
            "header_mode": profile.header_mode,
            "header_row": profile.header_row,
            "data_start_row": profile.data_start_row,
        }
    )
    sample_limit = max(
        HEADER_SCAN_LIMIT + 20,
        int(profile.header_row or 0) + 20,
    )
    sample_rows: list[tuple[int, list[str]]] = []

    def parse_line(
        line_number: int,
        raw_line: str,
    ) -> tuple[list[str] | None, bool]:
        line = raw_line.rstrip("\r\n")
        if len(line) > profile.max_line_chars:
            stats.raw_count += 1
            stats.reject(
                StructuredParseError(
                    f"TSV 第 {line_number} 行超过 {profile.max_line_chars} 字符限制",
                    row_number=line_number,
                    rule="line_length",
                    raw_preview=line,
                ),
                row_number=line_number,
            )
            return None, False
        if not line.strip():
            return None, False
        try:
            parsed = next(
                csv.reader(
                    [line],
                    delimiter="\t",
                    strict=True,
                    quotechar='"',
                )
            )
        except csv.Error as error:
            stats.raw_count += 1
            stats.reject(
                StructuredParseError(
                    f"TSV 第 {line_number} 行引号或列格式无效：{error}",
                    row_number=line_number,
                    rule="tsv_syntax",
                    raw_preview=line,
                ),
                row_number=line_number,
            )
            return None, False
        return [str(item) for item in parsed], True

    with provider.open_text(encoding) as stream:
        try:
            line_iter = iter(stream)
            line_number = 0
            while len(sample_rows) < sample_limit:
                try:
                    raw_line = next(line_iter)
                except StopIteration:
                    break
                except UnicodeDecodeError as error:
                    raise StructuredParseError(
                        f"TSV 无法按 {encoding} 严格解码"
                    ) from error
                line_number += 1
                if cancel_check is not None:
                    cancel_check()
                values, keep = parse_line(line_number, raw_line)
                if values is not None:
                    sample_rows.append((line_number, values))
            if not sample_rows:
                metadata_out.update(
                    {
                        "columns": [],
                        "header_mode": profile.header_mode,
                        "header_row": profile.header_row,
                        "data_start_row": profile.data_start_row,
                        "warnings": [],
                        "header_candidates": [],
                        "recommended_header_row": None,
                        "header_confidence": 0,
                        "requires_header_confirmation": False,
                    }
                )
                return
            header_sample_rows = sample_rows
            if profile.header_mode == "auto" and len(sample_rows) >= 2:
                width_counts = Counter(
                    len(values)
                    for _number, values in sample_rows
                )
                modal_width, modal_count = width_counts.most_common(1)[0]
                if modal_count >= 2 and len(width_counts) > 1:
                    header_sample_rows = [
                        (number, values)
                        for number, values in sample_rows
                        if len(values) == modal_width
                    ]
            sample_parsed = parse_tabular_rows(header_sample_rows, plan)
            header_row = sample_parsed.get("header_row")
            header_values = next(
                (
                    values
                    for number, values in sample_rows
                    if number == header_row
                ),
                [],
            )
            if header_values:
                columns = unique_columns(header_values)
                expected_width: int | None = len(header_values)
            elif profile.header_mode == "none":
                columns = [
                    f"column_{index + 1}"
                    for index in range(len(sample_rows[0][1]))
                ]
                expected_width = len(columns)
            else:
                expected_width = Counter(
                    len(values)
                    for _number, values in sample_rows
                ).most_common(1)[0][0]
                columns = [
                    f"column_{index + 1}"
                    for index in range(expected_width)
                ]
            warnings = list(sample_parsed["warnings"])
            if header_values:
                normalized_headers = [
                    " ".join(str(value).split()).strip()
                    for value in header_values
                ]
                if any(not value for value in normalized_headers):
                    warnings.append(
                        "TSV 表头包含空列名，已按 column_序号 确定性命名。"
                    )
                folded_headers = [
                    value.casefold()
                    for value in normalized_headers
                    if value
                ]
                if len(folded_headers) != len(set(folded_headers)):
                    warnings.append(
                        "TSV 表头包含重复列名，已追加确定性后缀。"
                    )
            metadata_out.update(
                {
                    "columns": columns,
                    "header_mode": sample_parsed["header_mode"],
                    "header_row": sample_parsed["header_row"],
                    "data_start_row": sample_parsed["data_start_row"],
                    "warnings": warnings,
                    "header_candidates": sample_parsed["header_candidates"],
                    "recommended_header_row": sample_parsed[
                        "recommended_header_row"
                    ],
                    "header_confidence": sample_parsed[
                        "header_confidence"
                    ],
                    "requires_header_confirmation": sample_parsed[
                        "requires_header_confirmation"
                    ],
                    "parse_plan": sample_parsed["parse_plan"],
                }
            )

            def emit_row(
                row_number: int,
                values: list[str],
            ) -> dict[str, Any] | None:
                if header_row is not None and row_number <= header_row:
                    return None
                if (
                    expected_width is not None
                    and len(values) != expected_width
                ):
                    stats.raw_count += 1
                    stats.reject(
                        StructuredParseError(
                            f"TSV 第 {row_number} 行有 {len(values)} 列，表头要求 {expected_width} 列",
                            row_number=row_number,
                            rule="column_count",
                            raw_preview=values,
                        ),
                        row_number=row_number,
                    )
                    return None
                padded = [
                    *values,
                    *([""] * max(0, len(columns) - len(values))),
                ]
                parsed_row = normalize_row(
                    {
                        column: padded[index]
                        for index, column in enumerate(columns)
                    }
                )
                if any(
                    value not in (None, "")
                    for value in parsed_row.values()
                ):
                    return parsed_row
                return None

            for row_number, values in sample_rows:
                parsed_row = emit_row(row_number, values)
                if parsed_row is not None:
                    yield parsed_row, row_number
            for raw_line in line_iter:
                line_number += 1
                if cancel_check is not None:
                    cancel_check()
                values, _keep = parse_line(line_number, raw_line)
                if values is None:
                    continue
                parsed_row = emit_row(line_number, values)
                if parsed_row is not None:
                    yield parsed_row, line_number
        except StructuredParseError:
            raise
        except UnicodeDecodeError as error:
            raise StructuredParseError(
                f"TSV 无法按 {encoding} 严格解码"
            ) from error


def _jsonl_candidates(
    provider: _SourceProvider,
    encoding: str,
    profile: StructuredParseProfileSpec,
    *,
    cancel_check: Callable[[], None] | None,
) -> list[dict[str, Any]]:
    valid = 0
    with provider.open_text(encoding) as stream:
        for line_number, raw_line in enumerate(stream, start=1):
            if cancel_check is not None:
                cancel_check()
            line = raw_line.strip()
            if not line:
                continue
            if len(line) > profile.max_line_chars:
                continue
            try:
                item = json.loads(line, object_pairs_hook=_DuplicateKeyDict)
            except Exception:
                continue
            if isinstance(item, dict):
                valid += 1
                if valid >= 100:
                    break
    return [
        {
            "record_path": profile.record_path,
            "record_count": valid,
            "confidence": 0.99,
            "mode": "object_per_line",
            "score": float(valid),
        }
    ] if valid else []


def stream_structured_file(
    filename: str,
    source: bytes | bytearray | Path | str | BinaryIO,
    *,
    profile: StructuredParseProfileSpec | dict[str, Any] | None = None,
    source_context: dict[str, Any] | None = None,
    stats: StructuredParseStats | None = None,
    schema: StructuredSchemaAccumulator | None = None,
    cancel_check: Callable[[], None] | None = None,
) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
    """Stream normalized records while accumulating the complete schema."""

    file_format = structured_format(filename)
    if not file_format:
        raise StructuredParseError("不支持的扩展名")
    context = source_context or {}
    raw_profile: Any = (
        profile
        if profile is not None
        else context.get("structured_profile")
        if isinstance(context.get("structured_profile"), dict)
        else context.get("parse_profile")
        if isinstance(context.get("parse_profile"), dict)
        else {}
    )
    if not raw_profile:
        raw_profile = {"namespace_strategy": "local"}
    if isinstance(raw_profile, dict) and raw_profile.get("config") is not None:
        raw_profile = raw_profile.get("config") or {}
    spec = StructuredParseProfileSpec.from_value(raw_profile).for_format(file_format)
    if not spec.record_path:
        plan = context.get("parse_plan")
        if isinstance(plan, dict) and plan.get("record_path"):
            spec = StructuredParseProfileSpec.from_value(
                {
                    **spec.to_dict(),
                    "record_path": str(plan.get("record_path") or ""),
                }
            )
    stats = stats or StructuredParseStats()
    stats.format = file_format
    provider = _SourceProvider(source)
    try:
        encoding, encoding_warnings = _detect_encoding(
            provider,
            file_format=file_format,
            profile=spec,
        )
        stats.encoding = encoding
        for warning in encoding_warnings:
            stats.warn(warning)
        flatten_arrays = bool(context.get("flatten_arrays"))
        record_path = spec.record_path

        if file_format == "xml":
            if record_path:
                record_mode = "explicit"
                confidence = 1.0
                candidates = [
                    {
                        "record_path": record_path,
                        "record_count": 0,
                        "confidence": 1.0,
                        "mode": "explicit",
                    }
                ]
                context_values: dict[str, Any] = {}
            else:
                (
                    record_path,
                    record_mode,
                    confidence,
                    candidates,
                    context_values,
                ) = _xml_discover_and_context(
                    provider,
                    spec,
                    stats=stats,
                    cancel_check=cancel_check,
                )
            stats.record_path = record_path
            stats.record_mode = record_mode
            stats.record_confidence = confidence
            stats.record_candidates = candidates
            record_parts = _xml_path_parts(record_path)
            object_paths = _normalize_relative_paths(
                spec.object_paths,
                record_path=record_path,
                file_format="xml",
            )
            collection_paths = _normalize_relative_paths(
                spec.collection_paths,
                record_path=record_path,
                file_format="xml",
            )
            expand_paths = _normalize_relative_paths(
                spec.expand_paths,
                record_path=record_path,
                file_format="xml",
            )
            stats.collection_paths = [
                "/".join(item)
                for item in collection_paths
            ]
            configured_context = {
                _normalize_path_key(value): _xml_path_parts(value)
                for value in spec.context_fields.values()
                if str(value).strip()
            }
            with provider.open_binary() as stream:
                stack: list[str] = []
                row_number = 0
                try:
                    for event, element in _xml_iterparse(stream):
                        if cancel_check is not None:
                            cancel_check()
                        tag = _xml_tag_key(element.tag, spec.namespace_strategy)
                        if event == "start":
                            stack.append(tag)
                            continue
                        for source_path, configured_parts in configured_context.items():
                            if source_path not in context_values and _xml_stack_matches(
                                stack,
                                configured_parts,
                            ):
                                try:
                                    context_values[source_path] = _xml_element_value(
                                        element,
                                        strategy=spec.namespace_strategy,
                                        object_paths=set(),
                                        collection_paths=set(),
                                        stats=stats,
                                    )
                                except Exception:
                                    pass
                        if _xml_stack_matches(stack, record_parts):
                            row_number += 1
                            try:
                                raw = _xml_element_value(
                                    element,
                                    strategy=spec.namespace_strategy,
                                    object_paths=set(object_paths),
                                    collection_paths=set(collection_paths),
                                    stats=stats,
                                    row_number=row_number,
                                    maximum_depth=spec.max_depth,
                                )
                                if not isinstance(raw, dict):
                                    raw = {"_text": raw}
                                normalized = _emit_normalized(
                                    raw,
                                    row_number=row_number,
                                    profile=spec,
                                    context=context_values,
                                    object_paths=object_paths,
                                    collection_paths=collection_paths,
                                    expand_paths=expand_paths,
                                    stats=stats,
                                    flatten_arrays=flatten_arrays,
                                    schema=schema,
                                )
                                for item in normalized:
                                    yield item
                            except Exception as error:
                                stats.reject(
                                    error,
                                    row_number=row_number,
                                    raw=element.attrib or (element.text or ""),
                                )
                            element.clear()
                        stack.pop()
                except DefusedXmlException as error:
                    raise StructuredParseError(
                        f"XML 安全校验失败：{error}",
                        rule="xml_security",
                    ) from error
                except ElementTree.ParseError as error:
                    if stats.accepted_count <= 0:
                        raise StructuredParseError(
                            f"XML 第 {error.position[0]} 行第 {error.position[1]} 列解析失败：{error}",
                            row_number=error.position[0],
                            column=error.position[1],
                        ) from error
                    stats.reject(
                        StructuredParseError(
                            f"XML 第 {error.position[0]} 行第 {error.position[1]} 列解析失败：{error}",
                            row_number=error.position[0],
                            column=error.position[1],
                            rule="xml_parse",
                        ),
                        row_number=error.position[0],
                    )
            stats.context = context_values
            return

        if file_format == "json":
            (
                discovered_path,
                record_mode,
                confidence,
                candidates,
                context_values,
                path_kinds,
            ) = _json_discover_and_context(
                provider,
                encoding,
                spec,
                cancel_check=cancel_check,
                stats=stats,
            )
            record_path = record_path or discovered_path
            if record_path:
                normalized_path = _normalize_path_key(record_path)
                discovered_kind = path_kinds.get(normalized_path)
                if discovered_path != record_path and discovered_kind is None:
                    raise StructuredParseError(
                        f"JSON 记录路径不存在：{record_path}",
                        path=record_path,
                    )
                record_mode = "array" if discovered_kind == "array" else "object"
            stats.record_path = record_path
            stats.record_mode = record_mode
            stats.record_confidence = confidence
            stats.record_candidates = candidates
            stats.context = dict(context_values)
            object_paths = _normalize_relative_paths(
                spec.object_paths,
                record_path=record_path,
                file_format="json",
            )
            collection_paths = _normalize_relative_paths(
                spec.collection_paths,
                record_path=record_path,
                file_format="json",
            )
            expand_paths = _normalize_relative_paths(
                spec.expand_paths,
                record_path=record_path,
                file_format="json",
            )
            stats.collection_paths = [
                ".".join(item)
                for item in collection_paths
            ]
            for raw, row_number in _json_record_events(
                provider,
                encoding,
                record_path=record_path,
                record_mode=record_mode,
                cancel_check=cancel_check,
                stats=stats,
            ):
                for item in _emit_normalized(
                    raw,
                    row_number=row_number,
                    profile=spec,
                    context=context_values,
                    object_paths=object_paths,
                    collection_paths=collection_paths,
                    expand_paths=expand_paths,
                    stats=stats,
                    flatten_arrays=flatten_arrays,
                    schema=schema,
                ):
                    yield item
            return

        if file_format == "jsonl":
            candidates = _jsonl_candidates(
                provider,
                encoding,
                spec,
                cancel_check=cancel_check,
            )
            stats.record_path = spec.record_path
            stats.record_mode = "object_per_line"
            stats.record_confidence = 0.99
            stats.record_candidates = candidates
            for raw, row_number in _jsonl_records(
                provider,
                encoding,
                profile=spec,
                stats=stats,
                cancel_check=cancel_check,
            ):
                for item in _emit_normalized(
                    raw,
                    row_number=row_number,
                    profile=spec,
                    context={},
                    object_paths=[],
                    collection_paths=[],
                    expand_paths=[],
                    stats=stats,
                    flatten_arrays=flatten_arrays,
                    schema=schema,
                ):
                    yield item
            return

        if file_format == "yaml":
            record_path = spec.record_path
            stats.record_path = record_path
            stats.record_mode = "document"
            stats.record_confidence = 0.99
            stats.record_candidates = [
                {
                    "record_path": record_path,
                    "record_count": 0,
                    "confidence": 0.99,
                    "mode": "document",
                }
            ]
            object_paths = _normalize_relative_paths(
                spec.object_paths,
                record_path=record_path,
                file_format="yaml",
            )
            collection_paths = _normalize_relative_paths(
                spec.collection_paths,
                record_path=record_path,
                file_format="yaml",
            )
            expand_paths = _normalize_relative_paths(
                spec.expand_paths,
                record_path=record_path,
                file_format="yaml",
            )
            yaml_context: dict[str, Any] = {}
            for raw, row_number, document_context in _yaml_records(
                provider,
                encoding,
                spec,
                stats,
            ):
                if document_context:
                    yaml_context.update(document_context)
                for item in _emit_normalized(
                    raw,
                    row_number=row_number,
                    profile=spec,
                    context=document_context,
                    object_paths=object_paths,
                    collection_paths=collection_paths,
                    expand_paths=expand_paths,
                    stats=stats,
                    flatten_arrays=flatten_arrays,
                    schema=schema,
                ):
                    yield item
            if yaml_context:
                stats.context = yaml_context
            return

        if file_format == "tsv":
            tsv_meta: dict[str, Any] = {}
            stats.record_path = ""
            stats.record_mode = "table"
            stats.context = {"__tsv_metadata": tsv_meta}
            for raw, row_number in _iter_tsv_records(
                provider,
                encoding,
                spec,
                stats=stats,
                cancel_check=cancel_check,
                metadata_out=tsv_meta,
            ):
                for item in _emit_normalized(
                    raw,
                    row_number=row_number,
                    profile=spec,
                    context={},
                    object_paths=[],
                    collection_paths=[],
                    expand_paths=[],
                    stats=stats,
                    flatten_arrays=flatten_arrays,
                    schema=schema,
                ):
                    yield item
            stats.record_confidence = float(
                tsv_meta.get("header_confidence") or 0
            )
            stats.record_candidates = [
                {
                    "record_path": "",
                    "record_count": stats.accepted_count,
                    "confidence": stats.record_confidence,
                    "mode": "tsv",
                }
            ]
            for warning in tsv_meta.get("warnings") or []:
                stats.warn(str(warning))
            return
        raise StructuredParseError("不支持的结构化文件格式")
    finally:
        provider.close()


def _metadata_for_stats(
    *,
    stats: StructuredParseStats,
    schema: StructuredSchemaAccumulator,
    tsv_meta: dict[str, Any] | None = None,
    profile: StructuredParseProfileSpec | None = None,
) -> dict[str, Any]:
    field_schema = schema.to_schema()
    columns = [str(item["name"]) for item in field_schema]
    warnings = list(stats.warnings)
    for warning in (tsv_meta or {}).get("warnings") or []:
        if str(warning) not in warnings:
            warnings.append(str(warning))
    if stats.rejected_count:
        warnings.append(f"发现 {stats.rejected_count} 条无法解析或不符合规则的记录。")
    if schema.late_variant_fields:
        warnings.append(
            "第 20 条之后发现新字段，已按完整文件 Schema 合并："
            + "、".join(schema.late_variant_fields[:50])
        )
    for conflict in schema.path_conflicts:
        paths = " / ".join(
            str(item) for item in conflict.get("paths") or []
        )
        warnings.append(
            "检测到同一路径在记录中表现为叶子和容器两种形态"
            f"（{paths}），请通过 Profile 的 object_paths/collection_paths 明确声明。"
        )
    if profile is not None:
        warnings.append("完整 Schema 以全量扫描结果为准，前 20 条仅用于页面预览。")
    return {
        "format": stats.format,
        "encoding": stats.encoding,
        "record_path": stats.record_path,
        "record_mode": stats.record_mode,
        "record_confidence": stats.record_confidence,
        "record_candidates": stats.record_candidates,
        "context_fields": dict(profile.context_fields) if profile else {},
        "context_values": {
            key: value
            for key, value in stats.context.items()
            if key != "__tsv_metadata"
        },
        "collection_paths": list(stats.collection_paths),
        "duplicate_nodes": list(stats.duplicate_nodes),
        "container_conflicts": [
            *list(stats.container_conflicts),
            *list(schema.path_conflicts),
        ],
        "row_count": stats.accepted_count,
        "raw_row_count": stats.raw_count,
        "column_count": len(columns),
        "columns": columns,
        "field_schema": field_schema,
        "schema_version": schema_signature(field_schema),
        "schema_source": "full_scan",
        "late_variant_fields": list(schema.late_variant_fields),
        "rejected_rows": list(stats.rejected_rows),
        "rejected_count": stats.rejected_count,
        "parse_error_count": stats.rejected_count,
        "rejected_truncated": stats.rejected_count > len(stats.rejected_rows),
        "warnings": warnings,
        "extraction_status": "warning" if stats.rejected_count else "success",
        **(tsv_meta or {}),
    }


def build_structured_metadata(
    *,
    stats: StructuredParseStats,
    schema: StructuredSchemaAccumulator,
    tsv_meta: dict[str, Any] | None = None,
    profile: StructuredParseProfileSpec | None = None,
) -> dict[str, Any]:
    """Public metadata builder shared by the segment staging pipeline."""

    return _metadata_for_stats(
        stats=stats,
        schema=schema,
        tsv_meta=tsv_meta,
        profile=profile,
    )


def _profile_spec(
    profile: StructuredParseProfileSpec | dict[str, Any] | None,
    *,
    file_format: str,
) -> StructuredParseProfileSpec:
    raw: Any = (
        profile
        if profile is not None
        else {"namespace_strategy": "local"}
    )
    if isinstance(raw, dict) and raw.get("config") is not None:
        raw = raw.get("config") or {}
    return StructuredParseProfileSpec.from_value(raw).for_format(file_format)


def inspect_structured_file(
    filename: str,
    content: bytes,
    *,
    profile: StructuredParseProfileSpec | dict[str, Any] | None = None,
    preview_limit: int = 20,
) -> dict[str, Any]:
    file_format = structured_format(filename)
    if not file_format:
        raise StructuredParseError("不支持的扩展名")
    profile_explicit = profile is not None
    spec = _profile_spec(profile, file_format=file_format)
    stats = StructuredParseStats()
    schema = StructuredSchemaAccumulator(spec, preview_size=preview_limit)
    preview_rows: list[dict[str, Any]] = []
    for row, _location in stream_structured_file(
        filename,
        content,
        profile=spec,
        stats=stats,
        schema=schema,
    ):
        if len(preview_rows) < preview_limit:
            preview_rows.append(row)
    tsv_meta = dict(stats.context.pop("__tsv_metadata", {}) or {})
    metadata = _metadata_for_stats(
        stats=stats,
        schema=schema,
        tsv_meta=tsv_meta,
        profile=spec,
    )
    columns = list(metadata.get("columns") or [])
    tsv_parse_plan = dict(metadata.get("parse_plan") or {})
    return {
        "preview_type": "table",
        "columns": columns,
        "rows": preview_rows,
        "metadata": {
            **metadata,
            "file_format": file_format,
            "nested_fields": sorted(
                {
                    key
                    for row in preview_rows
                    for key in row
                    if "." in key or "[" in key
                }
            )[:200],
            "array_fields": sorted(
                {
                    key
                    for row in preview_rows
                    for key, value in row.items()
                    if isinstance(value, list)
                }
            )[:200],
        },
        "warnings": list(metadata.get("warnings") or []),
        "rejected_rows": list(metadata.get("rejected_rows") or []),
        "header_mode": str(
            metadata.get("header_mode") or spec.header_mode
        ),
        "header_row": metadata.get("header_row"),
        "data_start_row": metadata.get("data_start_row"),
        "header_candidates": list(
            metadata.get("header_candidates") or []
        ),
        "recommended_header_row": metadata.get(
            "recommended_header_row"
        ),
        "header_confidence": float(
            metadata.get("header_confidence") or 0
        ),
        "requires_header_confirmation": bool(
            metadata.get("requires_header_confirmation")
        ),
        "parse_plan": {
            **tsv_parse_plan,
            "record_path": stats.record_path,
            **(
                {"structured_profile": spec.to_dict()}
                if profile_explicit
                else {}
            ),
        },
    }


def inspect_structured_path(
    filename: str,
    path: str | Path,
    *,
    profile: StructuredParseProfileSpec | dict[str, Any] | None = None,
    preview_limit: int = 20,
) -> dict[str, Any]:
    file_format = structured_format(filename)
    if not file_format:
        raise StructuredParseError("不支持的扩展名")
    profile_explicit = profile is not None
    spec = _profile_spec(profile, file_format=file_format)
    stats = StructuredParseStats()
    schema = StructuredSchemaAccumulator(spec, preview_size=preview_limit)
    preview_rows: list[dict[str, Any]] = []
    for row, _location in stream_structured_file(
        filename,
        path,
        profile=spec,
        stats=stats,
        schema=schema,
    ):
        if len(preview_rows) < preview_limit:
            preview_rows.append(row)
    tsv_meta = dict(stats.context.pop("__tsv_metadata", {}) or {})
    metadata = _metadata_for_stats(
        stats=stats,
        schema=schema,
        tsv_meta=tsv_meta,
        profile=spec,
    )
    tsv_parse_plan = dict(metadata.get("parse_plan") or {})
    return {
        "preview_type": "table",
        "columns": list(metadata.get("columns") or []),
        "rows": preview_rows,
        "metadata": {
            **metadata,
            "file_format": file_format,
        },
        "warnings": list(metadata.get("warnings") or []),
        "rejected_rows": list(metadata.get("rejected_rows") or []),
        "header_mode": str(
            metadata.get("header_mode") or spec.header_mode
        ),
        "header_row": metadata.get("header_row"),
        "data_start_row": metadata.get("data_start_row"),
        "header_candidates": list(
            metadata.get("header_candidates") or []
        ),
        "recommended_header_row": metadata.get(
            "recommended_header_row"
        ),
        "header_confidence": float(
            metadata.get("header_confidence") or 0
        ),
        "requires_header_confirmation": bool(
            metadata.get("requires_header_confirmation")
        ),
        "parse_plan": {
            **tsv_parse_plan,
            "record_path": stats.record_path,
            **(
                {"structured_profile": spec.to_dict()}
                if profile_explicit
                else {}
            ),
        },
    }


def parse_structured_source(
    filename: str,
    source: bytes | bytearray | Path | str | BinaryIO,
    *,
    source_context: dict[str, Any] | None = None,
    cancel_check: Callable[[], None] | None = None,
    profile: StructuredParseProfileSpec | dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    context = dict(source_context or {})
    if profile is not None:
        context["structured_profile"] = (
            profile.to_dict()
            if isinstance(profile, StructuredParseProfileSpec)
            else profile
        )
    file_format = structured_format(filename)
    if not file_format:
        raise StructuredParseError("不支持的结构化文件格式")
    raw_profile = context.get("structured_profile", {})
    if not raw_profile and profile is None:
        raw_profile = {"namespace_strategy": "local"}
    if isinstance(raw_profile, dict) and raw_profile.get("config") is not None:
        raw_profile = raw_profile.get("config") or {}
    spec = StructuredParseProfileSpec.from_value(raw_profile).for_format(file_format)
    stats = StructuredParseStats()
    schema = StructuredSchemaAccumulator(spec)
    rows: list[dict[str, Any]] = []
    for row, _location in stream_structured_file(
        filename,
        source,
        profile=spec,
        source_context=context,
        stats=stats,
        schema=schema,
        cancel_check=cancel_check,
    ):
        rows.append(row)
    tsv_meta = dict(stats.context.pop("__tsv_metadata", {}) or {})
    metadata = _metadata_for_stats(
        stats=stats,
        schema=schema,
        tsv_meta=tsv_meta,
        profile=spec,
    )
    metadata["flatten_arrays"] = bool(context.get("flatten_arrays"))
    metadata["row_count"] = len(rows)
    if not rows and stats.rejected_count:
        raise StructuredParseError(
            "所有结构化记录均未通过解析与归一化校验："
            + json.dumps(
                stats.rejected_rows[:5],
                ensure_ascii=False,
                default=str,
            )
        )
    return rows, metadata


def parse_structured_file(
    filename: str,
    content: bytes,
    *,
    source_context: dict[str, Any] | None = None,
    cancel_check: Callable[[], None] | None = None,
    profile: StructuredParseProfileSpec | dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    return parse_structured_source(
        filename,
        content,
        source_context=source_context,
        cancel_check=cancel_check,
        profile=profile,
    )


def parse_structured_path(
    filename: str,
    path: str | Path,
    *,
    profile: StructuredParseProfileSpec | dict[str, Any] | None = None,
    source_context: dict[str, Any] | None = None,
    cancel_check: Callable[[], None] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    return parse_structured_source(
        filename,
        path,
        source_context=source_context,
        cancel_check=cancel_check,
        profile=profile,
    )
