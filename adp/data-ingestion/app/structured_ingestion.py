# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import csv
import io
import json
import re
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from xml.etree import ElementTree

from .config import MAX_TABULAR_ROWS
from .tabular_plan import parse_tabular_rows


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
_WRAPPER_KEYS = ("data", "items", "records", "rows", "results", "list")
_DANGEROUS_YAML_TAG = re.compile(r"!!(?:python|java|ruby|perl|object)", re.I)


def decode_text(content: bytes) -> str:
    for encoding in ("utf-8-sig", "utf-8", "gb18030", "big5"):
        try:
            return content.decode(encoding)
        except UnicodeDecodeError:
            continue
    return content.decode("utf-8", errors="replace")


class StructuredParseError(ValueError):
    def __init__(
        self,
        message: str,
        *,
        row_number: int | None = None,
        column: int | None = None,
    ) -> None:
        super().__init__(message)
        self.row_number = row_number
        self.column = column


def structured_format(filename: str) -> str:
    return STRUCTURED_EXTENSIONS.get(Path(filename).suffix.lower(), "")


def _depth(value: Any, current: int = 0) -> int:
    if current > MAX_STRUCTURED_DEPTH:
        raise StructuredParseError(
            f"结构化数据嵌套超过 {MAX_STRUCTURED_DEPTH} 层限制"
        )
    if isinstance(value, dict):
        return max(
            (_depth(item, current + 1) for item in value.values()),
            default=current + 1,
        )
    if isinstance(value, list):
        return max(
            (_depth(item, current + 1) for item in value),
            default=current + 1,
        )
    return current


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
            flattened[name] = item
    return flattened


def _extract_json_path(value: Any, path: str) -> Any:
    if not path.strip():
        return value
    current = value
    for segment in [item for item in path.strip().strip("/").split(".") if item]:
        if isinstance(current, dict):
            if segment not in current:
                raise StructuredParseError(f"JSON 记录路径不存在：{path}")
            current = current[segment]
            continue
        if isinstance(current, list) and segment.isdigit():
            index = int(segment)
            if index >= len(current):
                raise StructuredParseError(f"JSON 记录路径越界：{path}")
            current = current[index]
            continue
        raise StructuredParseError(f"JSON 记录路径无法定位：{path}")
    return current


def _detect_json_records(
    root: Any,
    requested_path: str,
) -> tuple[Any, str]:
    if requested_path.strip():
        return _extract_json_path(root, requested_path), requested_path.strip()
    if isinstance(root, list):
        return root, ""
    if isinstance(root, dict):
        for key in _WRAPPER_KEYS:
            candidate = root.get(key)
            if isinstance(candidate, list):
                return candidate, key
        for key in _WRAPPER_KEYS:
            candidate = root.get(key)
            if isinstance(candidate, dict):
                for nested_key in _WRAPPER_KEYS:
                    if isinstance(candidate.get(nested_key), list):
                        return candidate[nested_key], f"{key}.{nested_key}"
        return [root], ""
    return [root], ""


def _normalize_json_records(
    records: Any,
    *,
    flatten_arrays: bool,
) -> list[dict[str, Any]]:
    if isinstance(records, dict):
        records = [records]
    if not isinstance(records, list):
        raise StructuredParseError("JSON 记录路径解析结果不是对象或对象数组")
    rows: list[dict[str, Any]] = []
    for index, item in enumerate(records):
        if not isinstance(item, dict):
            raise StructuredParseError(
                "记录必须是 JSON 对象",
                row_number=index + 1,
            )
        _depth(item)
        rows.append(_flatten_record(item, flatten_arrays=flatten_arrays))
        if len(rows) > MAX_TABULAR_ROWS:
            raise StructuredParseError(
                f"结构化数据超过 {MAX_TABULAR_ROWS} 行限制"
            )
    return rows


def _json_parse(content: bytes) -> Any:
    text = decode_text(content)
    try:
        return json.loads(text)
    except json.JSONDecodeError as error:
        raise StructuredParseError(
            f"第 {error.lineno} 行第 {error.colno} 列 JSON 解析失败：{error.msg}",
            row_number=error.lineno,
            column=error.colno,
        ) from error


def _iter_text_lines(
    content: bytes,
) -> Iterator[tuple[int, str]]:
    """Decode JSONL/NDJSON without materializing a second full-size text copy."""
    for line_number, raw_line in enumerate(io.BytesIO(content), start=1):
        raw_line = raw_line.rstrip(b"\r\n")
        yield line_number, decode_text(raw_line)


def _jsonl_records(
    content: bytes,
    *,
    flatten_arrays: bool,
    stop_after: int | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    rows: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    for line_number, line in _iter_text_lines(content):
        if len(line) > MAX_STRUCTURED_LINE_CHARS:
            if len(errors) < 200:
                errors.append(
                    {
                        "row_number": line_number,
                        "error": (
                            f"单行长度超过 {MAX_STRUCTURED_LINE_CHARS} 字符限制"
                        ),
                        "raw_preview": line[:500],
                    }
                )
            continue
        if not line.strip():
            continue
        try:
            item = json.loads(line)
            if not isinstance(item, dict):
                raise StructuredParseError(
                    "每行必须是 JSON 对象",
                    row_number=line_number,
                )
            _depth(item)
            rows.append(_flatten_record(item, flatten_arrays=flatten_arrays))
        except (json.JSONDecodeError, StructuredParseError) as error:
            if len(errors) < 200:
                errors.append(
                    {
                        "row_number": line_number,
                        "error": str(error),
                        "raw_preview": line[:500],
                    }
                )
            continue
        if stop_after is not None and len(rows) >= stop_after:
            break
        if len(rows) > MAX_TABULAR_ROWS:
            raise StructuredParseError(
                f"JSONL 数据超过 {MAX_TABULAR_ROWS} 行限制"
            )
    return rows, errors


def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _xml_path_parts(value: str) -> list[str]:
    return [
        _local_name(segment) if "}" in segment else segment
        for segment in str(value or "").strip().strip("/").split("/")
        if segment
    ]


def _xml_element_value(element: ElementTree.Element) -> Any:
    children = list(element)
    if not children:
        text = (element.text or "").strip()
        if element.attrib:
            value: dict[str, Any] = {
                f"@{_local_name(key)}": item
                for key, item in element.attrib.items()
            }
            if text:
                value["_text"] = text
            return value
        return text
    value = {
        f"@{_local_name(key)}": item
        for key, item in element.attrib.items()
    }
    text = (element.text or "").strip()
    if text:
        value["_text"] = text
    for child in children:
        key = _local_name(child.tag)
        child_value = _xml_element_value(child)
        if key in value:
            if not isinstance(value[key], list):
                value[key] = [value[key]]
            value[key].append(child_value)
        else:
            value[key] = child_value
    return value


def _xml_guard(content: bytes) -> None:
    head = content[:262144].decode("utf-8", errors="ignore").casefold()
    if "<!entity" in head or "<!doctype" in head:
        raise StructuredParseError("XML 禁止包含 DOCTYPE 或外部实体声明")


def _xml_records(
    content: bytes,
    *,
    record_path: str,
    flatten_arrays: bool,
    stop_after: int | None = None,
    cancel_check: Callable[[], None] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str]:
    _xml_guard(content)
    desired_parts = _xml_path_parts(record_path)
    stack: list[str] = []
    rows: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    discovered_path = ""
    root_tag = ""
    try:
        iterator = ElementTree.iterparse(
            io.BytesIO(content),
            events=("start", "end"),
        )
        for event, element in iterator:
            if cancel_check is not None:
                cancel_check()
            tag = _local_name(element.tag)
            if event == "start":
                stack.append(tag)
                if len(stack) == 1:
                    root_tag = tag
                continue
            current_path = "/" + "/".join(stack)
            matched = bool(desired_parts) and stack[-len(desired_parts) :] == desired_parts
            if matched:
                discovered_path = current_path
                try:
                    raw = _xml_element_value(element)
                    if isinstance(raw, str):
                        raw = {"_text": raw}
                    rows.append(
                        _flatten_record(raw, flatten_arrays=flatten_arrays)
                    )
                except Exception as error:  # noqa: BLE001
                    if len(errors) < 200:
                        errors.append(
                            {
                                "row_number": len(rows) + len(errors) + 1,
                                "error": f"XML 记录解析失败：{type(error).__name__}: {error}",
                            }
                        )
                element.clear()
                if stop_after is not None and len(rows) >= stop_after:
                    break
                if len(rows) > MAX_TABULAR_ROWS:
                    raise StructuredParseError(
                        f"XML 数据超过 {MAX_TABULAR_ROWS} 行限制"
                    )
            stack.pop()
    except ElementTree.ParseError as error:
        raise StructuredParseError(
            f"XML 第 {error.position[0]} 行第 {error.position[1]} 列解析失败：{error}"
        ) from error
    if not desired_parts and root_tag:
        _, record_path, rows, errors, _ = _xml_auto_records(
            content,
            root_tag=root_tag,
            flatten_arrays=flatten_arrays,
            stop_after=stop_after,
            cancel_check=cancel_check,
        )
        discovered_path = record_path
    elif not rows and desired_parts:
        raise StructuredParseError(
            "未找到 XML 记录节点：" + "/".join(desired_parts)
        )
    return rows, errors, discovered_path


def _xml_auto_records(
    content: bytes,
    *,
    root_tag: str,
    flatten_arrays: bool,
    stop_after: int | None,
    cancel_check: Callable[[], None] | None,
) -> tuple[
    list[str],
    str,
    list[dict[str, Any]],
    list[dict[str, Any]],
    int,
]:
    counts: Counter[tuple[str, ...]] = Counter()
    root_path = (root_tag,)
    stack: list[str] = []
    _xml_guard(content)
    for event, _element in ElementTree.iterparse(
        io.BytesIO(content),
        events=("start", "end"),
    ):
        if cancel_check is not None:
            cancel_check()
        if event == "start":
            stack.append(_local_name(_element.tag))
            continue
        if len(stack) == 2 and stack[0] == root_tag:
            counts[tuple(stack)] += 1
        stack.pop()
    if counts:
        best = sorted(
            counts.items(),
            key=lambda item: (-item[1], len(item[0]), item[0]),
        )[0][0]
    else:
        best = root_path
    total_count = int(counts.get(tuple(best), 0))
    record_path = "/" + "/".join(best)
    rows, errors, returned_path = _xml_records(
        content,
        record_path=record_path,
        flatten_arrays=flatten_arrays,
        stop_after=stop_after,
        cancel_check=cancel_check,
    )
    return list(best), returned_path, rows, errors, total_count


def _yaml_guard(content: bytes) -> str:
    if len(content) > MAX_YAML_BYTES:
        raise StructuredParseError(
            f"YAML 文件超过 {MAX_YAML_BYTES // (1024 * 1024)} MB 安全限制"
        )
    text = decode_text(content)
    if _DANGEROUS_YAML_TAG.search(text):
        raise StructuredParseError("YAML 禁止危险标签或任意对象反序列化")
    if text.count("&") > 100 or text.count("*") > 100:
        raise StructuredParseError("YAML 锚点或别名数量超过安全限制")
    return text


def _yaml_records(
    content: bytes,
    *,
    requested_path: str,
    flatten_arrays: bool,
) -> tuple[list[dict[str, Any]], str]:
    import yaml

    text = _yaml_guard(content)
    try:
        root = yaml.safe_load(text)
    except yaml.YAMLError as error:
        mark = getattr(error, "problem_mark", None)
        location = (
            f"第 {mark.line + 1} 行第 {mark.column + 1} 列"
            if mark is not None
            else "未知位置"
        )
        raise StructuredParseError(f"YAML {location}解析失败：{error}") from error
    _depth(root)
    records, detected_path = _detect_json_records(root, requested_path)
    return (
        _normalize_json_records(
            records,
            flatten_arrays=flatten_arrays,
        ),
        detected_path,
    )


def _tsv_records(content: bytes) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    text = decode_text(content)
    physical_rows: list[tuple[int, list[Any]]] = []
    reader = csv.reader(io.StringIO(text), delimiter="\t")
    for row_number, values in enumerate(reader, start=1):
        if sum(len(str(value)) for value in values) > MAX_STRUCTURED_LINE_CHARS:
            raise StructuredParseError(
                f"TSV 第 {row_number} 行超过 {MAX_STRUCTURED_LINE_CHARS} 字符限制",
                row_number=row_number,
            )
        if any(str(value).strip() for value in values):
            physical_rows.append((row_number, list(values)))
            if len(physical_rows) > MAX_TABULAR_ROWS:
                raise StructuredParseError(
                    f"TSV 数据超过 {MAX_TABULAR_ROWS} 行限制"
                )
    parsed = parse_tabular_rows(physical_rows)
    return parsed["rows"], {
        "columns": parsed["columns"],
        "header_mode": parsed["header_mode"],
        "header_row": parsed["header_row"],
        "data_start_row": parsed["data_start_row"],
        "warnings": parsed["warnings"],
    }


def _columns_for(rows: list[dict[str, Any]]) -> list[str]:
    columns: list[str] = []
    seen: set[str] = set()
    for row in rows:
        for key in row:
            if key not in seen:
                seen.add(key)
                columns.append(key)
                if len(columns) > MAX_STRUCTURED_COLUMNS:
                    raise StructuredParseError(
                        f"结构化字段数量超过 {MAX_STRUCTURED_COLUMNS} 列限制"
                    )
    return columns


def inspect_structured_file(
    filename: str,
    content: bytes,
) -> dict[str, Any]:
    file_format = structured_format(filename)
    if not file_format:
        raise StructuredParseError("不支持的扩展名")
    flatten_arrays = False
    warnings: list[str] = []
    parse_errors: list[dict[str, Any]] = []
    record_path = ""
    metadata_extra: dict[str, Any] = {}
    if file_format == "json":
        root = _json_parse(content)
        records, record_path = _detect_json_records(root, "")
        rows = _normalize_json_records(
            records[:20] if isinstance(records, list) else records,
            flatten_arrays=flatten_arrays,
        )
        row_count = len(records) if isinstance(records, list) else 1
    elif file_format == "jsonl":
        rows, parse_errors = _jsonl_records(
            content,
            flatten_arrays=flatten_arrays,
            stop_after=20,
        )
        valid_total = 0
        for _line_number, line in _iter_text_lines(content):
            if line.strip():
                try:
                    json.loads(line)
                    valid_total += 1
                except json.JSONDecodeError:
                    pass
        row_count = valid_total
    elif file_format == "xml":
        root_tag = ""
        for _event, element in ElementTree.iterparse(
            io.BytesIO(content),
            events=("start",),
        ):
            root_tag = _local_name(element.tag)
            break
        _parts, record_path, rows, parse_errors, row_count = _xml_auto_records(
            content,
            root_tag=root_tag,
            flatten_arrays=flatten_arrays,
            stop_after=20,
            cancel_check=None,
        )
        metadata_extra["xml_root"] = root_tag
    elif file_format == "yaml":
        rows, record_path = _yaml_records(
            content,
            requested_path="",
            flatten_arrays=flatten_arrays,
        )
        row_count = len(rows)
        rows = rows[:20]
    else:
        rows, tsv_meta = _tsv_records(content)
        row_count = len(rows)
        rows = rows[:20]
        metadata_extra.update(tsv_meta)
        record_path = ""
    columns = _columns_for(rows)
    if parse_errors:
        warnings.append(f"发现 {len(parse_errors)} 条解析错误记录。")
    return {
        "preview_type": "structured",
        "columns": columns,
        "rows": rows,
        "metadata": {
            "format": file_format,
            "record_path": record_path,
            "row_count": row_count,
            "column_count": len(columns),
            "nested_fields": sorted(
                {
                    key
                    for row in rows
                    for key in row
                    if "." in key or "[" in key
                }
            )[:200],
            "array_fields": sorted(
                {
                    key
                    for row in rows
                    for key, value in row.items()
                    if isinstance(value, list)
                }
            )[:200],
            "parse_error_count": len(parse_errors),
            **metadata_extra,
        },
        "warnings": [
            *warnings,
            *list(metadata_extra.get("warnings") or []),
        ],
        "rejected_rows": parse_errors[:200],
        "parse_plan": {
            "record_path": record_path,
            "flatten_arrays": flatten_arrays,
        },
    }


def parse_structured_file(
    filename: str,
    content: bytes,
    *,
    source_context: dict[str, Any] | None = None,
    cancel_check: Callable[[], None] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    context = source_context or {}
    file_format = structured_format(filename)
    record_path = str(
        context.get("record_path")
        or (context.get("parse_plan") or {}).get("record_path")
        or ""
    )
    flatten_arrays = bool(
        context.get("flatten_arrays")
        or (context.get("parse_plan") or {}).get("flatten_arrays")
    )
    rejected_rows: list[dict[str, Any]] = []
    extra: dict[str, Any] = {}
    if file_format == "json":
        root = _json_parse(content)
        records, record_path = _detect_json_records(root, record_path)
        rows = _normalize_json_records(
            records,
            flatten_arrays=flatten_arrays,
        )
        raw_count = len(records) if isinstance(records, list) else 1
    elif file_format == "jsonl":
        rows, rejected_rows = _jsonl_records(
            content,
            flatten_arrays=flatten_arrays,
        )
        raw_count = len(rows) + len(rejected_rows)
    elif file_format == "xml":
        if not record_path:
            inspected = inspect_structured_file(filename, content)
            record_path = str(
                (inspected.get("metadata") or {}).get("record_path") or ""
            )
        rows, rejected_rows, record_path = _xml_records(
            content,
            record_path=record_path,
            flatten_arrays=flatten_arrays,
            cancel_check=cancel_check,
        )
        raw_count = len(rows) + len(rejected_rows)
        extra["xml_record_path"] = record_path
    elif file_format == "yaml":
        rows, record_path = _yaml_records(
            content,
            requested_path=record_path,
            flatten_arrays=flatten_arrays,
        )
        raw_count = len(rows)
    elif file_format == "tsv":
        rows, tsv_meta = _tsv_records(content)
        raw_count = len(rows)
        extra.update(tsv_meta)
    else:
        raise StructuredParseError("不支持的结构化文件格式")
    columns = _columns_for(rows)
    metadata = {
        "format": file_format,
        "record_path": record_path,
        "flatten_arrays": flatten_arrays,
        "row_count": len(rows),
        "raw_row_count": raw_count,
        "column_count": len(columns),
        "columns": columns,
        "rejected_rows": rejected_rows[:200],
        "rejected_count": len(rejected_rows),
        "rejected_truncated": len(rejected_rows) >= 200,
        "warnings": (
            [f"发现 {len(rejected_rows)} 条无法解析的记录。"]
            if rejected_rows
            else []
        ),
        "extraction_status": (
            "warning" if rejected_rows else "success"
        ),
        **extra,
    }
    return rows, metadata
