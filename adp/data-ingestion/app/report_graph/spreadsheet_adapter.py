# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import csv
from dataclasses import dataclass
from hashlib import sha256
import io
from pathlib import Path
import re
from typing import Any

from ..config import MAX_TABULAR_ROWS
from ..homogeneous_zip import expand_homogeneous_zip
from .document import TextBlock
from .spreadsheet_dsl import (
    compile_condition,
    condition_fields,
    evaluate_condition,
    normalize_header,
    render_template,
    template_fields,
)
from .deterministic import (
    DeterministicParseResult,
    DeterministicRecord,
    MAX_DETERMINISTIC_EVENTS,
    MentionSpec,
    RelationSpec,
    _aggregate_warnings,
    _clean,
    _decode_tabular_text,
    _excel_cell_text,
    _geometry,
    _geometry_from_bounds,
    _geometry_match_tier,
    _normalized_area_name,
    _unique_location_label,
    _wkt,
)


@dataclass(frozen=True)
class _TableDataset:
    source_file: str
    sheet: str
    rows: list[list[str]]
    selected: bool
    is_csv: bool = False


@dataclass(frozen=True)
class _HeaderResolution:
    mapping: dict[str, int]
    headers: list[str]
    actual_headers: dict[str, str]
    missing: list[str]


def _source_document(adapter_rule: Any) -> Any:
    document = getattr(adapter_rule, "document", None)
    if document is None or getattr(document, "adapter", "") != "spreadsheet_table":
        raise ValueError("所选规则不是通用军事表格规则")
    return document


def _rule_trace(adapter_rule: Any, document: Any) -> dict[str, Any]:
    metadata = getattr(adapter_rule, "metadata", {}) or {}
    return {
        "rule_adapter": document.adapter,
        "rule_checksum": str(getattr(adapter_rule, "checksum", "") or ""),
        "rule_profile_id": str(metadata.get("profile_id") or ""),
        "rule_version": str(metadata.get("version") or ""),
        "application_mode": document.application_mode,
    }


def _dataset_label(dataset: _TableDataset) -> str:
    return (
        f"{dataset.source_file}#{dataset.sheet}"
        if dataset.sheet
        else dataset.source_file
    )


def _column_aliases(document: Any) -> dict[str, str]:
    aliases: dict[str, str] = {}
    for key, values in document.columns.items():
        for value in (key, *values):
            normalized = normalize_header(value)
            if normalized:
                aliases[normalized] = key
    return aliases


def _required_columns(document: Any) -> set[str]:
    required = set(document.required_columns)
    for entity in document.entities:
        required.update(template_fields(entity.name, field_name=f"entities.{entity.ref}.name"))
        required.update(entity.identity)
        required.update(entity.attributes)
        if entity.when:
            required.update(condition_fields(compile_condition(entity.when)))
    for event in document.events:
        required.update(
            template_fields(
                event.event_type,
                field_name=f"events.{event.ref}.type",
            )
        )
        required.update(
            template_fields(
                event.title,
                field_name=f"events.{event.ref}.title",
            )
        )
        for value in (event.start, event.end):
            if not value:
                continue
            if value in document.columns:
                required.add(value)
            else:
                required.update(
                    template_fields(
                        value,
                        field_name=f"events.{event.ref}.time",
                    )
                )
        required.update(event.attributes)
        if event.when:
            required.update(condition_fields(compile_condition(event.when)))
    for relation in document.relations:
        if relation.when:
            required.update(condition_fields(compile_condition(relation.when)))
    for key in document.dedup.event_key:
        if key in document.columns:
            required.add(key)
        else:
            required.update(template_fields(key, field_name="dedup.event_key"))
    return required


def _resolve_headers(
    dataset: _TableDataset,
    document: Any,
    *,
    required_columns: set[str],
    allow_missing: bool,
) -> _HeaderResolution | None:
    header_index = document.source.header_row - 1
    if header_index >= len(dataset.rows):
        if allow_missing:
            return None
        raise ValueError(
            f"{_dataset_label(dataset)} 缺少第 {document.source.header_row} 行表头"
        )
    raw_headers = [_clean(value) for value in dataset.rows[header_index]]
    aliases = _column_aliases(document)
    mapping: dict[str, int] = {}
    actual_headers: dict[str, str] = {}
    for index, header in enumerate(raw_headers):
        key = aliases.get(normalize_header(header))
        if not key or key in mapping:
            continue
        mapping[key] = index
        actual_headers[key] = header
    missing = sorted(required_columns - set(mapping))
    if missing and not allow_missing:
        recognized = [value for value in raw_headers if value]
        raise ValueError(
            f"{_dataset_label(dataset)} 缺少必需列：{', '.join(missing)}；"
            f"识别到的表头：{', '.join(recognized[:30])}"
        )
    return _HeaderResolution(
        mapping=mapping,
        headers=raw_headers,
        actual_headers=actual_headers,
        missing=missing,
    )


def _row_values(
    row: list[str],
    resolution: _HeaderResolution,
) -> dict[str, str]:
    return {
        key: _clean(row[index]) if index < len(row) else ""
        for key, index in resolution.mapping.items()
    }


def _render_time_value(
    template: str,
    values: dict[str, str],
    columns: dict[str, tuple[str, ...]],
) -> str:
    if not template:
        return ""
    if template in columns:
        return values.get(template, "")
    return render_template(template, values)


def _normalize_known_identity_attributes(
    attributes: dict[str, str],
    identity_columns: list[str],
) -> None:
    identity_values: list[str] = []
    for column in identity_columns:
        value = attributes.get(column, "")
        if not value:
            continue
        identity_values.append(f"{column}={value}")
        normalized = normalize_header(column)
        if normalized in {"shipno", "hullnumber", "hullno", "舰号", "舷号"}:
            attributes["hull_number"] = value
            attributes.setdefault("instance_identifier", value)
        elif normalized in {"unit", "unitid", "所属单位", "单位", "部队"}:
            attributes.setdefault("unit", value)
        elif normalized in {"country", "nation", "国家"}:
            attributes.setdefault("country", value)
        elif normalized in {
            "mmsi",
            "imo",
            "callsign",
            "tailnumber",
            "vehiclenumber",
            "sitenumber",
        }:
            attributes.setdefault(
                {
                    "callsign": "callsign",
                    "tailnumber": "tail_number",
                    "vehiclenumber": "vehicle_number",
                    "sitenumber": "site_number",
                }.get(normalized, normalized),
                value,
            )
    if identity_values:
        attributes.setdefault("instance_identifier", "|".join(identity_values))


def _apply_entity_dedup_key(
    document: Any,
    *,
    entity_type: str,
    entity_name: str,
    identity_columns: list[str],
    values: dict[str, str],
    attributes: dict[str, Any],
) -> None:
    if entity_type == "Location" or attributes.get("instance_identifier"):
        return
    parts: list[str] = []
    meaningful = False
    for token in document.dedup.entity_key:
        if token == "type":
            parts.append(f"type={entity_type}")
        elif token == "name":
            parts.append(f"name={entity_name}")
            meaningful = meaningful or bool(entity_name)
        elif token == "identity":
            identity_value = "|".join(
                f"{column}={values.get(column, '')}"
                for column in identity_columns
                if values.get(column, "")
            )
            if identity_value:
                parts.append(f"identity={identity_value}")
                meaningful = True
        elif values.get(token, ""):
            parts.append(f"{token}={values[token]}")
            meaningful = True
    if meaningful:
        digest = sha256("\u0000".join(parts).encode("utf-8")).hexdigest()[:24]
        attributes["entity_dedup_key"] = "|".join(parts)
        attributes["instance_identifier"] = f"table-key-{digest}"


def _location_geometry(values: dict[str, str]) -> dict[str, Any] | None:
    def first(*names: str) -> str:
        for name in names:
            value = values.get(name, "")
            if value:
                return value
        return ""

    polygon_value = first(
        "geometry",
        "polygon",
        "coordinates",
        "coordinate",
        "area",
        "区域",
        "范围",
    )
    central_value = first(
        "central",
        "center",
        "centroid",
        "central_coordinate",
        "中心",
        "中心坐标",
        "坐标",
    )
    geometry = _geometry(polygon_value, central_value)
    if geometry is not None:
        return geometry
    lon_min = first("lon_min", "min_lon", "west", "最小经度")
    lon_max = first("lon_max", "max_lon", "east", "最大经度")
    lat_min = first("lat_min", "min_lat", "south", "最小纬度")
    lat_max = first("lat_max", "max_lat", "north", "最大纬度")
    if lon_min and lon_max and lat_min and lat_max:
        return _geometry_from_bounds(lon_min, lon_max, lat_min, lat_max)
    return None


@dataclass
class _LocationGroup:
    identity: str
    name: str
    geometry: dict[str, Any] | None
    normalized_name: str


def _coordinate_location_name(geometry: dict[str, Any]) -> str:
    centroid = geometry.get("centroid")
    if isinstance(centroid, list) and len(centroid) >= 2:
        try:
            return f"未命名地点({float(centroid[0]):.4f},{float(centroid[1]):.4f})"
        except (TypeError, ValueError):
            pass
    return "未命名地点"


def _resolve_table_locations(
    candidates: list[dict[str, Any]],
    warnings: list[dict[str, Any]],
    *,
    tolerance: float,
    merge_policy: str,
) -> dict[str, dict[str, Any]]:
    groups: list[_LocationGroup] = []
    by_identity: dict[str, _LocationGroup] = {}
    by_name: dict[str, list[_LocationGroup]] = {}
    used_labels: set[str] = set()
    resolved: dict[str, dict[str, Any]] = {}

    for candidate in candidates:
        raw_name = _clean(candidate.get("raw_name"))
        geometry = candidate.get("geometry")
        normalized_name = _normalized_area_name(raw_name)
        matched: _LocationGroup | None = None
        if geometry:
            identity = str(
                geometry.get("location_identity")
                or geometry.get("geometry_hash")
                or ""
            )
            if identity:
                matched = by_identity.get(identity)
            if matched is None and identity:
                ranked: list[tuple[_LocationGroup, str]] = []
                for group in groups:
                    if not group.geometry:
                        continue
                    tier = _geometry_match_tier(
                        geometry,
                        group.geometry,
                        tolerance=tolerance,
                    )
                    if tier:
                        ranked.append((group, tier))
                high = next((group for group, tier in ranked if tier == "high"), None)
                medium = next(
                    (group for group, tier in ranked if tier == "medium"),
                    None,
                )
                if merge_policy == "merge":
                    matched = high
                    if matched is None and medium is not None:
                        warnings.append(
                            {
                                "code": "location_merge_review",
                                "file": candidate.get("file"),
                                "row": candidate.get("row"),
                                "message": (
                                    f"地点“{raw_name or medium.name}”与"
                                    f"“{medium.name}”中置信近似，已保留为独立候选。"
                                ),
                            }
                        )
                elif merge_policy == "review" and (high or medium):
                    reference = high or medium
                    assert reference is not None
                    warnings.append(
                        {
                            "code": "location_merge_review",
                            "file": candidate.get("file"),
                            "row": candidate.get("row"),
                            "message": (
                                f"地点“{raw_name or reference.name}”需要人工复核合并。"
                            ),
                        }
                    )

        if matched is None and normalized_name:
            for group in by_name.get(normalized_name, []):
                if geometry and group.geometry:
                    tier = _geometry_match_tier(
                        geometry,
                        group.geometry,
                        tolerance=tolerance,
                    )
                    if tier != "high":
                        continue
                elif geometry or group.geometry:
                    continue
                matched = group
                break

        if matched is None:
            if not raw_name and not geometry:
                warnings.append(
                    {
                        "code": "location_unresolved",
                        "file": candidate.get("file"),
                        "row": candidate.get("row"),
                        "message": "地点名称和坐标均为空，未创建 Location 实体。",
                    }
                )
                continue
            name = raw_name or _coordinate_location_name(geometry or {})
            name = _unique_location_label(name, used_labels)
            used_labels.add(name)
            identity = (
                str(
                    (geometry or {}).get("location_identity")
                    or (geometry or {}).get("geometry_hash")
                    or ""
                )
                or f"name-{sha256(normalized_name.encode('utf-8')).hexdigest()[:12]}"
            )
            matched = _LocationGroup(
                identity=identity,
                name=name,
                geometry=geometry,
                normalized_name=normalized_name,
            )
            groups.append(matched)
            by_identity[identity] = matched
            if normalized_name:
                by_name.setdefault(normalized_name, []).append(matched)
        elif matched.geometry is None and geometry:
            matched.geometry = geometry
            by_identity[
                str(
                    geometry.get("location_identity")
                    or geometry.get("geometry_hash")
                    or ""
                )
            ] = matched

        resolved[str(candidate["candidate_id"])] = {
            "name": matched.name,
            "location_identity": matched.identity,
            "geometry": matched.geometry or {},
        }
    return resolved


def _csv_datasets(
    filename: str,
    content: bytes,
    *,
    selected: bool = True,
) -> tuple[list[_TableDataset], list[dict[str, Any]], dict[str, Any]]:
    text, encoding = _decode_tabular_text(content)
    rows = [[_clean(value) for value in row] for row in csv.reader(io.StringIO(text))]
    return (
        [
            _TableDataset(
                source_file=filename,
                sheet="",
                rows=rows,
                selected=selected,
                is_csv=True,
            )
        ],
        [],
        {"file": filename, "format": "csv", "encoding": encoding, "row_count": len(rows)},
    )


def _xlsx_datasets(
    filename: str,
    content: bytes,
    document: Any,
    *,
    selected_sheets: set[str] | None = None,
) -> tuple[list[_TableDataset], list[dict[str, Any]], dict[str, Any]]:
    try:
        from openpyxl import load_workbook

        workbook = load_workbook(
            io.BytesIO(content),
            read_only=True,
            data_only=True,
        )
    except Exception as error:
        raise ValueError(
            f"Excel 工作簿无法解析：{type(error).__name__}: {error}"
        ) from error
    warnings: list[dict[str, Any]] = []
    datasets: list[_TableDataset] = []
    visible_sheets = [
        sheet for sheet in workbook.worksheets if sheet.sheet_state == "visible"
    ]
    requested = (
        selected_sheets
        if selected_sheets is not None
        else set(document.source.sheets)
    )
    first_visible = visible_sheets[0].title if visible_sheets else ""
    found_requested: set[str] = set()
    for sheet in workbook.worksheets:
        if sheet.sheet_state != "visible":
            if document.source.sheet_mode == "selected" and sheet.title in requested:
                warnings.append(
                    {
                        "code": "sheet_hidden",
                        "file": f"{filename}#{sheet.title}",
                        "message": f"{filename}#{sheet.title} 为隐藏工作表，已跳过。",
                    }
                )
                found_requested.add(sheet.title)
            continue
        if document.source.sheet_mode == "selected" and sheet.title not in requested:
            selected = False
        elif document.source.sheet_mode == "first":
            selected = sheet.title == first_visible
        else:
            selected = True
        if sheet.title in requested:
            found_requested.add(sheet.title)
        rows: list[list[str]] = []
        for row in sheet.iter_rows(values_only=True):
            rows.append([_excel_cell_text(value) for value in row])
            if len(rows) >= MAX_TABULAR_ROWS + document.source.header_row + 1:
                warnings.append(
                    {
                        "code": "sheet_row_limit",
                        "file": f"{filename}#{sheet.title}",
                        "message": (
                            f"{filename}#{sheet.title} 超过 {MAX_TABULAR_ROWS} 行，"
                            "后续未处理。"
                        ),
                    }
                )
                break
        datasets.append(
            _TableDataset(
                source_file=filename,
                sheet=sheet.title,
                rows=rows,
                selected=selected,
                is_csv=False,
            )
        )
    if document.source.sheet_mode == "selected":
        for missing_sheet in sorted(requested - found_requested):
            warnings.append(
                {
                    "code": "sheet_missing",
                    "file": filename,
                    "message": f"{filename} 未找到声明的工作表：{missing_sheet}",
                }
            )
    return datasets, warnings, {
        "file": filename,
        "format": "xlsx",
        "sheet_count": len(workbook.worksheets),
        "selected_sheet_count": sum(1 for item in datasets if item.selected),
    }


def _check_file_type(document: Any, suffix: str) -> None:
    normalized = suffix.lstrip(".").casefold()
    if normalized not in set(document.source.file_types):
        raise ValueError(
            f"规则适用文件类型为 {', '.join(document.source.file_types)}，"
            f"当前文件类型为 {normalized or 'unknown'}"
        )


def _dataset_required_columns(
    document: Any,
    dataset: _TableDataset,
    base_required: set[str],
) -> tuple[set[str], list[Any]]:
    applicable_lookups = [
        lookup
        for lookup in document.lookups
        if not lookup.sheet or lookup.sheet == dataset.sheet
    ]
    lookup_fill_columns = {
        column
        for lookup in applicable_lookups
        for column in lookup.columns
    }
    required = set(base_required) - lookup_fill_columns
    required.update(lookup.key for lookup in applicable_lookups)
    return required, applicable_lookups


def _lookup_index(
    lookup: Any,
    *,
    source_file: str,
    datasets: list[_TableDataset],
    document: Any,
    warnings: list[dict[str, Any]],
) -> dict[str, dict[str, str]] | None:
    target = next(
        (
            item
            for item in datasets
            if item.source_file == source_file and item.sheet == lookup.lookup_sheet
        ),
        None,
    )
    if target is None:
        warnings.append(
            {
                "code": "lookup_sheet_missing",
                "file": source_file,
                "message": (
                    f"{source_file} 缺少跨表关联工作表：{lookup.lookup_sheet}"
                ),
            }
        )
        return None
    required = {lookup.lookup_key, *lookup.columns}
    resolution = _resolve_headers(
        target,
        document,
        required_columns=required,
        allow_missing=False,
    )
    if resolution is None:
        return None
    index: dict[str, dict[str, str]] = {}
    duplicate_keys = 0
    for row in target.rows[document.source.header_row :]:
        if not any(_clean(value) for value in row):
            continue
        values = _row_values(row, resolution)
        key_value = values.get(lookup.lookup_key, "")
        if not key_value:
            continue
        if key_value in index:
            duplicate_keys += 1
            continue
        index[key_value] = values
    if duplicate_keys:
        warnings.append(
            {
                "code": "lookup_duplicate_key",
                "file": source_file,
                "message": (
                    f"{source_file}#{lookup.lookup_sheet} 关联键重复 "
                    f"{duplicate_keys} 次，已保留首行。"
                ),
            }
        )
    return index


def _event_match(
    document: Any,
    values: dict[str, str],
    conditions: dict[int, list[list[dict[str, Any]]]],
) -> tuple[int, Any] | None:
    for index, event in enumerate(document.events):
        if not evaluate_condition(conditions.get(index, []), values):
            continue
        return index, event
    return None


def _row_fingerprint(
    document: Any,
    values: dict[str, str],
    *,
    event_type: str,
    title: str,
    time_expression: str,
    entity_names: list[str],
) -> str:
    if document.dedup.event_key:
        parts = [
            values.get(key, "") if key in document.columns else render_template(key, values)
            for key in document.dedup.event_key
        ]
        return sha256("\u0000".join(parts).encode("utf-8")).hexdigest()
    fallback = [
        *(f"{key}={values.get(key, '')}" for key in sorted(document.columns)),
        event_type,
        title,
        time_expression,
        *entity_names,
    ]
    return sha256("\u0000".join(fallback).encode("utf-8")).hexdigest()


def _parse_datasets(
    datasets: list[_TableDataset],
    *,
    source_label: str,
    adapter_rule: Any,
    initial_warnings: list[dict[str, Any]] | None = None,
    conversion_diagnostics: list[dict[str, Any]] | None = None,
    source_file_count: int = 1,
    duplicate_file_count: int = 0,
    media_type: str = "text/csv",
) -> DeterministicParseResult:
    document = _source_document(adapter_rule)
    trace = _rule_trace(adapter_rule, document)
    warnings: list[dict[str, Any]] = list(initial_warnings or [])
    base_required = _required_columns(document)
    condition_cache: dict[str, list[list[dict[str, Any]]]] = {}

    def compiled_condition(expression: str | None) -> list[list[dict[str, Any]]]:
        key = str(expression or "")
        if key not in condition_cache:
            condition_cache[key] = compile_condition(key)
        return condition_cache[key]

    entity_conditions = {
        index: compiled_condition(entity.when)
        for index, entity in enumerate(document.entities)
    }
    event_conditions = {
        index: compiled_condition(event.when)
        for index, event in enumerate(document.events)
    }
    relation_conditions = {
        index: compiled_condition(relation.when)
        for index, relation in enumerate(document.relations)
    }

    selected_datasets = [item for item in datasets if item.selected]
    if not selected_datasets:
        raise ValueError("未找到符合规则 sheet 选择的表格数据")

    lookup_cache: dict[tuple[str, int], dict[str, dict[str, str]] | None] = {}
    resolutions: dict[int, _HeaderResolution] = {}
    table_diagnostics: list[dict[str, Any]] = list(conversion_diagnostics or [])
    missing_header_reasons: list[str] = []
    for dataset in selected_datasets:
        required, applicable_lookups = _dataset_required_columns(
            document,
            dataset,
            base_required,
        )
        resolution = _resolve_headers(
            dataset,
            document,
            required_columns=required,
            allow_missing=(
                document.source.sheet_mode == "all" and not dataset.is_csv
            ),
        )
        if resolution is None or (
            resolution.missing and document.source.sheet_mode != "selected"
        ):
            warnings.append(
                {
                    "code": "sheet_header_missing",
                    "file": _dataset_label(dataset),
                    "message": (
                        f"{_dataset_label(dataset)} 未找到完整表头，已跳过；"
                        f"缺少：{', '.join((resolution.missing if resolution else sorted(required)))}"
                    ),
                }
            )
            missing_header_reasons.append(
                f"{_dataset_label(dataset)} 缺少 "
                f"{', '.join(resolution.missing if resolution else sorted(required))}"
            )
            continue
        resolutions[id(dataset)] = resolution
        table_diagnostics.append(
            {
                "file": dataset.source_file,
                "sheet": dataset.sheet,
                "header_row": document.source.header_row,
                "recognized_headers": [value for value in resolution.headers if value],
                "mapped_columns": resolution.actual_headers,
                "missing_columns": resolution.missing,
                "lookup_count": len(applicable_lookups),
            }
        )

    if not resolutions:
        detail = (
            "：" + "；".join(missing_header_reasons[:5])
            if missing_header_reasons
            else ""
        )
        raise ValueError(f"没有工作表满足规则的必需列和表头映射{detail}")

    row_contexts: list[dict[str, Any]] = []
    location_candidates: list[dict[str, Any]] = []
    seen_fingerprints: set[str] = set()
    duplicate_rows = 0
    skipped_rows = 0
    processed_rows = 0
    skipped_examples: list[dict[str, Any]] = []

    for dataset in selected_datasets:
        resolution = resolutions.get(id(dataset))
        if resolution is None:
            continue
        required, applicable_lookups = _dataset_required_columns(
            document,
            dataset,
            base_required,
        )
        del required
        lookup_entries: list[tuple[Any, dict[str, dict[str, str]] | None]] = []
        for lookup in applicable_lookups:
            if dataset.is_csv:
                warnings.append(
                    {
                        "code": "lookup_skipped_csv",
                        "file": _dataset_label(dataset),
                        "message": "CSV 没有其他工作表，已跳过跨表关联配置。",
                    }
                )
                continue
            cache_key = (dataset.source_file, id(lookup))
            if cache_key not in lookup_cache:
                lookup_cache[cache_key] = _lookup_index(
                    lookup,
                    source_file=dataset.source_file,
                    datasets=datasets,
                    document=document,
                    warnings=warnings,
                )
            lookup_entries.append((lookup, lookup_cache[cache_key]))

        data_rows = dataset.rows[document.source.header_row :]
        for offset, row in enumerate(data_rows, start=document.source.header_row + 1):
            if not any(_clean(value) for value in row):
                continue
            if processed_rows >= MAX_TABULAR_ROWS:
                warnings.append(
                    {
                        "code": "sheet_row_limit",
                        "file": _dataset_label(dataset),
                        "message": (
                            f"表格处理超过 {MAX_TABULAR_ROWS} 行，后续行未处理。"
                        ),
                    }
                )
                break
            processed_rows += 1
            values = _row_values(row, resolution)
            lookup_trace: list[dict[str, Any]] = []
            lookup_sources: dict[str, dict[str, str]] = {}
            for lookup, index in lookup_entries:
                if index is None:
                    continue
                key_value = values.get(lookup.key, "")
                if not key_value:
                    continue
                target = index.get(key_value)
                if target is None:
                    continue
                filled: dict[str, str] = {}
                for column in lookup.columns:
                    value = target.get(column, "")
                    if value and not values.get(column):
                        values[column] = value
                        filled[column] = value
                        lookup_sources[column] = {
                            "file": dataset.source_file,
                            "sheet": lookup.lookup_sheet,
                            "key": key_value,
                        }
                lookup_trace.append(
                    {
                        "sheet": lookup.lookup_sheet,
                        "key": key_value,
                        "filled": filled,
                    }
                )

            row_entities: list[dict[str, Any]] = []
            entity_by_ref: dict[str, dict[str, Any]] = {}
            for entity_index, entity in enumerate(document.entities):
                if not evaluate_condition(entity_conditions.get(entity_index, []), values):
                    continue
                name = _clean(render_template(entity.name, values))
                if not name:
                    if not entity.when:
                        warnings.append(
                            {
                                "code": "entity_value_missing",
                                "file": _dataset_label(dataset),
                                "row": offset,
                                "message": (
                                    f"实体映射 {entity.ref} 的名称为空，该实体已跳过。"
                                ),
                            }
                        )
                    continue
                referenced_columns = list(
                    dict.fromkeys(
                        [
                            *template_fields(
                                entity.name,
                                field_name=f"entities.{entity.ref}.name",
                            ),
                            *entity.identity,
                            *entity.attributes,
                        ]
                    )
                )
                attributes = {
                    color: values.get(color, "")
                    for color in referenced_columns
                    if color in values
                }
                if entity.entity_type != "Location":
                    _normalize_known_identity_attributes(
                        attributes,
                        entity.identity,
                    )
                    _apply_entity_dedup_key(
                        document,
                        entity_type=entity.entity_type,
                        entity_name=name,
                        identity_columns=entity.identity,
                        values=values,
                        attributes=attributes,
                    )
                field_evidence = {
                    column: {
                        "raw_value": values.get(column, ""),
                        "normalized_value": values.get(column, ""),
                        "source": (
                            f"{lookup_sources[column]['file']}"
                            f"#{lookup_sources[column]['sheet']}"
                            f"!key:{lookup_sources[column]['key']}"
                            if column in lookup_sources
                            else (
                                f"{dataset.source_file}"
                                f"{'#' + dataset.sheet if dataset.sheet else ''}"
                                f"!row:{offset}"
                                f"!column:{resolution.actual_headers.get(column, column)}"
                            )
                        ),
                        "rule_ref": entity.ref,
                        "confidence": entity.confidence,
                    }
                    for column in referenced_columns
                }
                attributes.update(
                    {
                        "source": "deterministic_table_adapter",
                        "source_file": dataset.source_file,
                        "source_sheet": dataset.sheet,
                        "source_row": offset,
                        "rule_ref": entity.ref,
                        "field_evidence": field_evidence,
                        **trace,
                    }
                )
                if lookup_trace:
                    attributes["table_lookups"] = lookup_trace
                entity_info = {
                    "ref": entity.ref,
                    "entity_type": entity.entity_type,
                    "name": name,
                    "identity": list(entity.identity),
                    "attributes": attributes,
                    "confidence": entity.confidence,
                }
                row_entities.append(entity_info)
                entity_by_ref[entity.ref] = entity_info

            if not row_entities:
                skipped_rows += 1
                if len(skipped_examples) < 10:
                    skipped_examples.append(
                        {
                            "file": dataset.source_file,
                            "sheet": dataset.sheet,
                            "row": offset,
                            "reason": "no_entity_mapped",
                        }
                    )
                continue

            matched_event = _event_match(document, values, event_conditions)
            event_index, event_rule = matched_event if matched_event else (-1, None)
            event_type = ""
            event_title = ""
            time_expression = ""
            event_start = ""
            event_end = ""
            if event_rule is not None:
                event_type = _clean(render_template(event_rule.event_type, values))
                event_title = _clean(render_template(event_rule.title, values)) or event_type
                event_start = _render_time_value(
                    event_rule.start,
                    values,
                    document.columns,
                )
                event_end = _render_time_value(
                    event_rule.end,
                    values,
                    document.columns,
                )
                time_expression = (
                    f"{event_start}~{event_end}"
                    if event_start and event_end and event_end != event_start
                    else event_start
                )
                if not event_type or len(event_type) > 64:
                    warnings.append(
                        {
                            "code": "event_type_invalid",
                            "file": _dataset_label(dataset),
                            "row": offset,
                            "message": (
                                f"事件类型“{event_type}”为空或超过 64 个字符，"
                                "事件字段已跳过。"
                            ),
                        }
                    )
                    event_rule = None
                    event_index = -1
                    event_type = ""
                    event_title = ""
                    time_expression = ""

            fingerprint = _row_fingerprint(
                document,
                values,
                event_type=event_type,
                title=event_title,
                time_expression=time_expression,
                entity_names=[item["name"] for item in row_entities],
            )
            if fingerprint in seen_fingerprints:
                duplicate_rows += 1
                continue
            seen_fingerprints.add(fingerprint)

            row_context = {
                "dataset": dataset,
                "row_number": offset,
                "values": values,
                "resolution": resolution,
                "entities": row_entities,
                "entity_by_ref": entity_by_ref,
                "event_index": event_index,
                "event_rule": event_rule,
                "event_type": event_type,
                "event_title": event_title,
                "time_expression": time_expression,
                "event_start": event_start,
                "event_end": event_end,
                "fingerprint": fingerprint,
                "lookup_trace": lookup_trace,
                "lookup_sources": lookup_sources,
            }
            row_contexts.append(row_context)
            for entity in row_entities:
                if entity["entity_type"] != "Location":
                    continue
                candidate_id = (
                    f"{len(row_contexts)}:{entity['ref']}"
                )
                candidate = {
                    "candidate_id": candidate_id,
                    "file": dataset.source_file,
                    "sheet": dataset.sheet,
                    "row": offset,
                    "raw_name": entity["name"],
                    "geometry": _location_geometry(
                        {**values, **entity["attributes"]}
                    ),
                }
                entity["location_candidate_id"] = candidate_id
                location_candidates.append(candidate)

    location_tolerance = float(document.dedup.location_geometry_tolerance)
    location_results = _resolve_table_locations(
        location_candidates,
        warnings,
        tolerance=location_tolerance,
        merge_policy=document.dedup.location_merge_policy,
    )

    records: list[DeterministicRecord] = []
    sentences: list[str] = []
    for context_index, context in enumerate(row_contexts, start=1):
        dataset = context["dataset"]
        resolution = context["resolution"]
        values = context["values"]
        entities = context["entities"]
        for entity in entities:
            candidate_id = entity.get("location_candidate_id")
            if not candidate_id:
                continue
            resolved = location_results.get(str(candidate_id))
            if not resolved:
                entity["skip"] = True
                continue
            entity["name"] = resolved["name"]
            entity["attributes"]["location_identity"] = resolved["location_identity"]
            geometry = resolved.get("geometry") or {}
            entity["attributes"].update(geometry)
            if geometry:
                entity["attributes"]["wkt"] = _wkt(geometry)
            entity["attributes"]["geometry_tolerance"] = location_tolerance
        entities = [entity for entity in entities if not entity.get("skip")]
        if not entities:
            skipped_rows += 1
            continue
        entity_by_ref = {item["ref"]: item for item in entities}

        prefix = (
            f"{dataset.source_file}"
            f"{'#' + dataset.sheet if dataset.sheet else ''}"
            f":{context['row_number']} "
        )
        sentence = prefix
        offset_by_ref: dict[str, int] = {}
        mentions: list[MentionSpec] = []
        for index, entity in enumerate(entities):
            if index:
                sentence += " | "
            name = _clean(entity["name"])
            offset = len(sentence)
            sentence += name
            offset_by_ref[entity["ref"]] = offset
            mentions.append(
                MentionSpec(
                    key=entity["ref"],
                    surface=name,
                    entity_type=entity["entity_type"],
                    offset=offset,
                    attributes={
                        **entity["attributes"],
                        **trace,
                        "source_file": dataset.source_file,
                        "source_sheet": dataset.sheet,
                        "source_row": context["row_number"],
                        "rule_ref": entity["ref"],
                    },
                )
            )

        event_rule = context["event_rule"]
        event_type = context["event_type"]
        event_title = context["event_title"]
        time_expression = context["time_expression"]
        participant_keys: list[str] = []
        location_key = ""
        if event_rule is not None:
            participant_keys = [
                ref for ref in event_rule.participants if ref in entity_by_ref
            ]
            if (
                event_rule.location
                and event_rule.location in entity_by_ref
                and entity_by_ref[event_rule.location]["entity_type"] == "Location"
            ):
                location_key = event_rule.location
            if not participant_keys and not location_key:
                warnings.append(
                    {
                        "code": "event_has_no_subject",
                        "file": _dataset_label(dataset),
                        "row": context["row_number"],
                        "message": "事件映射未生成参与实体或地点，事件已跳过。",
                    }
                )
        create_event = bool(event_rule is not None and (participant_keys or location_key))

        relations: list[RelationSpec] = []
        for relation_index, relation in enumerate(document.relations):
            if not evaluate_condition(
                relation_conditions.get(relation_index, []),
                values,
            ):
                continue
            subject = entity_by_ref.get(relation.subject)
            obj = entity_by_ref.get(relation.object)
            if subject is None or obj is None:
                continue
            relations.append(
                RelationSpec(
                    subject_key=relation.subject,
                    predicate_raw=relation.predicate,
                    object_key=relation.object,
                    offset=min(
                        offset_by_ref[relation.subject],
                        offset_by_ref[relation.object],
                    ),
                    time_expression=time_expression,
                    confidence=relation.confidence,
                    modality=relation.modality,
                    source_stance=relation.source_stance,
                    roles={},
                )
            )

        event_attributes: dict[str, Any] = {
            **trace,
            "source_file": dataset.source_file,
            "source_sheet": dataset.sheet,
            "source_row": context["row_number"],
            "event_fingerprint": context["fingerprint"],
            "table_event_ref": (
                str(event_rule.ref) if event_rule is not None else ""
            ),
            "table_row_values": dict(values),
            "table_lookups": context["lookup_trace"],
        }
        notice_number = next(
            (
                values[key]
                for key in ("notice_number", "announce_no", "announcement_no")
                if values.get(key)
            ),
            "",
        )
        if notice_number:
            event_attributes["notice_number"] = notice_number
        if event_rule is not None:
            event_attributes["field_evidence"] = {
                key: {
                    "raw_value": value,
                    "normalized_value": value,
                    "source": (
                        f"{context['lookup_sources'][key]['file']}"
                        f"#{context['lookup_sources'][key]['sheet']}"
                        f"!key:{context['lookup_sources'][key]['key']}"
                        if key in context["lookup_sources"]
                        else (
                            f"{dataset.source_file}"
                            f"{'#' + dataset.sheet if dataset.sheet else ''}"
                            f"!row:{context['row_number']}"
                            f"!column:{resolution.actual_headers.get(key, key)}"
                        )
                    ),
                    "rule_ref": event_rule.ref,
                }
                for key, value in values.items()
            }
            if context["event_end"] and context["event_end"] != context["event_start"]:
                sentence += f" | time={context['event_start']}~{context['event_end']}"
            elif context["event_start"]:
                sentence += f" | time={context['event_start']}"

        record = DeterministicRecord(
            record_id=f"table-{context_index}",
            sentence=sentence,
            char_start=0,
            event_type=event_type,
            title=event_title or entities[0]["name"],
            time_expression=time_expression,
            location_key=location_key or None,
            participant_keys=tuple(participant_keys),
            mentions=tuple(mentions),
            relations=tuple(relations),
            attributes=event_attributes,
            create_event=create_event,
        )
        records.append(record)
        sentences.append(sentence)
        if len(records) >= MAX_DETERMINISTIC_EVENTS:
            warnings.append(
                {
                    "code": "deterministic_event_limit",
                    "message": (
                        f"表格记录超过 {MAX_DETERMINISTIC_EVENTS}，后续记录未处理。"
                    ),
                }
            )
            break

    blocks: list[TextBlock] = []
    cursor = 0
    for index, record in enumerate(records, start=1):
        record = DeterministicRecord(
            **{**record.__dict__, "char_start": cursor}
        )
        records[index - 1] = record
        blocks.append(
            TextBlock(
                start=cursor,
                end=cursor + len(record.sentence),
                page=1,
                paragraph=index,
                kind="deterministic",
            )
        )
        cursor += len(record.sentence) + 2

    if duplicate_rows:
        warnings.append(
            {
                "code": "duplicate_table_row",
                "message": f"去重策略跳过 {duplicate_rows} 条重复表格记录。",
            }
        )
    if skipped_rows:
        warnings.append(
            {
                "code": "table_row_skipped",
                "message": f"因缺少有效实体或事件，跳过 {skipped_rows} 条表格记录。",
                "examples": skipped_examples,
            }
        )
    if duplicate_file_count:
        warnings.append(
            {
                "code": "duplicate_table_file",
                "message": f"压缩包内跳过 {duplicate_file_count} 个重复文件。",
            }
        )

    aggregated_warnings = _aggregate_warnings(warnings)
    event_count = sum(1 for record in records if record.create_event)
    unique_entities = {
        (mention.entity_type, mention.surface)
        for record in records
        for mention in record.mentions
    }
    mapped_columns = next(
        (
            item.get("mapped_columns", {})
            for item in table_diagnostics
            if isinstance(item.get("mapped_columns"), dict)
            and item.get("mapped_columns")
        ),
        {},
    )
    metadata = {
        "parser": "deterministic-table-adapter-v1",
        "adapter": "spreadsheet_table",
        "source_label": source_label,
        "source_file_count": source_file_count,
        "duplicate_file_count": duplicate_file_count,
        "row_count": processed_rows,
        "record_count": len(records),
        "entity_count": len(unique_entities),
        "event_count": event_count,
        "relation_count": sum(len(record.relations) for record in records),
        "duplicate_event_count": duplicate_rows,
        "dedup_count": duplicate_rows + duplicate_file_count,
        "skipped_row_count": skipped_rows,
        "skipped_rows": skipped_examples,
        "missing_columns": sorted(
            {
                missing
                for item in table_diagnostics
                for missing in item.get("missing_columns", [])
            }
        ),
        "recognized_headers": [
            {
                "file": item.get("file"),
                "sheet": item.get("sheet"),
                "headers": item.get("recognized_headers", []),
            }
            for item in table_diagnostics
            if item.get("recognized_headers") is not None
        ],
        "mapped_columns": mapped_columns,
        "table_diagnostics": table_diagnostics,
        "warning_count": len(aggregated_warnings),
        "adapter_rule": {
            "adapter": document.adapter,
            "checksum": str(getattr(adapter_rule, "checksum", "") or ""),
            "profile_id": str(
                (getattr(adapter_rule, "metadata", {}) or {}).get("profile_id")
                or ""
            ),
            "version": str(
                (getattr(adapter_rule, "metadata", {}) or {}).get("version")
                or ""
            ),
            "application_mode": document.application_mode,
        },
    }
    return DeterministicParseResult(
        records=records,
        text="\n\n".join(sentences),
        blocks=blocks,
        metadata=metadata,
        warnings=aggregated_warnings,
        media_type=media_type,
        page_count=max(1, len({item.sheet for item in selected_datasets})),
    )


def _datasets_for_content(
    filename: str,
    content: bytes,
    document: Any,
) -> tuple[list[_TableDataset], list[dict[str, Any]], list[dict[str, Any]]]:
    suffix = Path(filename).suffix.lower()
    _check_file_type(document, suffix)
    if suffix == ".csv":
        datasets, warnings, diagnostics = _csv_datasets(filename, content)
        return datasets, warnings, [diagnostics]
    if suffix in {".xlsx", ".xlsm"}:
        datasets, warnings, diagnostic = _xlsx_datasets(filename, content, document)
        return datasets, warnings, [diagnostic]
    raise ValueError(f"通用表格规则不支持文件类型：{suffix}")


def parse_spreadsheet_table_csv(
    filename: str,
    content: bytes,
    *,
    adapter_rule: Any = None,
) -> DeterministicParseResult:
    document = _source_document(adapter_rule)
    datasets, warnings, diagnostics = _datasets_for_content(
        filename,
        content,
        document,
    )
    return _parse_datasets(
        datasets,
        source_label=filename,
        adapter_rule=adapter_rule,
        initial_warnings=warnings,
        conversion_diagnostics=diagnostics,
        media_type="text/csv",
    )


def parse_spreadsheet_table_xlsx(
    filename: str,
    content: bytes,
    *,
    adapter_rule: Any = None,
) -> DeterministicParseResult:
    document = _source_document(adapter_rule)
    datasets, warnings, diagnostics = _datasets_for_content(
        filename,
        content,
        document,
    )
    return _parse_datasets(
        datasets,
        source_label=filename,
        adapter_rule=adapter_rule,
        initial_warnings=warnings,
        conversion_diagnostics=diagnostics,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )


def parse_spreadsheet_table_zip(
    filename: str,
    content: bytes,
    *,
    adapter_rule: Any = None,
) -> DeterministicParseResult:
    document = _source_document(adapter_rule)
    archive = expand_homogeneous_zip(
        filename,
        content,
        allowed_groups={"tabular_group"},
    )
    datasets: list[_TableDataset] = []
    warnings: list[dict[str, Any]] = []
    diagnostics: list[dict[str, Any]] = []
    seen_hashes: set[str] = set()
    duplicate_files = 0
    for member in archive.members:
        digest = sha256(member.content).hexdigest()
        if digest in seen_hashes:
            duplicate_files += 1
            continue
        seen_hashes.add(digest)
        member_datasets, member_warnings, member_diagnostics = (
            _datasets_for_content(member.path, member.content, document)
        )
        datasets.extend(member_datasets)
        warnings.extend(member_warnings)
        diagnostics.extend(member_diagnostics)
    if not datasets:
        raise ValueError("ZIP 内没有符合规则的表格文件")
    return _parse_datasets(
        datasets,
        source_label=filename,
        adapter_rule=adapter_rule,
        initial_warnings=warnings,
        conversion_diagnostics=diagnostics,
        source_file_count=len(archive.members),
        duplicate_file_count=duplicate_files,
        media_type="application/zip",
    )
