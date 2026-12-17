# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from typing import Any, Literal

import yaml

from .adapter_rules import (
    AdapterRuleDocument,
    compile_adapter_rule,
    parse_adapter_rule_document,
)
from .lexicon import PREDICATE_ALIASES
from .spreadsheet_dsl import header_fingerprint, normalize_header


MappingPattern = Literal[
    "activity_record",
    "entity_list",
    "relation_table",
    "cross_table",
]


def spreadsheet_header_fingerprint(headers: list[str]) -> str:
    return header_fingerprint(headers)


def _clean_headers(values: Any) -> list[str]:
    if not isinstance(values, list):
        return []
    return list(
        dict.fromkeys(
            str(value).strip()
            for value in values
            if str(value or "").strip()
        )
    )


def _column_key(headers: list[str], used: set[str], prefix: str, index: int) -> str:
    candidate = prefix
    if candidate in used:
        candidate = f"{prefix}_{index + 1}"
    while candidate in used:
        index += 1
        candidate = f"{prefix}_{index + 1}"
    return candidate


def _available_header(selected: Any, headers: list[str]) -> str:
    value = str(selected or "").strip()
    if not value:
        return ""
    if value not in headers:
        raise ValueError(f"所选表头“{value}”不在当前文件表头中")
    return value


def _canonical_predicate(value: Any, fallback: str = "位于") -> str:
    cleaned = str(value or "").strip() or fallback
    if cleaned in PREDICATE_ALIASES:
        return cleaned
    for canonical, aliases in PREDICATE_ALIASES.items():
        if cleaned in aliases:
            return canonical
    raise ValueError(f"不支持的关系谓词：{cleaned}")


def build_spreadsheet_mapping_rule(
    *,
    name: str = "通用军事表格映射规则",
    pattern: MappingPattern = "activity_record",
    file_types: list[str] | None = None,
    sheets: list[str] | None = None,
    header_row: int = 1,
    headers: list[str] | None = None,
    mapping: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a safe adapter rule from visual table-mapping choices.

    The frontend only submits header names and whitelisted semantic roles. All
    template/condition/regex validation still goes through ``AdapterRuleDocument``.
    """

    visible_headers = _clean_headers(headers or [])
    if not visible_headers:
        raise ValueError("生成映射草稿前需要先读取表头")
    values = mapping if isinstance(mapping, dict) else {}
    selected_file_types = [
        item
        for item in (file_types or ["csv", "xlsx", "xlsm"])
        if item in {"csv", "xlsx", "xlsm"}
    ]
    if not selected_file_types:
        selected_file_types = ["csv", "xlsx", "xlsm"]
    selected_sheets = _clean_headers(sheets or [])
    header_row = max(1, int(header_row or 1))

    columns: dict[str, list[str]] = {}
    used_keys: set[str] = set()
    used_headers: dict[str, str] = {}
    role_to_key: dict[str, str] = {}

    role_headers = {
        "ship": _available_header(values.get("ship"), visible_headers),
        "unit": _available_header(values.get("unit"), visible_headers),
        "location": _available_header(values.get("location"), visible_headers),
        "start": _available_header(values.get("start"), visible_headers),
        "end": _available_header(values.get("end"), visible_headers),
        "activity": _available_header(values.get("activity"), visible_headers),
        "entity_name": _available_header(values.get("entity_name"), visible_headers),
        "subject": _available_header(values.get("subject"), visible_headers),
        "object": _available_header(values.get("object"), visible_headers),
        "time": _available_header(values.get("time"), visible_headers),
    }
    lookup_columns = _clean_headers(values.get("lookup_columns"))
    lookup_visible_headers = _clean_headers(
        values.get("lookup_headers") or visible_headers
    )
    for header in lookup_columns:
        _available_header(header, lookup_visible_headers)

    def add_column(role: str, header: str, preferred_key: str) -> str:
        if not header:
            return ""
        normalized = normalize_header(header)
        previous = used_headers.get(normalized)
        if previous is not None:
            return previous
        key = _column_key(visible_headers, used_keys, preferred_key, len(columns))
        used_keys.add(key)
        used_headers[normalized] = key
        columns[key] = [header]
        role_to_key[role] = key
        return key

    ship_key = add_column("ship", role_headers["ship"], "ship_no")
    unit_key = add_column("unit", role_headers["unit"], "unit")
    location_key = add_column("location", role_headers["location"], "location")
    start_key = add_column("start", role_headers["start"], "start")
    end_key = add_column("end", role_headers["end"], "end")
    activity_key = add_column("activity", role_headers["activity"], "activity")
    entity_key = add_column("entity_name", role_headers["entity_name"], "entity_name")
    subject_key = add_column("subject", role_headers["subject"], "subject")
    object_key = add_column("object", role_headers["object"], "object")
    time_key = add_column("time", role_headers["time"], "time")

    entities: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    relations: list[dict[str, Any]] = []
    lookups: list[dict[str, Any]] = []

    if pattern in {"activity_record", "cross_table"}:
        entity_key = ship_key or entity_key or unit_key
        if not entity_key:
            raise ValueError("活动记录表至少需要选择舰艇/单位列")
        ship_entity_type = str(values.get("ship_entity_type") or "Equipment")
        if ship_entity_type not in {
            "Person",
            "Organization",
            "Country",
            "Location",
            "Facility",
            "Equipment",
        }:
            raise ValueError("舰艇/单位实体类型无效")
        attributes = [item for item in (ship_key, unit_key) if item]
        identity = [entity_key]
        entities.append(
            {
                "ref": "primary_entity",
                "type": ship_entity_type,
                "name": f"{{{entity_key}}}",
                "identity": identity,
                "attributes": attributes,
            }
        )
        if location_key:
            entities.append(
                {
                    "ref": "location",
                    "type": "Location",
                    "name": f"{{{location_key}}}",
                    "identity": [location_key],
                    "attributes": [location_key],
                }
            )
        if activity_key:
            event: dict[str, Any] = {
                "ref": "activity_event",
                "type": f"{{{activity_key}}}",
                "title": f"{{{entity_key}}}{{{activity_key}}}",
                "start": start_key,
                "end": end_key,
                "participants": ["primary_entity"],
                "attributes": [activity_key],
            }
            if location_key:
                event["location"] = "location"
            events.append(event)
        if location_key and bool(values.get("create_location_relation", True)):
            relations.append(
                {
                    "subject": "primary_entity",
                    "predicate": _canonical_predicate(
                        values.get("relation_predicate"),
                        "位于",
                    ),
                    "object": "location",
                    "modality": "actual",
                    "source_stance": "own_assessment",
                    "when": f"{location_key} is not empty",
                }
            )
        if pattern == "cross_table":
            lookup_sheet = str(values.get("lookup_sheet") or "").strip()
            if lookup_sheet:
                lookup_key = ship_key
                if not lookup_key:
                    raise ValueError("跨表关联需要舰艇/单位列作为关联键")
                lookup_column_keys = [
                    add_column(
                        f"lookup_{index}",
                        header,
                        f"lookup_column_{index + 1}",
                    )
                    for index, header in enumerate(lookup_columns)
                ]
                lookup_column_keys = [item for item in lookup_column_keys if item]
                if not lookup_column_keys:
                    raise ValueError("跨表关联至少需要选择一列回填字段")
                lookup_columns = [*lookup_column_keys]
                lookups.append(
                    {
                        "sheet": "",
                        "key": lookup_key,
                        "lookup_sheet": lookup_sheet,
                        "lookup_key": lookup_key,
                        "columns": lookup_columns,
                    }
                )
                entities[0]["attributes"] = list(
                    dict.fromkeys([*entities[0]["attributes"], *lookup_columns])
                )
    elif pattern == "entity_list":
        selected_key = entity_key or ship_key
        if not selected_key:
            raise ValueError("实体清单表需要选择实体名称列")
        entity_type = str(values.get("entity_type") or "Equipment")
        if entity_type not in {
            "Person",
            "Organization",
            "Country",
            "Location",
            "Facility",
            "Equipment",
        }:
            raise ValueError("实体类型无效")
        entities.append(
            {
                "ref": "listed_entity",
                "type": entity_type,
                "name": f"{{{selected_key}}}",
                "identity": [selected_key],
                "attributes": [
                    item
                    for item in dict.fromkeys(
                        [selected_key, unit_key, location_key]
                    )
                    if item
                ],
            }
        )
        if location_key and selected_key != location_key:
            entities.append(
                {
                    "ref": "location",
                    "type": "Location",
                    "name": f"{{{location_key}}}",
                    "identity": [location_key],
                    "attributes": [location_key],
                }
            )
            relations.append(
                {
                    "subject": "listed_entity",
                    "predicate": "位于",
                    "object": "location",
                    "when": f"{location_key} is not empty",
                }
            )
    else:
        if not subject_key or not object_key:
            raise ValueError("关系表需要选择主体列和客体列")
        subject_type = str(values.get("subject_entity_type") or "Equipment")
        object_type = str(values.get("object_entity_type") or "Location")
        entities.extend(
            [
                {
                    "ref": "subject",
                    "type": subject_type,
                    "name": f"{{{subject_key}}}",
                    "identity": [subject_key],
                    "attributes": [subject_key],
                },
                {
                    "ref": "object",
                    "type": object_type,
                    "name": f"{{{object_key}}}",
                    "identity": [object_key],
                    "attributes": [object_key],
                },
            ]
        )
        relation: dict[str, Any] = {
            "subject": "subject",
            "predicate": _canonical_predicate(
                values.get("relation_predicate"),
                "位于",
            ),
            "object": "object",
            "modality": str(values.get("modality") or "actual"),
            "source_stance": str(
                values.get("source_stance") or "own_assessment"
            ),
        }
        if time_key:
            event_rule = {
                "ref": "relation_event",
                "type": str(values.get("event_type") or "关系事件"),
                "title": f"{{{subject_key}}}关系事件",
                "start": time_key,
                "participants": ["subject"],
                "location": "object",
                "attributes": [time_key],
            }
            events.append(event_rule)
        relations.append(relation)

    payload: dict[str, Any] = {
        "schema_version": "1",
        "kind": "adapter_rule",
        "name": str(name or "通用军事表格映射规则").strip()[:120],
        "description": "由可视化表头映射生成，保存前需人工确认。",
        "adapter": "spreadsheet_table",
        "application_mode": "extend",
        "rule_mode": "no_agent",
        "source": {
            "file_types": selected_file_types,
            "sheet_mode": "selected" if selected_sheets else "all",
            "sheets": selected_sheets,
            "header_row": header_row,
        },
        "columns": columns,
        "entities": entities,
        "events": events,
        "relations": relations,
        "lookups": lookups,
        "dedup": {
            "entity_key": ["type", "identity"],
            "event_key": [],
            "location_geometry_tolerance": 0.0005,
            "location_merge_policy": "merge",
        },
    }
    document, normalized = parse_adapter_rule_document(
        yaml.safe_dump(payload, allow_unicode=True, sort_keys=False),
        file_name=f"{payload['name']}.yaml",
    )
    compiled = compile_adapter_rule(
        document.model_dump_json(),
        file_name=f"{payload['name']}.yaml",
    )
    warnings: list[str] = []
    if not location_key:
        warnings.append("未选择地点列，不会生成地点实体和位于关系。")
    if not start_key and not end_key:
        warnings.append("未选择时间列，事件将保留未知时间。")
    if pattern == "cross_table" and not lookups:
        warnings.append("未配置跨表关联，将仅按当前工作表字段抽取。")
    return {
        "mode": "no_agent",
        "rule_mode": "no_agent",
        "table_type": "spreadsheet_table",
        "pattern": pattern,
        "adapter": "spreadsheet_table",
        "application_mode": document.application_mode,
        "document": document.model_dump(mode="json"),
        "content": yaml.safe_dump(
            document.model_dump(mode="json"),
            allow_unicode=True,
            sort_keys=False,
        ),
        "normalized_content": normalized,
        "checksum": compiled.checksum,
        "warnings": warnings,
        "requires_confirmation": True,
        "recognized_items": len(columns) + len(entities) + len(events) + len(relations),
        "header_fingerprint": spreadsheet_header_fingerprint(visible_headers),
        "mapped_headers": {
            key: columns[value][0]
            for key, value in role_to_key.items()
            if value in columns
        },
    }
