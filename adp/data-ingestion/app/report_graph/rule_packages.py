# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import base64
import json
from typing import Any, Literal

import yaml

from .adapter_rules import AdapterRuleDocument, adapter_rule_example
from .agent_rules import AgentRuleDocument
from .derivation import DerivationRuleDocument, derivation_rule_example
from .structured_rules import (
    STRUCTURED_RULE_EXAMPLE_YAML,
    StructuredRuleDocument,
)


RulePackageCategory = Literal[
    "document",
    "shooting_bulletin",
    "annotated_image",
    "spreadsheet_table",
    "derivation",
]
RulePackageMode = Literal["agent", "no_agent"]

# A tiny valid PNG used only as a template-package sample placeholder.
_PNG_SAMPLE_BASE64 = (
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8"
    "/x8AAusB9Y9Z0wAAAABJRU5ErkJggg=="
)

RULE_PACKAGE_CATEGORIES: tuple[dict[str, Any], ...] = (
    {
        "key": "document_text",
        "category": "document",
        "adapter": "document_text",
        "rule_format": "structured-v1",
        "file_types": ["txt", "md", "docx", "pdf", "zip"],
        "name": "普通文档抽取规则",
        "description": "TXT、MD、DOCX、PDF 及同类型文档 ZIP 的实体、关系和事件规则。",
    },
    {
        "key": "shooting_bulletin",
        "category": "shooting_bulletin",
        "adapter": "shooting_bulletin",
        "rule_format": "adapter-v1",
        "file_types": ["csv", "xlsx", "xlsm", "zip"],
        "name": "射击公告抽取规则",
        "description": "表头别名、必需列、区域合并、时间展开、坐标容差和公告去重。",
    },
    {
        "key": "annotated_image",
        "category": "annotated_image",
        "adapter": "annotated_image",
        "rule_format": "adapter-v1",
        "file_types": ["jpg", "jpeg", "png", "webp", "bmp", "tif", "tiff", "zip"],
        "name": "带标注图片抽取规则",
        "description": "舰号正则、舰船分类、活动、地点、排除词和框文匹配阈值。",
    },
    {
        "key": "spreadsheet_table",
        "category": "spreadsheet_table",
        "adapter": "spreadsheet_table",
        "rule_format": "adapter-v1",
        "file_types": ["csv", "xlsx", "xlsm", "zip"],
        "name": "通用军事表格抽取规则",
        "description": "表头列映射、实体、事件、关系、跨表关联和去重策略。",
    },
    {
        "key": "derivation",
        "category": "derivation",
        "adapter": "derivation",
        "rule_format": "derivation-v1",
        "file_types": [],
        "name": "动态推导规则",
        "description": "基于已发布事实和事件生成独立推导状态，不用于普通报文导入。",
    },
)

_CATEGORY_BY_KEY = {
    str(item["category"]): item for item in RULE_PACKAGE_CATEGORIES
}

_AGENT_INSTRUCTIONS: dict[str, str] = {
    "document": (
        "只处理用户本次明确选择的普通文档。普通文档在本次导入前必须先调用 "
        "ingest_report_file，提交期间始终使用本规则的 target_category=document。"
        "抽取实体、关系、事件、时间和原文证据；不得猜测缺失的日期、国家、坐标、"
        "舰名或关系方向。所有结论都必须保留字符区间或页码/段落证据。"
    ),
    "shooting_bulletin": (
        "只处理用户明确选择为射击公告的 CSV/Excel/ZIP。调用 ingest_report_file 时"
        "必须传 table_type=shooting_bulletin；不得自行把表格判断为射击公告，也不得"
        "改用通用军事表格规则。保留时间展开、区域合并、坐标容差和公告去重结果，"
        "并输出识别到的时间、区域、坐标、公告字段及数量。"
    ),
    "annotated_image": (
        "只处理用户明确选择的带标注图片或图片 ZIP。调用 ingest_report_file 时使用"
        "带标注图片路径；保留舰号、标注框、OCR 文本及框文关联证据。无法确认的"
        "框文匹配必须进入复核，不得编造识别结果。"
    ),
    "spreadsheet_table": (
        "只处理用户明确选择为通用军事表格的 CSV/Excel/ZIP。调用 ingest_report_file "
        "时必须传 table_type=spreadsheet_table；不得自行判断表格类型。根据用户确认"
        "的列映射抽取实体、事件、关系和跨表关联，并在执行前列出缺失列、跳过行和"
        "去重数量。不得把通用军事表格路由到射击公告适配器。"
    ),
    "derivation": (
        "只用于动态推导，不用于普通报文导入。仅依据已发布的关系和事件生成独立"
        "推导状态，必须与抽取关系分开保存并保留输入事实版本与解释。"
    ),
}

_SAMPLE_FILES: dict[str, dict[str, str]] = {
    "document": {
        "filename": "sample-report.txt",
        "media_type": "text/plain",
        "encoding": "utf-8",
        "content": "2026年12月3日09时15分，临海舰驶往青龙港。",
    },
    "shooting_bulletin": {
        "filename": "sample-shooting-bulletin.csv",
        "media_type": "text/csv",
        "encoding": "utf-8",
        "content": (
            "Announce,AnnounceNo,Unit,Date,Start,End,Area\n"
            "实弹射击,R-18,海军司令部,2026-12-05,000000,090000,R-18限制区\n"
        ),
    },
    "annotated_image": {
        "filename": "sample-annotated-image.png",
        "media_type": "image/png",
        "encoding": "base64",
        "content": _PNG_SAMPLE_BASE64,
    },
    "spreadsheet_table": {
        "filename": "sample-military-table.csv",
        "media_type": "text/csv",
        "encoding": "utf-8",
        "content": (
            "舰号,单位,地点,开始时间,结束时间,活动\n"
            "101,东海舰队,左营港,2026-12-01 08:00,2026-12-01 17:00,靠泊\n"
        ),
    },
    "derivation": {
        "filename": "sample-published-facts.json",
        "media_type": "application/json",
        "encoding": "utf-8",
        "content": json.dumps(
            {
                "relations": [
                    {"subject": "101", "predicate": "驻泊", "object": "左营港"},
                    {"subject": "101", "predicate": "补给", "object": "左营港"},
                ]
            },
            ensure_ascii=False,
            indent=2,
        ),
    },
}

_NO_AGENT_GUIDES: dict[str, str] = {
    "document": """\
# 无 Agent 普通文档规则字段说明

- `schema_version`：必填，固定为 `"1"`。
- `name`：必填，规则名称。
- `description`：可选，规则用途与适用范围。
- `application_mode`：可选，`extend`（追加内置规则）或 `replace`（仅执行用户规则）。
- `rule_mode`：可选但建议填写，固定为 `no_agent`。
- `entity_rules` / `relation_rules` / `event_rules`：至少配置一类；规则 `id` 必须全局唯一。
- 正则只支持安全正则白名单，不支持脚本、外部请求和复杂表达式。

示例：在 `entity_rules` 中使用 `terms` 声明舰名/港口名，在 `relation_rules` 中使用
命名分组 `(?P<subject>...)` 与 `(?P<object>...)` 声明关系，在 `event_rules` 中声明
触发词与参与方类型。
""",
    "shooting_bulletin": """\
# 无 Agent 射击公告规则字段说明

- `schema_version`：必填，固定为 `"1"`。
- `kind`：必填，固定为 `adapter_rule`。
- `adapter`：必填，固定为 `shooting_bulletin`。
- `rule_mode`：建议填写 `no_agent`。
- `application_mode`：`extend` 或 `replace`。
- `field_aliases`：表头字段别名，仅允许平台射击公告字段。
- `required_columns`：必需字段；缺失时明确失败。
- `geometry_tolerance`：0 到 1 的坐标容差。
- `merge_policy`：`same_region` / `duplicate_event` 等合并策略，可选
  `merge`、`skip`、`review`、`keep_separate`。
- 时间展开、区域合并、坐标容差和公告去重由专用适配器保留执行。
""",
    "annotated_image": """\
# 无 Agent 带标注图片规则字段说明

- `adapter`：固定为 `annotated_image`。
- `hull_patterns`：安全正则，用于识别舰号/舷号。
- `ship_classes`：分类别名到规范舰船类型的映射。
- `activities` / `locations` / `exclusions`：活动、地点和排除词列表。
- `thresholds`：允许 `rectangle_match_min_score`、
  `rectangle_ambiguity_margin`、`duplicate_text_distance_px`。
- 低置信度或歧义框文匹配不会自动发布，会进入人工复核。
""",
    "spreadsheet_table": """\
# 无 Agent 通用军事表格规则字段说明

- `adapter`：固定为 `spreadsheet_table`。
- `source`：文件类型、工作表范围、表头行。
- `columns`：逻辑列标识到实际表头别名的映射。
- `entities`：实体类型、名称模板、身份列和属性列。
- `events`：事件类型、标题、起止时间、参与方和地点。
- `relations`：主体、平台标准谓词、客体、情态与立场。
- `lookups`：跨表关联；`dedup`：实体/事件去重与坐标合并策略。
- 所有模板占位符、条件和正则只能使用平台白名单。
""",
    "derivation": """\
# 动态推导规则字段说明

- `schema_version`：固定为 `"1"`。
- `kind`：固定为 `derivation`。
- `rules`：至少一条推导规则，规则 `id` 唯一。
- `required_relations` / `forbidden_relations`：引用平台标准谓词。
- `max_depth`：最大推导深度，平台限制为 32。
- 推导状态与抽取关系分开保存，不作为普通报文导入规则使用。
""",
}


def _agent_template_document(category: str) -> dict[str, Any]:
    spec = _CATEGORY_BY_KEY[category]
    table_type = (
        category if category in {"shooting_bulletin", "spreadsheet_table"} else None
    )
    return {
        "schema_version": "1",
        "kind": "agent_rule",
        "name": f"{spec['name']}（Agent）",
        "description": f"Agent 模式专用：{spec['description']}",
        "rule_mode": "agent",
        "target_category": category,
        "table_type": table_type,
        "instructions": _AGENT_INSTRUCTIONS[category],
        "guardrails": [
            "不得自动判断表格类型；表格类型必须来自用户当前选择。",
            "不得静默更换规则或改用另一模式的规则。",
            "所有输出必须绑定原文证据或可追溯的表格行。",
        ],
    }


def _agent_yaml(document: dict[str, Any]) -> str:
    return (
        "# Agent 规则 YAML 模板\n"
        "# 仅供 Agent 模式使用；上传后不会自动生效，必须在本次任务中明确选择。\n"
        + yaml.safe_dump(document, allow_unicode=True, sort_keys=False)
    )


def _json_schema_for(category: str, mode: str) -> dict[str, Any]:
    if mode == "agent":
        schema = AgentRuleDocument.model_json_schema()
    elif category == "document":
        schema = StructuredRuleDocument.model_json_schema()
    elif category == "derivation":
        schema = DerivationRuleDocument.model_json_schema()
    else:
        schema = AdapterRuleDocument.model_json_schema()
    schema = dict(schema)
    schema["$schema"] = "https://json-schema.org/draft/2020-12/schema"
    schema["title"] = (
        f"{'Agent' if mode == 'agent' else '无 Agent'} "
        f"{_CATEGORY_BY_KEY[category]['name']}规则"
    )
    return schema


def _no_agent_template(category: str, rule_format: str) -> dict[str, str]:
    if category == "document":
        if rule_format == "json":
            payload = yaml.safe_load(STRUCTURED_RULE_EXAMPLE_YAML)
            return {
                "filename": "report-extraction-rules.example.json",
                "content": json.dumps(payload, ensure_ascii=False, indent=2),
                "rule_format": "structured-v1",
            }
        return {
            "filename": "report-extraction-rules.example.yaml",
            "content": STRUCTURED_RULE_EXAMPLE_YAML,
            "rule_format": "structured-v1",
        }
    if category == "derivation":
        example = derivation_rule_example(rule_format)
        return {**example, "rule_format": "derivation-v1"}
    example = adapter_rule_example(category, rule_format, mode="no_agent")
    return {**example, "rule_format": "adapter-v1"}


def _mode_guide(category: str, mode: str) -> str:
    if mode == "no_agent":
        return _NO_AGENT_GUIDES[category]
    spec = _CATEGORY_BY_KEY[category]
    return f"""\
# Agent {spec['name']}字段说明

- `schema_version`：必填，固定为 `"1"`。
- `kind`：必填，固定为 `agent_rule`。
- `name`：必填，规则名称。
- `rule_mode`：必填，固定为 `agent`。
- `target_category`：本模板固定为 `{category}`，不允许跨类别使用。
- `table_type`：射击公告/通用军事表格必须与用户当前明确选择一致；普通文档、图片、动态推导为空。
- `instructions`：必填，自然语言执行说明；必须保留原文证据，不得编造事实。
- `guardrails`：可选，安全与执行约束列表。

Agent 只能读取 Agent 规则库；如果同一规则要在无 Agent 模式使用，必须通过
“复制发布到另一模式”生成独立版本。模板上传后不会自动生效，本次任务必须显式选择。
"""


def rule_package(
    category: str,
    *,
    mode: str = "no_agent",
    rule_format: str = "yaml",
) -> dict[str, Any]:
    if category not in _CATEGORY_BY_KEY:
        raise ValueError(f"不支持的规则模板类别：{category}")
    if mode not in {"agent", "no_agent"}:
        raise ValueError("规则模式必须是 agent 或 no_agent")
    if rule_format not in {"yaml", "json"}:
        raise ValueError("规则模板格式必须是 yaml 或 json")
    spec = _CATEGORY_BY_KEY[category]
    if mode == "agent":
        document = _agent_template_document(category)
        if rule_format == "json":
            filename = f"agent-{category.replace('_', '-')}-rule.example.json"
            content = json.dumps(document, ensure_ascii=False, indent=2)
        else:
            filename = f"agent-{category.replace('_', '-')}-rule.example.yaml"
            content = _agent_yaml(document)
        resolved_rule_format = "agent-v1"
    else:
        example = _no_agent_template(category, rule_format)
        filename = example["filename"]
        content = example["content"]
        resolved_rule_format = example["rule_format"]
    suffix = "json" if rule_format == "json" else "yaml"
    return {
        "key": category,
        "category": category,
        "adapter": spec["adapter"],
        "mode": mode,
        "rule_mode": mode,
        "name": spec["name"],
        "description": spec["description"],
        "rule_format": resolved_rule_format,
        "file_types": list(spec["file_types"]),
        "builtin": True,
        "filename": filename,
        "content": content,
        "guide_filename": f"{category}-{mode}-guide.md",
        "guide": _mode_guide(category, mode),
        "schema_filename": f"{category}-{mode}-schema.{suffix}",
        "json_schema": _json_schema_for(category, mode),
        "sample": dict(_SAMPLE_FILES[category]),
    }


def rule_templates_payload(mode: str = "") -> list[dict[str, Any]]:
    # Keep the legacy no-mode catalog payload at five templates for existing
    # clients; new clients always request an explicit mode.
    modes = [mode if mode in {"agent", "no_agent"} else "no_agent"]
    items: list[dict[str, Any]] = []
    for current_mode in modes:
        for category in RULE_PACKAGE_CATEGORIES:
            item = {
                **category,
                "mode": current_mode,
                "rule_mode": current_mode,
                "rule_format": (
                    "agent-v1"
                    if current_mode == "agent"
                    else str(category["rule_format"])
                ),
            }
            items.append(item)
    return items


def package_sample_binary(sample: dict[str, Any]) -> bytes:
    content = str(sample.get("content") or "")
    if sample.get("encoding") == "base64":
        return base64.b64decode(content)
    return content.encode("utf-8")
