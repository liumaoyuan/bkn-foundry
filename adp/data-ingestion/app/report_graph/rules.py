from __future__ import annotations

from dataclasses import dataclass, field, replace
from hashlib import sha256
import json
import os
from pathlib import Path
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .models import ExtractionRuleProfile, ExtractionRun
from ..query_safety import ordered_models
from .agent_rules import (
    AGENT_RULE_FORMAT,
    AgentRuleError,
    compile_agent_rule,
)
from .adapter_rules import (
    ADAPTER_RULE_FORMAT,
    AdapterRuleError,
    adapter_applicable_file_types,
    compile_adapter_rule,
    compile_adapter_rule_metadata,
    parse_adapter_rule_document,
)
from .derivation import DERIVATION_RULE_FORMAT
from .rule_packages import rule_package, rule_templates_payload as build_rule_templates
from .rule_plan import (
    RuleExecutionPlan,
    adapter_execution_plan,
    default_execution_plan,
    derivation_execution_plan,
    natural_language_execution_plan,
    structured_execution_plan,
)
from .structured_rules import (
    STRUCTURED_RULE_FORMAT,
    StructuredRuleError,
    StructuredRulePack,
    compile_structured_rule,
    parse_structured_rule_document,
    structured_rule_metadata,
)
from .unified_rules import CATEGORY_FILE_TYPES, normalize_target_category


DEFAULT_RULE_VERSION = "report-graph-default-rules-v5"
AGENT_DEFAULT_RULE_VERSION = DEFAULT_RULE_VERSION
NO_AGENT_DEFAULT_RULE_VERSION = "report-graph-no-agent-default-rules-v1"
RULE_MODE_AGENT = "agent"
RULE_MODE_NO_AGENT = "no_agent"
RULE_MODES = (RULE_MODE_AGENT, RULE_MODE_NO_AGENT)
VALID_TABLE_TYPES = ("shooting_bulletin", "spreadsheet_table")
MAX_RULE_CONTENT_CHARS = max(
    1000,
    int(os.getenv("REPORT_RULE_MAX_CONTENT_CHARS", "120000")),
)

DEFAULT_EXTRACTION_RULES = """# 海空情报文默认抽取方案

## 1. 执行顺序

1. 用户为本次报文明确指定规则文件时，该规则完整替换本默认方案。
2. 用户未指定规则时，执行本默认方案；不得自动沿用历史上传规则。
3. 模型不可用时，回退到平台内置规则抽取；必须标记 fallback，不能声称已执行用户自然语言规则。
4. 所有结论必须绑定原文证据、页码/段落或字符范围。
5. mock/演示/测试数据不得反向修改生产默认规则和词典；演示中的准备态结论只能由独立推导规则生成。

## 2. 时间

- 分别保留发生时间、观察时间、报道时间和处理时间；缺失时不得混用。
- 支持绝对时间、日期范围、相对时间、军用日期简写、时区和模糊时间。
- 保留原始时间表达，再规范化 start/end 和粒度。
- AIS 航迹按时间戳排序；乱序点需要重新排序，重复时间点保留来源但不得重复计数。
- 规范化结果必须同时保留原文、起止时间、粒度、锚点、时区和推断方式。

## 3. 实体

- Country：国家、地区政治实体。
- Organization：海军、舰队、司令部、政府机构、武装组织。
- Equipment：军舰、潜艇、航母、飞机、无人机、导弹、雷达及其他装备平台。
- Facility：基地、军港、机场、阵地、码头、发射场、雷达站。
- Location：国家、海域、岛礁、港口、城市、坐标区域。
- Event：移动、航渡、巡逻、演习、部署、抵离港、侦察、跟踪、拦截、交火等。
- Person：只抽取有明确姓名或明确职务身份的人物。
- 时间、航速、航向、方位、经纬度、MMSI、IMO、呼号和说明性原文短语应写入相关实体或关系属性，不得创建为独立实体。
- 不创建 Other、Report、Role、unknown 类型的图谱实体；无法归入上述实体类型的文本只保留为证据或属性。

## 4. 事件

- Event 只表示可独立引用的真实事件，不把普通属性或单个关系硬造成事件。
- 事件至少保留类型、标题、参与实体、地点、时间、状态、置信度和原文证据。
- 同一事件被多篇报文提及时可以对齐；对齐未审核前不得把候选事件绑定为正式事实事件。
- 事件冲突必须保留各报文断言、来源立场和证据，不得用单一摘要覆盖。

## 5. 舰船与装备口径

- 舰船名称优先；同时保留舷号、船型、舰级、国家/所属力量、MMSI、IMO、呼号等标识。
- 同一艘舰的舰名、舷号、MMSI、IMO、呼号视为强力消歧依据，但不能把不同国家的同名舰合并。
- 国家、军种、舰级、别名冲突时降低置信度并进入人工复核。
- 装备阵地需要保留名称、类型、所属国家/力量、所在位置和原文证据。
- 经纬度优先保留原始格式和 WGS84 规范化值；不得编造缺失坐标。

## 6. 关系

- 必须区分方向，例如“A 驶往 B”与“B 接收 A”不是同一关系方向。
- 动作关系优先覆盖：隶属、隶属国家、驻泊、位于、从…出发、驶往、驶离、经过、穿越、巡逻、侦察、跟踪、接近、拦截、支援、伴随、会合、派出、组成编队、发送/接收识别信号、部署、演习、发射、起降。
- 只有原文明确发生、主体客体完整且有原文证据的直接动作才能抽取为关系。
- “准备出港、出港准备、待出港、即将出港、可出航、具备出港条件”等准备态、待命态、能力态、意图态和预测态不属于关系，不得映射成“出发”或其他关系；原文只作为证据或动态推导输入保留。
- 动态推导状态必须与抽取关系分开保存，标记 `derived/inferred`，不得伪装成关系断言。
- “据称、可能、计划、否认”分别映射 reported/possible/planned/denied，不得当作确定事实。
- 事件关系必须使用原文中的明确动作和时间；仅凭共现不得推断因果关系。

## 7. 关系消歧

- 关系先做同义词归一，再处理主动/被动、正向/反向和主体/客体类型约束。
- 原始关系表达必须保留；归一后的规范关系不得覆盖原文证据。
- 否定、计划、可能、转述、敌方声称和历史引用的关系必须进入相应状态，不得发布为确定事实。
- 两艘舰会合、共线或同时出现不能推断隶属、攻击或敌对关系。

## 8. AIS 航迹

- 船名/MMSI 是航迹主体；每个时间点的经纬度、SOG、COG、航向和航行状态作为航迹证据。
- 连续 AIS 点聚合为一个“航行/航渡/巡逻轨迹”事件，并按时间形成有序轨迹，而不是把每个坐标点创建为独立实体。
- 轨迹起点、终点、途经海域、速度突变、停留、掉头、关闭 AIS 等变化作为事件描述或轨迹属性。
- 同一 MMSI 跨报文保持同一装备主体；MMSI 与舰名冲突时进入人工复核。

## 9. 实体统一

1. 类型必须一致；Equipment 不能与 Organization 或 Location 自动合并。
2. 先做规范化名称精确匹配，再做批准别名匹配。
3. 舰船 MMSI、IMO、舷号匹配优先于名称相似度。
4. 国家/所属力量冲突时禁止自动合并。
5. 综合分数达到 0.92 可自动合并；0.72 至 0.92 进入人工复核；低于 0.72 保留候选。
6. 关系出现反向表达时按词典逆关系转换；主体/客体类型不满足约束时进入复核。

## 10. 立场、可信度与审核

- `own_assessment`、`reported_by_other`、`claimed_by_opponent`、`historical_reference`、`unconfirmed`、`denied` 必须分开保存。
- 抽取置信度表示系统判断把握，可信度表示业务事实可信程度，不能合并成一个分数。
- 高置信度可进入待发布图谱；中置信度进入人工审核；低置信度只保留候选。
- 支持、否认和冲突证据数量必须跨同一事实的断言汇总。

## 11. 证据和输出

- 每条实体、关系、事件、时间和 AIS 轨迹都必须有证据。
- 证据至少包含页码或段落、字符起止、原文片段和抽取版本。
- 不输出 Markdown 解释，严格返回 JSON Schema 规定的 mentions、relations、events。
- 无法确认的信息保留为空或候选状态，不得猜测国家、舰名、坐标、时间或关系方向。
"""

NO_AGENT_DEFAULT_RULES = """# 无 Agent 平台默认抽取规则

## 1. 适用范围

- 普通文档 TXT、MD、DOCX、PDF 及同类型文档 ZIP 使用内置文档规则。
- 带标注图片及同类型图片 ZIP 使用内置图片适配器。
- 射击公告 CSV、XLSX、XLSM 及同类型表格 ZIP：仅当用户在本次导入中明确选择
  “射击公告”时，才使用内置射击公告适配器。

## 2. 表格类型必须显式选择

- 后端不得自动判断 CSV/Excel 是射击公告还是通用军事表格。
- 未选择表格类型时拒绝提交，不隐式走射击公告。
- 通用军事表格没有内置列映射，必须选择已有映射规则或先生成映射草稿；不得回退到
  射击公告规则。

## 3. 保留的确定性能力

- 普通文档：实体词典、安全正则、关系与事件抽取、时间规范化和证据绑定。
- 射击公告：表头别名、时间展开、区域合并、坐标容差、公告与事件去重。
- 带标注图片：OCR、标注框关联、舰号识别、分类、活动与地点词典、歧义复核。
- 通用军事表格：列映射、实体、事件、关系、跨表关联、表头指纹和行级去重。

## 4. 规则执行与失败策略

- 本次未选择用户规则时，只执行本模式内置规则。
- 本次明确选择用户规则后，失败直接终止，不跨模式或不静默改用默认规则。
- 动态推导规则独立运行，不用于普通报文导入。
"""


@dataclass(frozen=True)
class RuleSelection:
    source: str
    rule_profile_id: str
    version: str
    checksum: str
    name: str
    content: str
    priority: int
    rule_format: str = "natural_language"
    metadata: dict[str, Any] = field(default_factory=dict)
    rule_mode: str = RULE_MODE_AGENT


def normalize_rule_mode(value: str | None, *, default: str = "") -> str:
    normalized = str(value or "").strip().lower().replace("-", "_")
    if normalized in {"", "default"}:
        return default
    if normalized in {"agent", "no_agent"}:
        return normalized
    if normalized in {"noagent", "non_agent", "without_agent"}:
        return RULE_MODE_NO_AGENT
    raise ValueError("规则模式必须是 agent 或 no_agent")


def normalize_table_type(value: str | None, *, allow_empty: bool = True) -> str:
    normalized = str(value or "").strip().lower()
    if not normalized and allow_empty:
        return ""
    if normalized not in VALID_TABLE_TYPES:
        raise ValueError("表格类型必须明确选择 shooting_bulletin 或 spreadsheet_table")
    return normalized


def profile_rule_modes(profile: ExtractionRuleProfile) -> list[str]:
    metadata = dict(profile.metadata_json or {})
    raw_modes = metadata.get("rule_modes")
    modes: list[str] = []
    if isinstance(raw_modes, list):
        for item in raw_modes:
            try:
                normalized = normalize_rule_mode(str(item))
            except ValueError:
                continue
            if normalized not in modes:
                modes.append(normalized)
    explicit = ""
    try:
        explicit = normalize_rule_mode(str(metadata.get("rule_mode") or ""))
    except ValueError:
        explicit = ""
    if explicit and explicit not in modes:
        modes.insert(0, explicit)
    if modes:
        return modes
    rule_format = str(metadata.get("rule_format") or "natural_language")
    if rule_format == ADAPTER_RULE_FORMAT:
        if bool(metadata.get("confirmed_adapter_draft")):
            # Preserve both original entry points until startup migration
            # creates independent mode-specific copies.
            return [RULE_MODE_AGENT, RULE_MODE_NO_AGENT]
        return [RULE_MODE_NO_AGENT]
    if rule_format in {STRUCTURED_RULE_FORMAT, DERIVATION_RULE_FORMAT}:
        return [RULE_MODE_NO_AGENT]
    return [RULE_MODE_AGENT]


def profile_supports_mode(profile: ExtractionRuleProfile, mode: str) -> bool:
    resolved = normalize_rule_mode(mode, default=RULE_MODE_AGENT)
    return resolved in profile_rule_modes(profile)


def profile_content_rule_mode(profile: ExtractionRuleProfile) -> str:
    """Return an explicit mode embedded in a canonical rule document."""

    metadata = dict(profile.metadata_json or {})
    rule_format = str(metadata.get("rule_format") or "natural_language")
    try:
        if rule_format == ADAPTER_RULE_FORMAT:
            document, _ = parse_adapter_rule_document(
                profile.content,
                file_name=profile.file_name,
            )
            return str(document.rule_mode or "")
        if rule_format == STRUCTURED_RULE_FORMAT:
            document, _ = parse_structured_rule_document(
                profile.content,
                file_name=profile.file_name,
            )
            return str(document.rule_mode or "")
    except Exception:
        return ""
    return ""


def profile_primary_rule_mode(profile: ExtractionRuleProfile) -> str:
    content_mode = profile_content_rule_mode(profile)
    if content_mode:
        return content_mode
    metadata = dict(profile.metadata_json or {})
    try:
        explicit = normalize_rule_mode(str(metadata.get("rule_mode") or ""))
    except ValueError:
        explicit = ""
    if explicit:
        return explicit
    modes = profile_rule_modes(profile)
    return modes[0] if modes else RULE_MODE_NO_AGENT


def rule_profile_reference_count(
    db: Session,
    *,
    space_id: str,
    profile_id: str,
) -> int:
    try:
        return int(
            db.scalar(
                select(func.count(ExtractionRun.id)).where(
                    ExtractionRun.space_id == space_id,
                    ExtractionRun.stage_status["rule_profile"]["profile_id"]
                    .as_string()
                    == profile_id,
                )
            )
            or 0
        )
    except Exception:
        return 0


def rule_profile_payload(
    profile: ExtractionRuleProfile,
    *,
    referenced_run_count: int = 0,
) -> dict[str, Any]:
    metadata = dict(profile.metadata_json or {})
    modes = profile_rule_modes(profile)
    rule_mode = profile_primary_rule_mode(profile)
    rule_format = str(metadata.get("rule_format") or "natural_language")
    adapter = str(metadata.get("adapter") or "")
    applicable_file_types = metadata.get("applicable_file_types")
    if not isinstance(applicable_file_types, list):
        if rule_format == ADAPTER_RULE_FORMAT:
            applicable_file_types = adapter_applicable_file_types(
                None,
                adapter=adapter,
            )
        elif rule_format == AGENT_RULE_FORMAT:
            category = str(metadata.get("target_category") or "document")
            applicable_file_types = {
                "document": ["txt", "md", "docx", "pdf", "zip"],
                "shooting_bulletin": ["csv", "xlsx", "xlsm", "zip"],
                "annotated_image": [
                    "jpg",
                    "jpeg",
                    "png",
                    "webp",
                    "bmp",
                    "tif",
                    "tiff",
                    "zip",
                ],
                "spreadsheet_table": ["csv", "xlsx", "xlsm", "zip"],
                "derivation": [],
            }.get(category, [])
        elif rule_format == STRUCTURED_RULE_FORMAT:
            applicable_file_types = ["txt", "md", "docx", "pdf", "zip"]
        elif rule_format == "natural_language":
            try:
                target_category = normalize_target_category(
                    str(metadata.get("target_category") or "document")
                )
            except ValueError:
                target_category = "document"
            applicable_file_types = list(CATEGORY_FILE_TYPES[target_category])
        else:
            applicable_file_types = []
    return {
        "id": profile.id,
        "name": profile.name,
        "file_name": profile.file_name,
        "media_type": profile.media_type,
        "checksum": profile.checksum,
        "version": f"user-rule-{profile.id}-v{profile.version}",
        "active": profile.active,
        "priority": profile.priority,
        "created_by": profile.created_by,
        "created_at": profile.created_at.isoformat(),
        "updated_at": profile.updated_at.isoformat(),
        "content": profile.content,
        "rule_format": rule_format,
        "schema_version": str(metadata.get("schema_version") or ""),
        "application_mode": str(metadata.get("application_mode") or ""),
        "rule_mode": rule_mode,
        "rule_modes": modes,
        "table_type": str(metadata.get("table_type") or ""),
        "header_fingerprint": str(metadata.get("header_fingerprint") or ""),
        "adapter": adapter,
        "applicable_file_types": applicable_file_types,
        "builtin": False,
        "preview_supported": rule_format
        in {
            ADAPTER_RULE_FORMAT,
            STRUCTURED_RULE_FORMAT,
            AGENT_RULE_FORMAT,
            "natural_language",
        },
        "referenced_run_count": max(0, int(referenced_run_count or 0)),
        "no_agent_compatible": bool(
            RULE_MODE_NO_AGENT in modes
            or metadata.get("no_agent_compatible")
            or rule_format == STRUCTURED_RULE_FORMAT
        ),
        "agent_compatible": RULE_MODE_AGENT in modes,
        "metadata": metadata,
    }


def default_rule_selection(mode: str = RULE_MODE_AGENT) -> RuleSelection:
    resolved_mode = normalize_rule_mode(mode, default=RULE_MODE_AGENT)
    if resolved_mode == RULE_MODE_NO_AGENT:
        checksum = sha256(NO_AGENT_DEFAULT_RULES.encode("utf-8")).hexdigest()
        return RuleSelection(
            source="default",
            rule_profile_id="",
            version=NO_AGENT_DEFAULT_RULE_VERSION,
            checksum=checksum,
            name="无 Agent 平台默认抽取规则",
            content=NO_AGENT_DEFAULT_RULES,
            priority=0,
            rule_format="no_agent_default",
            metadata={
                "rule_mode": RULE_MODE_NO_AGENT,
                "no_agent_compatible": True,
                "agent_compatible": False,
                "application_mode": "builtin",
                "adapter": "builtin_adapters",
                "applicable_file_types": [
                    "txt",
                    "md",
                    "docx",
                    "pdf",
                    "jpg",
                    "jpeg",
                    "png",
                    "webp",
                    "bmp",
                    "tif",
                    "tiff",
                    "csv",
                    "xlsx",
                    "xlsm",
                    "zip",
                ],
            },
            rule_mode=RULE_MODE_NO_AGENT,
        )
    checksum = sha256(DEFAULT_EXTRACTION_RULES.encode("utf-8")).hexdigest()
    return RuleSelection(
        source="default",
        rule_profile_id="",
        version=AGENT_DEFAULT_RULE_VERSION,
        checksum=checksum,
        name="平台默认抽取方案",
        content=DEFAULT_EXTRACTION_RULES,
        priority=0,
        rule_format="default",
        metadata={
            "no_agent_compatible": False,
            "agent_compatible": True,
            "rule_mode": RULE_MODE_AGENT,
            "application_mode": "builtin",
            "adapter": "document_text",
            "applicable_file_types": ["txt", "md", "docx", "pdf", "zip"],
        },
        rule_mode=RULE_MODE_AGENT,
    )


def create_rule_profile(
    db: Session,
    *,
    space_id: str,
    name: str,
    file_name: str,
    media_type: str,
    content: str,
    created_by: str,
    metadata_json: dict[str, Any] | None = None,
    active: bool = False,
) -> ExtractionRuleProfile:
    normalized = content.replace("\x00", "").strip()
    if not normalized:
        raise ValueError("规则文件没有可用正文")
    if len(normalized) > MAX_RULE_CONTENT_CHARS:
        raise ValueError(f"规则文件最多 {MAX_RULE_CONTENT_CHARS} 个字符")
    checksum = sha256(normalized.encode("utf-8")).hexdigest()
    normalized_metadata = dict(metadata_json or {})
    requested_mode = str(normalized_metadata.get("rule_mode") or "").strip()
    existing = db.scalar(
        select(ExtractionRuleProfile)
        .where(
            ExtractionRuleProfile.space_id == space_id,
            ExtractionRuleProfile.checksum == checksum,
        )
        .limit(1)
    )
    if existing is not None:
        if requested_mode:
            existing_modes = profile_rule_modes(existing)
            if requested_mode in existing_modes:
                return existing
            raise ValueError(
                "相同内容的规则已存在于另一模式；请使用“复制发布到另一模式”生成独立版本"
            )
        return existing
    profile = ExtractionRuleProfile(
        space_id=space_id,
        name=name.strip() or file_name or "用户抽取规则",
        file_name=file_name,
        media_type=media_type,
        checksum=checksum,
        content=normalized,
        version=1,
        active=active,
        priority=0,
        created_by=created_by,
        metadata_json=normalized_metadata,
    )
    db.add(profile)
    db.flush()
    return profile


def delete_rule_profile(
    db: Session,
    *,
    space_id: str,
    profile_id: str,
) -> None:
    profile = db.get(ExtractionRuleProfile, profile_id)
    if profile is None or profile.space_id != space_id:
        raise LookupError("抽取规则方案不存在")
    db.delete(profile)
    db.flush()


def resolve_rule_profile(
    db: Session,
    *,
    space_id: str,
    profile_id: str = "",
    mode: str = "",
) -> RuleSelection:
    requested_mode = normalize_rule_mode(mode) if str(mode or "").strip() else ""
    profile = None
    requested = profile_id.strip()
    if requested:
        profile = db.get(ExtractionRuleProfile, requested)
        if profile is None or profile.space_id != space_id:
            raise LookupError("抽取规则方案不存在")
    if profile is None:
        return default_rule_selection(requested_mode or RULE_MODE_AGENT)
    modes = profile_rule_modes(profile)
    if requested_mode and requested_mode not in modes:
        actual_modes = "、".join(
            "Agent" if item == RULE_MODE_AGENT else "无 Agent" for item in modes
        )
        requested_label = (
            "Agent" if requested_mode == RULE_MODE_AGENT else "无 Agent"
        )
        raise ValueError(
            f"规则“{profile.name}”仅适用于 {actual_modes} 模式，"
            f"不能用于 {requested_label} 模式"
        )
    resolved_mode = requested_mode or (modes[0] if modes else RULE_MODE_NO_AGENT)
    return RuleSelection(
        source="user",
        rule_profile_id=profile.id,
        version=f"user-rule-{profile.id}-v{profile.version}",
        checksum=profile.checksum,
        name=profile.name,
        content=profile.content,
        priority=profile.priority,
        rule_format=str(
            (profile.metadata_json or {}).get("rule_format") or "natural_language"
        ),
        metadata=dict(profile.metadata_json or {}),
        rule_mode=resolved_mode,
    )


def resolve_no_agent_rule_profile(
    db: Session,
    *,
    space_id: str,
    profile_id: str = "",
    table_type: str = "",
) -> RuleSelection:
    resolved_table_type = normalize_table_type(table_type)
    selection = resolve_rule_profile(
        db,
        space_id=space_id,
        profile_id=profile_id,
        mode=RULE_MODE_NO_AGENT,
    )
    if selection.source == "default":
        if resolved_table_type == "spreadsheet_table":
            raise ValueError(
                "通用军事表格没有内置列映射；必须先选择已有映射规则或生成并确认映射草稿"
            )
        if resolved_table_type == "shooting_bulletin":
            metadata = {
                **selection.metadata,
                "adapter": "shooting_bulletin",
                "table_type": "shooting_bulletin",
            }
            return replace(selection, metadata=metadata)
        return selection
    if selection.rule_format == ADAPTER_RULE_FORMAT:
        compiled = compile_adapter_rule(selection.content)
        if resolved_table_type:
            if compiled.adapter != resolved_table_type:
                raise ValueError(
                    f"所选规则适配器为 {compiled.adapter}，"
                    f"与用户选择的表格类型 {resolved_table_type} 不一致"
                )
        return selection
    if selection.rule_format != STRUCTURED_RULE_FORMAT:
        raise ValueError(
            "无 Agent 抽取只能使用结构化 JSON/YAML 规则；"
            "自然语言 Markdown 规则请使用 Agent 抽取。"
        )
    if resolved_table_type:
        raise ValueError("普通文档结构化规则不能用于射击公告或通用军事表格")
    compile_rule_selection(selection)
    return selection


def compile_rule_selection(selection: RuleSelection) -> StructuredRulePack | None:
    if selection.source == "default":
        return None
    if selection.rule_format == DERIVATION_RULE_FORMAT:
        raise ValueError("动态推导规则不能用于报文抽取，请在推导状态任务中使用")
    if selection.rule_format == AGENT_RULE_FORMAT:
        try:
            compiled_agent = compile_agent_rule(selection.content)
        except AgentRuleError as error:
            raise ValueError(f"Agent 规则不可执行：{error}") from error
        if compiled_agent.checksum != selection.checksum:
            raise ValueError("Agent 规则校验值不一致，拒绝执行")
        return None
    if selection.rule_format == ADAPTER_RULE_FORMAT:
        try:
            compiled = compile_adapter_rule(selection.content)
        except AdapterRuleError as error:
            raise ValueError(f"适配器规则不可执行：{error}") from error
        if compiled.checksum != selection.checksum:
            raise ValueError("适配器规则校验值不一致，拒绝执行")
        if compiled.application_mode != str(
            selection.metadata.get("application_mode") or compiled.application_mode
        ):
            raise ValueError("适配器规则的执行模式与上传记录不一致")
        return compiled.structured_pack
    if selection.rule_format != STRUCTURED_RULE_FORMAT:
        return None
    try:
        pack = compile_structured_rule(selection.content)
    except StructuredRuleError as error:
        raise ValueError(f"用户结构化规则不可执行：{error}") from error
    if pack.checksum != selection.checksum:
        raise ValueError("用户结构化规则校验值不一致，拒绝执行")
    if pack.application_mode != str(
        selection.metadata.get("application_mode") or pack.application_mode
    ):
        raise ValueError("用户结构化规则的执行模式与上传记录不一致")
    return pack


def rule_selection_prompt_content(selection: RuleSelection) -> str:
    if selection.source == "user" and selection.rule_format == AGENT_RULE_FORMAT:
        compiled = compile_agent_rule(selection.content)
        if compiled.checksum != selection.checksum:
            raise ValueError("Agent 规则校验值不一致，拒绝执行")
        return compiled.prompt_content
    return selection.content


def compile_rule_execution_plan(selection: RuleSelection) -> RuleExecutionPlan:
    """Compile all compatible rule formats into one internal execution plan."""

    if selection.source == "default":
        return default_execution_plan(
            version=selection.version,
            checksum=selection.checksum,
            rule_mode=selection.rule_mode,
        )
    if selection.rule_format == DERIVATION_RULE_FORMAT:
        return derivation_execution_plan(
            version=selection.version,
            profile_id=selection.rule_profile_id,
            checksum=selection.checksum,
            enabled=bool(selection.metadata.get("active", True)),
            rule_mode=selection.rule_mode,
        )
    if selection.rule_format == ADAPTER_RULE_FORMAT:
        try:
            compiled = compile_adapter_rule(
                selection.content,
                file_name=str(selection.metadata.get("file_name") or ""),
            )
        except AdapterRuleError as error:
            raise ValueError(f"适配器规则不可执行：{error}") from error
        if compiled.checksum != selection.checksum:
            raise ValueError("适配器规则校验值不一致，拒绝执行")
        if compiled.application_mode != str(
            selection.metadata.get("application_mode") or compiled.application_mode
        ):
            raise ValueError("适配器规则的执行模式与上传记录不一致")
        return adapter_execution_plan(
            compiled=compiled,
            version=selection.version,
            profile_id=selection.rule_profile_id,
            checksum=selection.checksum,
            rule_mode=selection.rule_mode,
        )
    if selection.rule_format == STRUCTURED_RULE_FORMAT:
        pack = compile_rule_selection(selection)
        if pack is None:
            return default_execution_plan(
                version=selection.version,
                checksum=selection.checksum,
                rule_mode=selection.rule_mode,
            )
        return structured_execution_plan(
            pack=pack,
            version=selection.version,
            profile_id=selection.rule_profile_id,
            checksum=selection.checksum,
            rule_mode=selection.rule_mode,
        )
    if selection.rule_format == AGENT_RULE_FORMAT:
        compile_rule_selection(selection)
    return natural_language_execution_plan(
        version=selection.version,
        profile_id=selection.rule_profile_id,
        checksum=selection.checksum,
        rule_mode=selection.rule_mode,
    )


def execution_plan_for_metadata(
    db: Session,
    *,
    space_id: str,
    rule_metadata: dict[str, Any],
) -> RuleExecutionPlan:
    """Build a plan from the immutable snapshot stored on an extraction run."""

    source = str(rule_metadata.get("source") or "default")
    metadata_mode = ""
    try:
        metadata_mode = normalize_rule_mode(
            str(rule_metadata.get("rule_mode") or "")
        )
    except ValueError:
        metadata_mode = ""
    if source != "user":
        resolved_mode = metadata_mode or (
            RULE_MODE_NO_AGENT
            if str(rule_metadata.get("version") or "")
            == NO_AGENT_DEFAULT_RULE_VERSION
            else RULE_MODE_AGENT
        )
        return default_execution_plan(
            version=str(
                rule_metadata.get("version")
                or (
                    NO_AGENT_DEFAULT_RULE_VERSION
                    if resolved_mode == RULE_MODE_NO_AGENT
                    else DEFAULT_RULE_VERSION
                )
            ),
            checksum=str(
                rule_metadata.get("checksum")
                or default_rule_selection(resolved_mode).checksum
            ),
            rule_mode=resolved_mode,
        )
    profile_id = str(rule_metadata.get("profile_id") or "").strip()
    rule_format = str(rule_metadata.get("rule_format") or "").strip()
    if rule_format in {"", "default"} and profile_id:
        profile = db.get(ExtractionRuleProfile, profile_id)
        if profile is not None and profile.space_id == space_id:
            rule_format = str(
                (profile.metadata_json or {}).get("rule_format")
                or "natural_language"
            )
    if rule_format in {"", "default"}:
        rule_format = "natural_language"
    if not metadata_mode:
        metadata_mode = (
            RULE_MODE_NO_AGENT
            if rule_format
            in {
                STRUCTURED_RULE_FORMAT,
                ADAPTER_RULE_FORMAT,
                DERIVATION_RULE_FORMAT,
            }
            else RULE_MODE_AGENT
        )
    version = str(rule_metadata.get("version") or "")
    checksum = str(rule_metadata.get("checksum") or "")
    snapshot_content = str(rule_metadata.get("content") or "")
    if not profile_id and not snapshot_content:
        return natural_language_execution_plan(
            version=version,
            profile_id="",
            checksum=checksum,
            rule_mode=metadata_mode or RULE_MODE_AGENT,
        )
    if rule_format == ADAPTER_RULE_FORMAT:
        snapshot = snapshot_content
        if snapshot:
            compiled = compile_adapter_rule(
                snapshot,
                file_name=str(rule_metadata.get("file_name") or ""),
            )
            if checksum and compiled.checksum != checksum:
                raise ValueError("适配器规则校验值发生变化，拒绝执行")
        else:
            compiled = compile_adapter_rule_metadata(
                db,
                space_id=space_id,
                rule_metadata=rule_metadata,
            )
            if compiled is None:
                raise ValueError("无法加载适配器规则快照")
        return adapter_execution_plan(
            compiled=compiled,
            version=version,
            profile_id=profile_id,
            checksum=compiled.checksum,
            rule_mode=metadata_mode or compiled.metadata.get("rule_mode", RULE_MODE_NO_AGENT),
        )
    snapshot = snapshot_content
    if snapshot:
        selection = RuleSelection(
            source="user",
            rule_profile_id=profile_id,
            version=version,
            checksum=checksum,
            name=str(rule_metadata.get("file_name") or profile_id),
            content=snapshot,
            priority=0,
            rule_format=rule_format or STRUCTURED_RULE_FORMAT,
            metadata=dict(rule_metadata),
            rule_mode=metadata_mode or RULE_MODE_AGENT,
        )
    else:
        selection = resolve_rule_profile(
            db,
            space_id=space_id,
            profile_id=profile_id,
            mode=metadata_mode,
        )
    if version and selection.version != version:
        raise ValueError("运行指定的用户规则版本已不存在或发生变化")
    if checksum and selection.checksum != checksum:
        raise ValueError("运行指定的用户规则校验值已发生变化")
    return compile_rule_execution_plan(selection)


DOCUMENT_SUFFIXES = {".txt", ".md", ".docx", ".pdf"}
IMAGE_SUFFIXES = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".tif", ".tiff"}
TABULAR_SUFFIXES = {".csv", ".xlsx", ".xlsm"}


def validate_rule_selection_for_input(
    selection: RuleSelection,
    *,
    filename: str,
    archive_group: str = "",
    member_suffixes: list[str] | None = None,
    table_type: str = "",
) -> None:
    """Fail fast when an explicitly selected rule is incompatible with an input."""

    if selection.source != "user":
        return
    suffix = Path(filename).suffix.lower()
    member_suffixes = [
        value.lower()
        for value in (member_suffixes or [])
        if str(value).strip()
    ]
    resolved_table_type = normalize_table_type(table_type)
    if selection.rule_format == DERIVATION_RULE_FORMAT:
        raise ValueError("动态推导规则不能用于报文抽取")
    if selection.rule_format == AGENT_RULE_FORMAT:
        try:
            compiled_agent = compile_agent_rule(selection.content)
        except AgentRuleError as error:
            raise ValueError(f"Agent 规则不可执行：{error}") from error
        category = compiled_agent.document.target_category
        if category == "derivation":
            raise ValueError("动态推导规则不能用于普通报文抽取")
        if category == "document":
            compatible = (
                suffix in DOCUMENT_SUFFIXES
                or (suffix == ".zip" and archive_group == "document_group")
            )
            expected = "普通文档或同类型文档 ZIP"
        elif category in {"shooting_bulletin", "spreadsheet_table"}:
            compatible = (
                suffix in TABULAR_SUFFIXES
                or (suffix == ".zip" and archive_group == "tabular_group")
            )
            expected = "CSV、XLSX、XLSM 或同类型表格 ZIP"
            if resolved_table_type and resolved_table_type != category:
                raise ValueError(
                    f"Agent 规则目标类型为 {category}，"
                    f"与用户选择的表格类型 {resolved_table_type} 不一致"
                )
        elif category == "annotated_image":
            compatible = (
                suffix in IMAGE_SUFFIXES
                or (suffix == ".zip" and archive_group == "media_group")
            )
            expected = "带标注图片或同类型图片 ZIP"
        else:
            compatible = False
            expected = "支持的文件类型"
        if not compatible:
            raise ValueError(
                f"Agent 规则仅适用于 {expected}，不适用于当前文件 {filename}"
            )
        return
    if selection.rule_format == STRUCTURED_RULE_FORMAT:
        compatible = (
            suffix in DOCUMENT_SUFFIXES
            or (suffix == ".zip" and archive_group == "document_group")
        )
        if not compatible:
            raise ValueError(
                "普通文档结构化规则仅适用于 TXT、MD、DOCX、PDF "
                "或同类型文档 ZIP"
            )
        return
    if selection.rule_format == "natural_language":
        target_category = normalize_target_category(
            str(selection.metadata.get("target_category") or "document")
        )
        if target_category == "document":
            compatible = (
                suffix in DOCUMENT_SUFFIXES
                or (suffix == ".zip" and archive_group == "document_group")
            )
            expected = "普通文档或同类型文档 ZIP"
        elif target_category in {"shooting_bulletin", "spreadsheet_table"}:
            compatible = (
                suffix in TABULAR_SUFFIXES
                or (suffix == ".zip" and archive_group == "tabular_group")
            )
            expected = "CSV、XLSX、XLSM 或同类型表格 ZIP"
            if resolved_table_type and resolved_table_type != target_category:
                raise ValueError(
                    f"Agent 自然语言规则目标类型为 {target_category}，"
                    f"与用户选择的表格类型 {resolved_table_type} 不一致"
                )
        else:
            compatible = (
                suffix in IMAGE_SUFFIXES
                or (suffix == ".zip" and archive_group == "media_group")
            )
            expected = "带标注图片或同类型图片 ZIP"
        if not compatible:
            raise ValueError(
                f"Agent 自然语言规则仅适用于 {expected}，"
                f"不适用于当前文件 {filename}"
            )
        return
    if selection.rule_format != ADAPTER_RULE_FORMAT:
        return
    compiled = compile_adapter_rule(selection.content)
    adapter = compiled.adapter
    if resolved_table_type and adapter != resolved_table_type:
        raise ValueError(
            f"规则“{selection.name}”的适配器为 {adapter}，"
            f"与用户选择的表格类型 {resolved_table_type} 不一致"
        )
    if adapter == "shooting_bulletin":
        compatible = (
            suffix in TABULAR_SUFFIXES
            or (
                suffix == ".zip"
                and archive_group == "tabular_group"
                and bool(member_suffixes)
                and all(item in TABULAR_SUFFIXES for item in member_suffixes)
            )
        )
        expected = "CSV、XLSX、XLSM 或同类型表格 ZIP"
    elif adapter == "spreadsheet_table":
        allowed = {
            f".{item.lstrip('.').lower()}"
            for item in (
                compiled.document.source.file_types
                if compiled.document.source is not None
                else ["csv", "xlsx", "xlsm"]
            )
        }
        compatible = (
            suffix in allowed
            or (
                suffix == ".zip"
                and archive_group == "tabular_group"
                and bool(member_suffixes)
                and all(item in allowed for item in member_suffixes)
            )
        )
        expected = (
            "、".join(sorted(item.lstrip(".") for item in allowed))
            + " 或同类型表格 ZIP"
        )
    elif adapter == "annotated_image":
        compatible = (
            suffix in IMAGE_SUFFIXES
            or (
                suffix == ".zip"
                and archive_group == "media_group"
                and bool(member_suffixes)
                and all(item in IMAGE_SUFFIXES for item in member_suffixes)
            )
        )
        expected = "带标注图片或同类型图片 ZIP"
    else:
        raise ValueError(f"不支持的适配器规则类型：{adapter}")
    if not compatible:
        raise ValueError(
            f"规则“{selection.name}”的适配器 {adapter} 仅适用于 {expected}，"
            f"不适用于当前文件 {filename}"
        )


def rule_templates_payload(mode: str = "") -> list[dict[str, Any]]:
    resolved_mode = normalize_rule_mode(mode) if str(mode or "").strip() else ""
    return build_rule_templates(resolved_mode)


def rule_template_package(
    category: str,
    *,
    mode: str = RULE_MODE_NO_AGENT,
    rule_format: str = "yaml",
) -> dict[str, Any]:
    return rule_package(category, mode=mode, rule_format=rule_format)


def compile_rule_metadata(
    db: Session,
    *,
    space_id: str,
    rule_metadata: dict[str, Any],
) -> StructuredRulePack | None:
    if str(rule_metadata.get("source") or "") != "user":
        return None
    profile_id = str(rule_metadata.get("profile_id") or "").strip()
    if not profile_id:
        raise ValueError("用户规则运行记录缺少规则方案 ID")
    snapshot_content = str(rule_metadata.get("content") or "")
    if snapshot_content:
        selection = RuleSelection(
            source="user",
            rule_profile_id=profile_id,
            version=str(rule_metadata.get("version") or ""),
            checksum=str(rule_metadata.get("checksum") or ""),
            name=str(rule_metadata.get("file_name") or profile_id),
            content=snapshot_content,
            priority=0,
            rule_format=str(
                rule_metadata.get("rule_format")
                or STRUCTURED_RULE_FORMAT
            ),
            metadata=dict(rule_metadata),
            rule_mode=str(
                rule_metadata.get("rule_mode")
                or (
                    RULE_MODE_NO_AGENT
                    if str(rule_metadata.get("rule_format") or "")
                    in {STRUCTURED_RULE_FORMAT, ADAPTER_RULE_FORMAT}
                    else RULE_MODE_AGENT
                )
            ),
        )
    else:
        selection = resolve_rule_profile(
            db,
            space_id=space_id,
            profile_id=profile_id,
            mode=str(rule_metadata.get("rule_mode") or ""),
        )
    expected_version = str(rule_metadata.get("version") or "")
    expected_checksum = str(rule_metadata.get("checksum") or "")
    if expected_version and selection.version != expected_version:
        raise ValueError("运行指定的用户规则版本已不存在或发生变化")
    if expected_checksum and selection.checksum != expected_checksum:
        raise ValueError("运行指定的用户规则校验值已发生变化")
    return compile_rule_selection(selection)


def _selection_payload(selection: RuleSelection) -> dict[str, Any]:
    return {
        "source": selection.source,
        "rule_profile_id": selection.rule_profile_id,
        "version": selection.version,
        "checksum": selection.checksum,
        "name": selection.name,
        "content": selection.content,
        "rule_format": selection.rule_format,
        "rule_mode": selection.rule_mode,
        "metadata": selection.metadata,
    }


def _mode_specific_copy_content(
    profile: ExtractionRuleProfile,
    *,
    target_mode: str,
) -> tuple[str, dict[str, Any]]:
    metadata = dict(profile.metadata_json or {})
    rule_format = str(metadata.get("rule_format") or "natural_language")
    if rule_format == ADAPTER_RULE_FORMAT:
        document, _ = parse_adapter_rule_document(
            profile.content,
            file_name=profile.file_name,
        )
        document = document.model_copy(update={"rule_mode": target_mode})
        content = json.dumps(
            document.model_dump(mode="json"),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        compiled = compile_adapter_rule(content, file_name=profile.file_name)
        copy_metadata = {
            **compiled.metadata,
            **{
                key: value
                for key, value in metadata.items()
                if key
                in {
                    "confirmed_adapter_draft",
                    "table_type",
                    "header_fingerprint",
                }
            },
            "rule_mode": target_mode,
            "rule_modes": [target_mode],
            "no_agent_compatible": target_mode == RULE_MODE_NO_AGENT,
            "agent_compatible": target_mode == RULE_MODE_AGENT,
            "copied_from_profile_id": profile.id,
            "copied_from_version": f"user-rule-{profile.id}-v{profile.version}",
            "copied_from_checksum": profile.checksum,
        }
        return content, copy_metadata
    if rule_format == STRUCTURED_RULE_FORMAT:
        if target_mode != RULE_MODE_NO_AGENT:
            raise ValueError("普通文档结构化规则只能用于无 Agent 模式")
        document, _ = parse_structured_rule_document(
            profile.content,
            file_name=profile.file_name,
        )
        document = document.model_copy(update={"rule_mode": RULE_MODE_NO_AGENT})
        content = json.dumps(
            document.model_dump(mode="json"),
            ensure_ascii=False,
            indent=2,
            sort_keys=True,
        )
        pack = compile_structured_rule(content, file_name=profile.file_name)
        copy_metadata = {
            **structured_rule_metadata(pack),
            "rule_mode": RULE_MODE_NO_AGENT,
            "rule_modes": [RULE_MODE_NO_AGENT],
            "copied_from_profile_id": profile.id,
            "copied_from_version": f"user-rule-{profile.id}-v{profile.version}",
            "copied_from_checksum": profile.checksum,
        }
        return content, copy_metadata
    if rule_format == DERIVATION_RULE_FORMAT:
        raise ValueError("动态推导规则不参与普通报文双模式复制发布")
    raise ValueError(
        "自然语言或 Agent 指令规则只能用于 Agent 模式；"
        "无 Agent 模式需要使用结构化规则或适配器规则"
    )


def copy_rule_profile(
    db: Session,
    *,
    space_id: str,
    profile_id: str,
    target_mode: str,
    created_by: str,
) -> ExtractionRuleProfile:
    source = db.get(ExtractionRuleProfile, profile_id)
    if source is None or source.space_id != space_id:
        raise LookupError("抽取规则方案不存在")
    resolved_target = normalize_rule_mode(target_mode)
    source_primary_mode = profile_primary_rule_mode(source)
    if resolved_target == source_primary_mode:
        raise ValueError("目标模式与当前规则模式相同，无需复制发布")
    content, metadata = _mode_specific_copy_content(
        source,
        target_mode=resolved_target,
    )
    target_label = "Agent" if resolved_target == RULE_MODE_AGENT else "无 Agent"
    return create_rule_profile(
        db,
        space_id=space_id,
        name=f"{source.name}（{target_label}）",
        file_name=source.file_name,
        media_type=source.media_type,
        content=content,
        created_by=created_by,
        metadata_json=metadata,
        active=False,
    )


def migrate_rule_profile_modes(
    db: Session,
    *,
    space_id: str = "",
) -> int:
    """Make legacy rules explicitly mode-scoped without losing either entry point.

    - Natural-language rules become Agent rules.
    - Structured rules become No-Agent rules.
    - Confirmed adapter rules are copied into independent Agent and No-Agent
      profiles, preserving both existing entry points.
    """

    query = select(ExtractionRuleProfile)
    if space_id:
        query = query.where(ExtractionRuleProfile.space_id == space_id)
    profiles = list(db.scalars(query).all())
    changed = 0
    for profile in profiles:
        metadata = dict(profile.metadata_json or {})
        if metadata.get("rule_mode") or metadata.get("rule_modes"):
            continue
        rule_format = str(metadata.get("rule_format") or "natural_language")
        if rule_format == ADAPTER_RULE_FORMAT and bool(
            metadata.get("confirmed_adapter_draft")
        ):
            original_mode = (
                profile_content_rule_mode(profile) or RULE_MODE_AGENT
            )
            copy_mode = (
                RULE_MODE_NO_AGENT
                if original_mode == RULE_MODE_AGENT
                else RULE_MODE_AGENT
            )
            metadata.update(
                {
                    "rule_mode": original_mode,
                    "rule_modes": [original_mode],
                    "agent_compatible": original_mode == RULE_MODE_AGENT,
                    "no_agent_compatible": original_mode == RULE_MODE_NO_AGENT,
                }
            )
            profile.metadata_json = metadata
            changed += 1
            content, copy_metadata = _mode_specific_copy_content(
                profile,
                target_mode=copy_mode,
            )
            checksum = sha256(content.encode("utf-8")).hexdigest()
            existing = db.scalar(
                select(ExtractionRuleProfile).where(
                    ExtractionRuleProfile.space_id == profile.space_id,
                    ExtractionRuleProfile.checksum == checksum,
                )
            )
            if existing is None:
                db.add(
                    ExtractionRuleProfile(
                        space_id=profile.space_id,
                        name=(
                            f"{profile.name}"
                            f"（{'Agent' if copy_mode == RULE_MODE_AGENT else '无 Agent'}）"
                        ),
                        file_name=profile.file_name,
                        media_type=profile.media_type,
                        checksum=checksum,
                        content=content,
                        version=1,
                        active=False,
                        priority=profile.priority,
                        created_by=profile.created_by,
                        metadata_json=copy_metadata,
                    )
                )
                changed += 1
            continue
        inferred = profile_rule_modes(profile)[0]
        metadata.update(
            {
                "rule_mode": inferred,
                "rule_modes": [inferred],
                "agent_compatible": inferred == RULE_MODE_AGENT,
                "no_agent_compatible": inferred == RULE_MODE_NO_AGENT,
            }
        )
        profile.metadata_json = metadata
        changed += 1
    db.flush()
    return changed


def rule_catalog(
    db: Session,
    *,
    space_id: str,
    mode: str = "",
) -> dict[str, Any]:
    requested_mode = normalize_rule_mode(mode) if str(mode or "").strip() else ""
    profiles = ordered_models(
        db,
        select(ExtractionRuleProfile).where(
            ExtractionRuleProfile.space_id == space_id
        ),
        model=ExtractionRuleProfile,
        order_by=(ExtractionRuleProfile.updated_at.desc(),),
    )
    if requested_mode:
        profiles = [
            item for item in profiles if requested_mode in profile_rule_modes(item)
        ]
    defaults = {
        current_mode: default_rule_selection(current_mode)
        for current_mode in RULE_MODES
    }
    selected_mode = requested_mode or RULE_MODE_AGENT
    default = defaults[selected_mode]
    effective = default
    return {
        "mode": requested_mode,
        "rule_modes": list(RULE_MODES),
        "precedence": ["explicit_user", "mode_default", "builtin_fallback"],
        "templates": rule_templates_payload(requested_mode),
        "defaults": {
            current_mode: _selection_payload(selection)
            for current_mode, selection in defaults.items()
        },
        "effective": _selection_payload(effective),
        "default": _selection_payload(default),
        "user_profiles": [
            rule_profile_payload(
                item,
                referenced_run_count=rule_profile_reference_count(
                    db,
                    space_id=space_id,
                    profile_id=item.id,
                ),
            )
            for item in profiles
        ],
    }
