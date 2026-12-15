from __future__ import annotations

from dataclasses import dataclass, field
from hashlib import sha256
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from .models import ExtractionRuleProfile
from .adapter_rules import (
    ADAPTER_RULE_FORMAT,
    AdapterRuleError,
    compile_adapter_rule,
)
from .derivation import DERIVATION_RULE_FORMAT
from .structured_rules import (
    STRUCTURED_RULE_FORMAT,
    StructuredRuleError,
    StructuredRulePack,
    compile_structured_rule,
)


DEFAULT_RULE_VERSION = "report-graph-default-rules-v5"
MAX_RULE_CONTENT_CHARS = 120_000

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


def rule_profile_payload(profile: ExtractionRuleProfile) -> dict[str, Any]:
    metadata = dict(profile.metadata_json or {})
    rule_format = str(metadata.get("rule_format") or "natural_language")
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
        "no_agent_compatible": bool(
            metadata.get("no_agent_compatible") or rule_format == STRUCTURED_RULE_FORMAT
        ),
        "metadata": metadata,
    }


def default_rule_selection() -> RuleSelection:
    checksum = sha256(DEFAULT_EXTRACTION_RULES.encode("utf-8")).hexdigest()
    return RuleSelection(
        source="default",
        rule_profile_id="",
        version=DEFAULT_RULE_VERSION,
        checksum=checksum,
        name="平台默认抽取方案",
        content=DEFAULT_EXTRACTION_RULES,
        priority=0,
        rule_format="default",
        metadata={"no_agent_compatible": True, "application_mode": "builtin"},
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
    existing = db.scalar(
        select(ExtractionRuleProfile)
        .where(
            ExtractionRuleProfile.space_id == space_id,
            ExtractionRuleProfile.checksum == checksum,
        )
        .limit(1)
    )
    if existing is not None:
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
        metadata_json=metadata_json or {},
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
) -> RuleSelection:
    profile = None
    requested = profile_id.strip()
    if requested:
        profile = db.get(ExtractionRuleProfile, requested)
        if profile is None or profile.space_id != space_id:
            raise LookupError("抽取规则方案不存在")
    if profile is None:
        return default_rule_selection()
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
    )


def resolve_no_agent_rule_profile(
    db: Session,
    *,
    space_id: str,
    profile_id: str = "",
) -> RuleSelection:
    selection = resolve_rule_profile(db, space_id=space_id, profile_id=profile_id)
    if selection.source == "default":
        return selection
    if selection.rule_format == ADAPTER_RULE_FORMAT:
        compile_adapter_rule(selection.content)
        return selection
    if selection.rule_format != STRUCTURED_RULE_FORMAT:
        raise ValueError(
            "无 Agent 抽取只能使用结构化 JSON/YAML 规则；"
            "自然语言 Markdown 规则请使用 Agent 抽取。"
        )
    compile_rule_selection(selection)
    return selection


def compile_rule_selection(selection: RuleSelection) -> StructuredRulePack | None:
    if selection.source == "default":
        return None
    if selection.rule_format == DERIVATION_RULE_FORMAT:
        raise ValueError("动态推导规则不能用于报文抽取，请在推导状态任务中使用")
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
        )
    else:
        selection = resolve_rule_profile(
            db,
            space_id=space_id,
            profile_id=profile_id,
        )
    expected_version = str(rule_metadata.get("version") or "")
    expected_checksum = str(rule_metadata.get("checksum") or "")
    if expected_version and selection.version != expected_version:
        raise ValueError("运行指定的用户规则版本已不存在或发生变化")
    if expected_checksum and selection.checksum != expected_checksum:
        raise ValueError("运行指定的用户规则校验值已发生变化")
    return compile_rule_selection(selection)


def rule_catalog(
    db: Session,
    *,
    space_id: str,
) -> dict[str, Any]:
    profiles = list(
        db.scalars(
            select(ExtractionRuleProfile)
            .where(ExtractionRuleProfile.space_id == space_id)
            .order_by(ExtractionRuleProfile.updated_at.desc())
        ).all()
    )
    default = default_rule_selection()
    effective = resolve_rule_profile(db, space_id=space_id)
    return {
        "precedence": ["explicit_user", "default", "builtin_fallback"],
        "effective": {
            "source": effective.source,
            "rule_profile_id": effective.rule_profile_id,
            "version": effective.version,
            "checksum": effective.checksum,
            "name": effective.name,
            "content": effective.content,
            "rule_format": effective.rule_format,
            "metadata": effective.metadata,
        },
        "default": {
            "source": "default",
            "version": default.version,
            "checksum": default.checksum,
            "name": default.name,
            "content": default.content,
            "rule_format": default.rule_format,
            "metadata": default.metadata,
        },
        "user_profiles": [rule_profile_payload(item) for item in profiles],
    }
