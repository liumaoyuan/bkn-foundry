from __future__ import annotations

from dataclasses import dataclass, field, replace
from hashlib import sha256
import json
import re
from typing import Any, Callable, Protocol

from pydantic import ValidationError

from ..config import TEXT_PREVIEW_MAX_CHARS
from .document import ReportChunkData
from .lexicon import (
    TYPE_CONSTRAINTS,
    LexiconTerm,
    derived_state_spans,
    normalize_term,
    predicate_surfaces,
    surface_forms,
)
from .schemas import CANONICAL_ENTITY_TYPES, ExtractionEnvelope
from .structured_rules import CompiledPattern, StructuredRulePack


@dataclass(frozen=True)
class ExtractionEvidence:
    quote: str
    char_start: int
    char_end: int
    page_number: int | None
    paragraph_number: int | None


@dataclass(frozen=True)
class ExtractionMention:
    mention_id: str
    surface: str
    candidate_type: str
    candidate_types: tuple[str, ...]
    attributes: dict[str, Any]
    evidence: ExtractionEvidence
    confidence: float


@dataclass(frozen=True)
class ExtractionRelation:
    relation_id: str
    subject_mention_id: str
    predicate_raw: str
    object_mention_id: str
    time_expression: str
    modality: str
    source_stance: str
    speaker_mention_id: str | None
    roles: dict[str, str]
    evidence: ExtractionEvidence
    confidence: float
    credibility: float
    certainty: float


@dataclass(frozen=True)
class ExtractionEvent:
    event_id: str
    event_type: str
    title: str
    time_expression: str
    location_mention_id: str | None
    participant_mention_ids: tuple[str, ...]
    relation_ids: tuple[str, ...]
    attributes: dict[str, Any]
    evidence: ExtractionEvidence
    confidence: float


@dataclass(frozen=True)
class ExtractionBundle:
    mentions: list[ExtractionMention] = field(default_factory=list)
    relations: list[ExtractionRelation] = field(default_factory=list)
    events: list[ExtractionEvent] = field(default_factory=list)
    warnings: list[dict[str, Any]] = field(default_factory=list)


class StructuredModelRunner(Protocol):
    def __call__(self, text: str, schema: dict[str, Any]) -> dict[str, Any]: ...


class ExtractionContractError(ValueError):
    pass


GENERIC_ENTITY_SURFACES = {
    "锚地",
    "该锚地",
    "观察区",
    "模拟区",
    "目标群",
    "地区A",
    "地区B",
    "责任区",
    "责任区域",
    "协同单位",
    "协同单位类别",
    "活动区",
    "测试区",
    "训练区",
    "文档说明",
    "测试文档信息",
    "数据字典",
    "入库校验项",
    "使用说明",
    "用于检查系统",
}
GENERIC_ENTITY_MARKERS = (
    "通常围绕",
    "用于检查",
    "更适合按照",
    "字段说明",
    "以下记录用于",
    "负责对",
    "并靠泊",
)
_NON_EQUIPMENT_HAO_SUFFIXES = (
    "信号",
    "型号",
    "编号",
    "序号",
    "呼号",
    "舷号",
    "代号",
    "符号",
    "分号",
    "口号",
    "账号",
    "括号",
)
EXTRACTION_ENTITY_TYPES = (*CANONICAL_ENTITY_TYPES, "Event")
NON_ENTITY_SURFACE_PATTERNS = (
    re.compile(r"(?:MMSI|IMO|呼号)\s*[:：]?\s*[A-Z0-9-]+", re.IGNORECASE),
    re.compile(
        r"(?:19|20)\d{2}\s*[年./-]\s*\d{1,2}\s*[月./-]\s*\d{1,2}"
        r"(?:\s*日)?(?:\s*(?:凌晨|上午|中午|下午|傍晚|晚间|晚上))?"
        r"(?:\s*\d{1,2}:\d{2})?"
    ),
    re.compile(
        r"\d{1,2}\s*月\s*\d{1,2}\s*日?"
        r"(?:\s*(?:凌晨|上午|中午|下午|傍晚|晚间|晚上))?"
        r"(?:\s*\d{1,2}:\d{2})?"
    ),
    re.compile(r"\d{1,2}[:：]\d{2}(?::\d{2})?"),
    re.compile(r"\d+(?:\.\d+)?\s*(?:节|度|海裡|海里|公里/小时|km/h|m/s)", re.I),
    re.compile(r"(?:约)?\d+(?:\.\d+)?\s*(?:小时|钟头|分钟|天|日)"),
)


def _is_generic_entity_surface(
    surface: str,
    candidate_types: set[str] | tuple[str, ...] | list[str],
) -> bool:
    normalized = re.sub(r"\s+", " ", surface or "").strip()
    if not normalized:
        return True
    if normalized in {
        "日期区",
        "港口",
        "阵地",
        "雷达阵地",
        "测试港",
        "测试港区",
    }:
        return True
    if normalized in GENERIC_ENTITY_SURFACES:
        return True
    if "Equipment" in candidate_types and normalized.endswith(
        _NON_EQUIPMENT_HAO_SUFFIXES
    ):
        return True
    if re.fullmatch(
        r"(?:在)?(?:某|该|本|相关|所属)?"
        r"(?:责任区|责任区域|协同单位|活动区|测试区|训练区)",
        normalized,
    ):
        return True
    if any(marker in normalized for marker in GENERIC_ENTITY_MARKERS):
        return True
    if normalized.startswith(
        (
            "完成",
            "确认",
            "为",
            "在",
            "随后",
            "加入",
            "仍属",
            "将",
            "由",
            "并",
            "负责对",
        )
    ):
        return True
    if re.search(
        r"(?:东经|西经|北纬|南纬)\s*\d+(?:\.\d+)?\s*度"
        r"(?:\s*\d+(?:\.\d+)?\s*分)?",
        normalized,
    ):
        return True
    if (
        len(normalized) >= 12
        and re.search(r"(?:19|20)\d{2}\s*[年./-]", normalized)
        and re.search(r"(?:仍属|并|将|由|为|截至|以前)", normalized)
    ):
        return True
    if (
        len(normalized) >= 16
        and sum(
            normalized.count(mark)
            for mark in ("，", ",", "；", ";", "。", "并", "将", "由", "为")
        )
        >= 2
    ):
        return True
    if len(normalized) >= 12 and re.search(
        r"(?:将|由|为|在|并|随后|仍属).+"
        r"(?:舰|艇|阵地|基地|港|仓库|码头|中心|组|队)$",
        normalized,
    ):
        return True
    return bool(
        set(candidate_types).intersection({"Location", "Facility", "Equipment"})
        and re.search(r"(?:通常|用于|关注|按照|适合|检查|包括)", normalized)
    )


def _canonicalize_bundle(
    bundle: ExtractionBundle,
) -> tuple[ExtractionBundle, int]:
    mentions: list[ExtractionMention] = []
    attributes_to_attach: list[ExtractionMention] = []
    dropped = 0
    source_mentions = list(bundle.mentions)
    for mention in bundle.mentions:
        canonical_type = (
            mention.candidate_type
            if mention.candidate_type in EXTRACTION_ENTITY_TYPES
            else next(
                (
                    item
                    for item in mention.candidate_types
                    if item in EXTRACTION_ENTITY_TYPES
                ),
                "",
            )
        )
        surface = mention.surface.strip()
        inferred_type, inferred_types = _infer_entity_type(surface)
        if inferred_type in EXTRACTION_ENTITY_TYPES:
            canonical_type = inferred_type
            mention = replace(
                mention,
                candidate_type=inferred_type,
                candidate_types=tuple(
                    dict.fromkeys(
                        [inferred_type, *inferred_types, *mention.candidate_types]
                    )
                ),
            )
        if (
            not canonical_type
            or not surface
            or len(surface) > 80
            or _is_generic_entity_surface(surface, mention.candidate_types)
            or any(
                pattern.fullmatch(surface) for pattern in NON_ENTITY_SURFACE_PATTERNS
            )
        ):
            dropped += 1
            attributes_to_attach.append(mention)
            continue
        dominated_by_specific = (
            mention.confidence <= 0.8
            and len(surface) <= 8
            and any(
                other is not mention
                and other.candidate_type == canonical_type
                and other.surface.strip().startswith(surface)
                and len(other.surface.strip()) > len(surface)
                for other in source_mentions
            )
        )
        if dominated_by_specific:
            dropped += 1
            attributes_to_attach.append(mention)
            continue
        if canonical_type == mention.candidate_type:
            mentions.append(mention)
            continue
        mentions.append(
            replace(
                mention,
                candidate_type=canonical_type,
                candidate_types=tuple(
                    dict.fromkeys([canonical_type, *mention.candidate_types])
                ),
            )
        )
    mention_by_id = {item.mention_id: item for item in mentions}
    for attribute_mention in attributes_to_attach:
        candidate_owners = list(mention_by_id.values())
        if not candidate_owners:
            break
        owner = min(
            candidate_owners,
            key=lambda item: max(
                0,
                max(
                    item.evidence.char_start,
                    attribute_mention.evidence.char_start,
                )
                - min(
                    item.evidence.char_end,
                    attribute_mention.evidence.char_end,
                ),
            ),
        )
        distance = max(
            0,
            max(owner.evidence.char_start, attribute_mention.evidence.char_start)
            - min(owner.evidence.char_end, attribute_mention.evidence.char_end),
        )
        if distance > 240:
            continue
        surface = attribute_mention.surface.strip()
        attribute_key = _non_entity_attribute_key(surface)
        extracted_attributes = dict(owner.attributes.get("extracted_attributes") or {})
        evidence_values = list(extracted_attributes.get(attribute_key) or [])
        evidence_values.append(
            {
                "value": surface,
                "quote": attribute_mention.evidence.quote,
                "char_start": attribute_mention.evidence.char_start,
                "char_end": attribute_mention.evidence.char_end,
            }
        )
        extracted_attributes[attribute_key] = evidence_values
        mention_by_id[owner.mention_id] = replace(
            owner,
            attributes={
                **owner.attributes,
                "extracted_attributes": extracted_attributes,
            },
        )
    mentions = list(mention_by_id.values())
    mention_ids = {item.mention_id for item in mentions}
    relations = [
        replace(
            item,
            speaker_mention_id=(
                item.speaker_mention_id
                if item.speaker_mention_id in mention_ids
                else None
            ),
        )
        for item in bundle.relations
        if item.subject_mention_id in mention_ids
        and item.object_mention_id in mention_ids
    ]
    relation_ids = {item.relation_id for item in relations}
    events = [
        replace(
            item,
            location_mention_id=(
                item.location_mention_id
                if item.location_mention_id in mention_ids
                else None
            ),
            participant_mention_ids=tuple(
                value for value in item.participant_mention_ids if value in mention_ids
            ),
            relation_ids=tuple(
                value for value in item.relation_ids if value in relation_ids
            ),
        )
        for item in bundle.events
    ]
    return replace(
        bundle,
        mentions=mentions,
        relations=relations,
        events=events,
    ), dropped


def _non_entity_attribute_key(surface: str) -> str:
    if re.fullmatch(
        r"(?:MMSI|IMO|呼号)\s*[:：]?\s*[A-Z0-9-]+",
        surface,
        flags=re.IGNORECASE,
    ):
        return "identifier"
    if re.fullmatch(
        r"\d+(?:\.\d+)?\s*(?:节|海裡|海里|公里/小时|km/h|m/s)",
        surface,
        flags=re.IGNORECASE,
    ):
        return "speed"
    if re.fullmatch(r"\d+(?:\.\d+)?\s*度", surface):
        return "heading"
    if surface in GENERIC_ENTITY_SURFACES:
        return "location_reference"
    if any(pattern.fullmatch(surface) for pattern in NON_ENTITY_SURFACE_PATTERNS[1:6]):
        return "time_reference"
    return "context_note"


def _sentence_span(text: str, start: int, end: int) -> tuple[int, int]:
    left_candidates = [
        text.rfind(mark, 0, start)
        for mark in ("。", "！", "？", "!", "?", "；", ";", "\n")
    ]
    left = max(left_candidates) + 1
    right_candidates = [
        text.find(mark, end) for mark in ("。", "！", "？", "!", "?", "；", ";", "\n")
    ]
    valid = [item for item in right_candidates if item >= 0]
    right = min(valid) if valid else len(text)
    while left < end and text[left].isspace():
        left += 1
    while right > start and text[right - 1].isspace():
        right -= 1
    return left, max(left + 1, right)


def _evidence_for(
    chunk: ReportChunkData,
    text: str,
    start: int,
    end: int,
) -> ExtractionEvidence:
    quote_start, quote_end = _sentence_span(text, start, end)
    return ExtractionEvidence(
        quote=text[quote_start:quote_end],
        char_start=quote_start,
        char_end=quote_end,
        page_number=chunk.page_start,
        paragraph_number=chunk.paragraph_start,
    )


def _repeated_evidence_spans(text: str) -> list[tuple[int, int]]:
    """Return sentence spans that merely repeat text already present earlier."""

    spans: list[tuple[int, int]] = []
    label = re.compile(
        r"(?:原文依据|原文证据|证据原文|evidence)\s*[：:]\s*"
        r"(?P<quote>[^\n]+)",
        re.IGNORECASE,
    )
    for match in label.finditer(text):
        quote = match.group("quote").strip()
        normalized = re.sub(r"[\s，。；,.!?！？:：\"“”'‘’]+", "", quote)
        if len(normalized) < 8:
            continue
        prior = re.sub(
            r"[\s，。；,.!?！？:：\"“”'‘’]+",
            "",
            text[: match.start()],
        )
        if normalized in prior:
            spans.append(match.span("quote"))
    return spans


def _infer_entity_type(surface: str) -> tuple[str, tuple[str, ...]]:
    if re.fullmatch(
        r"[A-Za-z0-9\u4e00-\u9fff-]*(?:型|级)?无人(?:艇|机)"
        r"(?:保障组|保障队)?",
        surface,
    ):
        return "Equipment", ("Equipment",)
    if surface.endswith("观察站") and not any(
        marker in surface
        for marker in ("雷达", "气象", "水文", "岸基", "前沿", "阵地")
    ):
        return "Organization", ("Organization", "Facility")
    patterns = (
        (
            "Person",
            r"(?:[^，。；\s]{2,4})(?:上将|中将|少将|大校|上校|中校|少校|将军|司令|指挥员|部长|局长)$",
        ),
        ("Event", r".*(?:行动|演训|演习|会议|任务|事件|事故|谈判)$"),
        (
            "Facility",
            r".*(?:基地|机场|军港|港口|码头|仓库|站点|阵地|训练港|锚地|观察区|补给点|观察站)$",
        ),
        ("Location", r".*(?:省|市|县|区|海域|岛|港|湾|地区)$"),
        (
            "Equipment",
            r".*(?:舰|艇|航母|飞机|战机|无人机|直升机|战车|雷达|导弹|系统|装备|平台)$",
        ),
        (
            "Organization",
            r".*(?:指挥部|司令部|舰队|支队|大队|中队|分队|部队|保障中心|观察组|保障队|单位|力量|公司|集团|部门|政府|委员会|研究所)$",
        ),
        ("Report", r"《.*》"),
    )
    if surface in {
        "中国",
        "美国",
        "日本",
        "菲律宾",
        "越南",
        "韩国",
        "朝鲜",
        "俄罗斯",
        "澳大利亚",
    }:
        candidates = ["Country"]
    else:
        candidates = [
            entity_type
            for entity_type, pattern in patterns
            if re.fullmatch(pattern, surface)
        ]
    return (candidates[0] if candidates else "Other", tuple(candidates or ["Other"]))


def _entity_patterns(
    text: str,
    occupied: list[tuple[int, int]] | None = None,
) -> list[tuple[int, int, str]]:
    patterns: tuple[tuple[str, str, str | None], ...] = (
        (
            r"(?:中华人民共和国|中国|台湾|美国|日本|菲律宾|越南|韩国|朝鲜|俄罗斯|澳大利亚|地区[一二三四五六七八九十A-Za-z0-9]+)",
            "Country",
            None,
        ),
        (
            r"(?:[\u4e00-\u9fffA-Za-z0-9\-]{2,32}?)(?:指挥部|司令部|舰队|支队|大队|中队|分队|部队|海军|海警|海巡署|空军|陆军|港务中心|协调中心|救援中心|保障中心|保障组|观察组|保障队|单位|力量|公司|集团|委员会|研究所|中心)",
            "Organization",
            None,
        ),
        (
            r"\bTaiwan Navy\b|\bTaiwan Coast Guard\b",
            "Organization",
            None,
        ),
        (
            r"(?:[\u4e00-\u9fffA-Za-z0-9\-]{2,28}?)(?:基地|机场|军港|港口|码头|仓库|阵地|发射场|雷达站|训练港|锚地|观察区|补给点|观察站|(?<![出进离抵靠])港)",
            "Facility",
            None,
        ),
        (
            r"\b[A-Z][A-Za-z]+(?:\s+[A-Z][A-Za-z]+)*\s+(?:Port|Harbor|Base|Airport)\b",
            "Facility",
            None,
        ),
        (
            r"(?:[\u4e00-\u9fffA-Za-z0-9\-]{2,24}?)(?:省|市|县|区|海域|海峡|水道|运河|岛|地区)",
            "Location",
            None,
        ),
        (
            r"\b(?:eastern|western|northern|southern|open)\s+(?:waters|sea)\b",
            "Location",
            None,
        ),
        (
            r"(?:[\u4e00-\u9fffA-Za-z0-9\-]{2,24}?)(?:舰|艇|航母|飞机|战机|无人机|直升机|战车|雷达|导弹|系统|平台)",
            "Equipment",
            None,
        ),
        (
            r"(?:vessel|ship)\s+(?P<name>[A-Z][A-Za-z]+(?:\s+[A-Z][A-Za-z]+)?)",
            "Equipment",
            "name",
        ),
        (
            r"(?:[\u4e00-\u9fffA-Za-z]{1,20}?)(?:[一二三四五六七八九十0-9]+号)",
            "Equipment",
            None,
        ),
        (
            r"(?:[\u4e00-\u9fff]{2,12}号)",
            "Equipment",
            None,
        ),
        (
            r"(?:无人机|战机|飞机|目标群|目标|装备|平台)[：:\s]*(?P<code>[A-Z]{1,8}[-－][A-Z0-9]{1,8})",
            "Equipment",
            "code",
        ),
        (
            r"(?:[\u4e00-\u9fff]{2,4})(?:上将|中将|少将|大校|上校|中校|少校|将军|司令|指挥员|部长|局长)",
            "Person",
            None,
        ),
        (r"《[^》\n]{2,120}》", "Report", None),
    )
    results: list[tuple[int, int, str]] = []
    for pattern, entity_type, group_name in patterns:
        for match in re.finditer(pattern, text):
            match_start, match_end = (
                match.span(group_name) if group_name is not None else match.span()
            )
            cleaned = _clean_entity_span(
                text,
                match_start,
                match_end,
                entity_type,
            )
            if cleaned is not None:
                results.append((cleaned[0], cleaned[1], entity_type))
    return results


_ENTITY_LEADING_ACTIONS = (
    "随后加入",
    "完成",
    "确认",
    "随后",
    "加入",
    "仍属",
    "前往",
    "驶往",
    "驶向",
    "调往",
    "驶离",
    "离开",
    "进入",
    "经过",
    "穿越",
    "位于",
    "出现于",
    "出现在",
    "隶属",
    "所属",
    "派出",
    "部署于",
    "部署到",
    "停泊在",
    "停泊于",
    "驻泊在",
    "驻泊于",
    "下辖",
    "部署",
    "支援",
    "参加",
    "参与",
    "指挥",
    "接收",
    "发送",
    "伴随",
    "否认",
    "计划在",
    "负责对",
    "据称",
    "据",
    "经",
    "与",
    "和",
    "及",
    "并",
    "将",
    "为",
    "在",
    "艇",
    "但",
    "为显式日期",
    "由",
    "向",
    "从",
    "至",
    "到",
)

_ENTITY_ACTION_TYPES = {
    "艇": {"Equipment"},
    "与": {"Equipment"},
    "和": {"Equipment"},
    "及": {"Equipment"},
    "并": {"Equipment"},
    "但": {"Location", "Facility"},
    "据": {"Location"},
    "经": {"Location"},
    "为显式日期": {"Location"},
}

_ENTITY_STOPWORDS = {
    "签发单位",
    "发布单位",
    "接收单位",
    "报送单位",
    "来源单位",
    "派出单位",
    "单位",
    "不对应现实单位",
    "该舰",
    "无人机",
    "伴航无人机",
    "为显式日期区",
    "港口",
    "阵地",
    "雷达阵地",
    "日期区",
}


def _clean_entity_span(
    text: str,
    start: int,
    end: int,
    entity_type: str,
) -> tuple[int, int] | None:
    surface = text[start:end]
    if not surface or surface in _ENTITY_STOPWORDS:
        return None
    if entity_type == "Country":
        return start, end
    cleaned_start = start
    while cleaned_start < end and text[cleaned_start] in "“”\"'‘’":
        cleaned_start += 1
    surface = text[cleaned_start:end]
    if "负责对" in surface:
        return None
    for action in _ENTITY_LEADING_ACTIONS:
        allowed_types = _ENTITY_ACTION_TYPES.get(action)
        if allowed_types is not None and entity_type not in allowed_types:
            continue
        position = surface.rfind(action)
        if position < 0:
            continue
        candidate = surface[position + len(action) :]
        if len(candidate) >= 2:
            cleaned_start = max(cleaned_start, start + position + len(action))
    surface = text[cleaned_start:end]
    for opening_quote in ("“", "‘", '"', "'"):
        position = surface.rfind(opening_quote)
        if position >= 0 and len(surface) - position > 2:
            cleaned_start += position + 1
            surface = text[cleaned_start:end]
    for connector in ("及", "和", "与", "至", "到", "、"):
        position = surface.rfind(connector)
        candidate = surface[position + 1 :]
        if position >= 0 and len(candidate) >= 2:
            cleaned_start += position + 1
            surface = candidate
    cleaned_surface = text[cleaned_start:end]
    if entity_type == "Equipment":
        if cleaned_surface.endswith(_NON_EQUIPMENT_HAO_SUFFIXES):
            return None
        code_surface = re.fullmatch(
            r"([A-Z]{1,8}[-－][A-Z0-9]{1,8})"
            r"(?:无人机|无人艇|战机|飞机|平台|装备)",
            cleaned_surface,
        )
        if code_surface:
            end = cleaned_start + len(code_surface.group(1))
            cleaned_surface = code_surface.group(1)
    if not cleaned_surface or cleaned_surface in _ENTITY_STOPWORDS:
        return None
    return cleaned_start, end


def _dedupe_spans(
    text: str,
    values: list[tuple[int, int, str, float, tuple[str, ...]]],
) -> list[tuple[int, int, str, float, tuple[str, ...]]]:
    values.sort(key=lambda item: (item[0], -(item[1] - item[0]), -item[3]))
    selected: list[tuple[int, int, str, float, tuple[str, ...]]] = []
    occupied: list[tuple[int, int]] = []
    for item in values:
        start, end = item[0], item[1]
        overlapping = [
            selected_item
            for selected_item in selected
            if start < selected_item[1] and end > selected_item[0]
        ]
        if overlapping:
            item_surface = text[start:end]
            nested = all(
                (
                    start >= existing[0]
                    and end <= existing[1]
                    and existing[2] == "Organization"
                    and item[2] == "Equipment"
                    and bool(
                        re.search(
                            r"(?:[0-9]+号|[A-Z][A-Z0-9-]+|型|"
                            r"无人机|无人艇|保障船|战机|飞机)",
                            item_surface,
                        )
                    )
                )
                or (
                    existing[0] >= start
                    and existing[1] <= end
                    and item[2] == "Organization"
                    and existing[2] == "Equipment"
                    and bool(
                        re.search(
                            r"(?:[0-9]+号|[A-Z][A-Z0-9-]+|型|"
                            r"无人机|无人艇|保障船|战机|飞机)",
                            text[existing[0] : existing[1]],
                        )
                    )
                )
                for existing in overlapping
            )
            if not nested:
                continue
        selected.append(item)
        occupied.append((start, end))
    return selected


def _table_cells(line: str) -> list[str]:
    if "|" not in line:
        return []
    return [item.strip() for item in line.strip().strip("|").split("|")]


def _column_index(
    headers: list[str],
    aliases: tuple[str, ...],
) -> int | None:
    normalized = [re.sub(r"[\s()（）度节°]", "", item).upper() for item in headers]
    for alias in aliases:
        needle = re.sub(r"[\s()（）]", "", alias).upper()
        if needle in normalized:
            return normalized.index(needle)
    return None


def _ais_records(text: str) -> list[dict[str, Any]]:
    """Parse a Markdown-like AIS table while retaining exact evidence offsets."""
    lines = list(re.finditer(r"[^\r\n]+", text))
    for index, line_match in enumerate(lines):
        headers = _table_cells(line_match.group(0))
        time_index = _column_index(headers, ("时间", "timestamp", "UTC"))
        name_index = _column_index(headers, ("船名", "舰名", "名称", "vessel"))
        mmsi_index = _column_index(headers, ("MMSI",))
        if time_index is None or name_index is None or mmsi_index is None:
            continue
        latitude_index = _column_index(headers, ("纬度", "lat", "latitude"))
        longitude_index = _column_index(headers, ("经度", "lon", "lng", "longitude"))
        sog_index = _column_index(headers, ("SOG", "航速"))
        cog_index = _column_index(headers, ("COG",))
        heading_index = _column_index(headers, ("航向", "heading"))
        status_index = _column_index(headers, ("状态", "status"))
        records: list[dict[str, Any]] = []
        for row_match in lines[index + 1 :]:
            cells = _table_cells(row_match.group(0))
            if not cells:
                if records:
                    break
                continue
            if all(set(cell) <= {"-", ":", " "} for cell in cells):
                continue
            required_index = max(time_index, name_index, mmsi_index)
            if len(cells) <= required_index:
                if records:
                    break
                continue
            timestamp = cells[time_index]
            ship_name = cells[name_index]
            mmsi = cells[mmsi_index]
            if not re.search(r"\d", timestamp) or not ship_name or not mmsi:
                if records:
                    break
                continue

            def value(position: int | None) -> str:
                if position is None or position >= len(cells):
                    return ""
                return cells[position]

            records.append(
                {
                    "timestamp": timestamp,
                    "ship_name": ship_name,
                    "mmsi": mmsi,
                    "latitude": value(latitude_index),
                    "longitude": value(longitude_index),
                    "sog": value(sog_index),
                    "cog": value(cog_index),
                    "heading": value(heading_index),
                    "status": value(status_index),
                    "raw_line": row_match.group(0).strip(),
                    "char_start": row_match.start(),
                    "char_end": row_match.end(),
                }
            )
        if records:
            return records
    return []


def _identity_attributes(
    text: str,
    start: int,
    end: int,
) -> dict[str, str]:
    context_end = min(len(text), end + 120)
    context = text[end:context_end]
    attributes: dict[str, str] = {}
    patterns = {
        "hull_number": r"舷号\s*[：:]?\s*([A-Za-z0-9][A-Za-z0-9-]{1,32})",
        "mmsi": r"MMSI\s*[：:]?\s*(\d{6,12})",
        "imo": r"IMO\s*[：:]?\s*([A-Za-z0-9-]{4,24})",
        "callsign": r"呼号\s*[：:]?\s*([A-Za-z0-9-]{2,24})",
    }
    for key, pattern in patterns.items():
        match = re.search(pattern, context, flags=re.IGNORECASE)
        if match:
            attributes[key] = match.group(1)
    return attributes


def _modality(text: str) -> str:
    if any(
        token in text
        for token in (
            "否认",
            "没有发生",
            "并未",
            "未实施",
            "不得",
            "不能",
            "不应",
        )
    ):
        return "denied"
    if any(
        token in text
        for token in ("计划", "拟于", "拟将", "将于", "准备", "待", "即将", "预计")
    ):
        return "planned"
    if any(token in text for token in ("可能", "或将", "疑似")):
        return "possible"
    if any(token in text for token in ("据称", "据报道", "转述", "声称")) or re.search(
        r"据[^。；\n]{0,30}(?:称|报道|表示)", text
    ):
        return "reported"
    if any(token in text for token in ("不隶属", "不位于", "未参与")):
        return "negated"
    return "actual"


def _source_stance(text: str, modality: str) -> str:
    if modality == "denied":
        return "denied"
    if "敌方" in text or "对手" in text:
        return "claimed_by_opponent"
    if any(token in text for token in ("历史上", "当年", "此前资料")):
        return "historical_reference"
    if any(token in text for token in ("据称", "报道", "转述", "声称")) or re.search(
        r"据[^。；\n]{0,30}(?:称|报道|表示)", text
    ):
        return "reported_by_other"
    if modality == "actual":
        return "own_assessment"
    return "unconfirmed"


def _relation_modality_text(
    sentence: str,
    predicate_offset: int,
) -> str:
    cut_points = [
        position
        for marker in (
            "，不能",
            "；不能",
            "，不得",
            "；不得",
            "，应归一",
            "，应识别",
            "，应保留",
        )
        if (position := sentence.find(marker, max(0, predicate_offset))) >= 0
    ]
    return sentence[: min(cut_points)] if cut_points else sentence


def _is_instructional_sentence(sentence: str) -> bool:
    return any(
        marker in (sentence or "")
        for marker in (
            "应归一",
            "应识别为",
            "应保留",
            "不得发布",
            "不得解释",
            "不能创建",
            "不得规范化",
            "不表示实际",
        )
    )


def _mention_matches_type(
    mention: ExtractionMention,
    allowed: tuple[str, ...],
) -> bool:
    return not allowed or bool(set(mention.candidate_types).intersection(allowed))


def _choose_relation_pair(
    subject_candidates: list[tuple[int, int, ExtractionMention]],
    object_candidates: list[tuple[int, int, ExtractionMention]],
    source_types: tuple[str, ...],
    target_types: tuple[str, ...],
) -> (
    tuple[
        tuple[int, int, ExtractionMention],
        tuple[int, int, ExtractionMention],
    ]
    | None
):
    for subject in subject_candidates:
        if not _mention_matches_type(subject[2], source_types):
            continue
        for obj in object_candidates:
            if (
                obj[2].mention_id == subject[2].mention_id
                or (
                    obj[2].attributes.get("normalized")
                    == subject[2].attributes.get("normalized")
                )
                or not _mention_matches_type(obj[2], target_types)
            ):
                continue
            return subject, obj
    return None


class RuleBasedExtractor:
    version = "rules-report-extractor-v7"

    def __init__(self, terms: list[LexiconTerm]) -> None:
        self.terms = terms

    def extract(self, chunk: ReportChunkData) -> ExtractionBundle:
        text = chunk.text
        repeated_evidence_spans = _repeated_evidence_spans(text)

        def is_repeated_evidence(start: int, end: int) -> bool:
            return any(
                start < duplicate_end and end > duplicate_start
                for duplicate_start, duplicate_end in repeated_evidence_spans
            )

        ais_records = _ais_records(text)
        ais_by_name: dict[str, list[dict[str, Any]]] = {}
        for record in ais_records:
            ais_by_name.setdefault(str(record["ship_name"]), []).append(record)
        raw_spans: list[tuple[int, int, str, float, tuple[str, ...]]] = []
        lexicon_spans: list[tuple[int, int]] = []
        lexicon_canonical: dict[tuple[int, int], str] = {}
        span_terms: dict[tuple[int, int], list[tuple[str, str, str]]] = {}
        seen_values: set[str] = set()
        for term in self.terms:
            for surface in surface_forms(term):  # type: ignore[arg-type]
                key = f"{term.entity_type}:{surface}"
                if key in seen_values:
                    continue
                seen_values.add(key)
                for match in re.finditer(re.escape(surface), text):
                    if is_repeated_evidence(match.start(), match.end()):
                        continue
                    lexicon_spans.append((match.start(), match.end()))
                    lexicon_canonical[(match.start(), match.end())] = (
                        term.canonical_meaning
                    )
                    span_terms.setdefault(
                        (match.start(), match.end()),
                        [],
                    ).append(
                        (
                            term.canonical_meaning,
                            term.entity_type,
                            term.scope,
                        )
                    )
                    raw_spans.append(
                        (
                            match.start(),
                            match.end(),
                            term.entity_type,
                            0.97,
                            (term.entity_type,),
                        )
                    )
        for start, end, entity_type in _entity_patterns(
            text,
            lexicon_spans,
        ):
            if is_repeated_evidence(start, end):
                continue
            raw_spans.append((start, end, entity_type, 0.78, (entity_type,)))
        selected = _dedupe_spans(text, raw_spans)

        mentions: list[ExtractionMention] = []
        by_span: list[tuple[int, int, ExtractionMention]] = []
        for index, (start, end, entity_type, confidence, types) in enumerate(selected):
            surface = text[start:end]
            normalized = re.sub(r"\s+", "", surface)
            inferred_type, inferred_types = _infer_entity_type(surface)
            if inferred_type in CANONICAL_ENTITY_TYPES:
                entity_type = inferred_type
                types = tuple(dict.fromkeys([*inferred_types, *types]))
            alternatives = span_terms.get((start, end), [])
            conflicting_meanings = {item[0] for item in alternatives}
            conflicting_types = tuple(
                dict.fromkeys([entity_type, *(item[1] for item in alternatives)])
            )
            if len(conflicting_meanings) > 1:
                confidence = min(confidence, 0.74)
            identity_attributes = _identity_attributes(text, start, end)
            matching_ais = ais_by_name.get(surface, [])
            if matching_ais:
                identity_attributes.setdefault(
                    "mmsi",
                    str(matching_ais[0]["mmsi"]),
                )
            mention = ExtractionMention(
                mention_id=f"m{index + 1}",
                surface=surface,
                candidate_type=entity_type,
                candidate_types=conflicting_types,
                attributes={
                    "normalized": normalized,
                    **({"lexicon": True} if confidence >= 0.9 else {}),
                    **(
                        {"canonical_surface": lexicon_canonical[(start, end)]}
                        if (start, end) in lexicon_canonical
                        else {}
                    ),
                    **(
                        {
                            "lexicon_alternatives": [
                                {
                                    "meaning": meaning,
                                    "entity_type": alt_type,
                                    "scope": scope,
                                }
                                for meaning, alt_type, scope in alternatives
                            ]
                        }
                        if len(conflicting_meanings) > 1
                        else {}
                    ),
                    **identity_attributes,
                },
                evidence=_evidence_for(chunk, text, start, end),
                confidence=confidence,
            )
            mentions.append(mention)
            by_span.append((start, end, mention))

        known_surfaces = {item.surface for item in mentions}
        for ship_name, records in ais_by_name.items():
            first_record = records[0]
            if ship_name in known_surfaces:
                for mention in mentions:
                    if mention.surface == ship_name:
                        mention.attributes.setdefault(
                            "mmsi",
                            str(first_record["mmsi"]),
                        )
                continue
            line = text[first_record["char_start"] : first_record["char_end"]]
            local_start = line.find(ship_name)
            if local_start < 0:
                continue
            start = first_record["char_start"] + local_start
            end = start + len(ship_name)
            mention = ExtractionMention(
                mention_id=f"m{len(mentions) + 1}",
                surface=ship_name,
                candidate_type="Equipment",
                candidate_types=("Equipment",),
                attributes={
                    "normalized": re.sub(r"\s+", "", ship_name),
                    "mmsi": str(first_record["mmsi"]),
                    "source": "ais_table",
                },
                evidence=_evidence_for(chunk, text, start, end),
                confidence=0.9,
            )
            mentions.append(mention)
            by_span.append((start, end, mention))
            known_surfaces.add(ship_name)

        relations: list[ExtractionRelation] = []
        relation_sentences: list[tuple[int, int, str]] = []
        seen_relations: set[tuple[str, str, str, str, str]] = set()
        predicate_matches: list[tuple[int, int, str, str]] = []
        blocked_spans = derived_state_spans(text)
        for alias, canonical in predicate_surfaces():
            for predicate_match in re.finditer(re.escape(alias), text):
                if any(
                    predicate_match.start() < blocked_end
                    and predicate_match.end() > blocked_start
                    for blocked_start, blocked_end in blocked_spans
                ):
                    continue
                if any(
                    start <= predicate_match.start() and predicate_match.end() <= end
                    for start, end, _mention in by_span
                ):
                    continue
                predicate_matches.append(
                    (
                        predicate_match.start(),
                        predicate_match.end(),
                        alias,
                        canonical,
                    )
                )
        predicate_matches.sort(key=lambda item: (item[0], -(item[1] - item[0])))
        last_relation_by_sentence: dict[
            tuple[int, int],
            ExtractionRelation,
        ] = {}
        for predicate_start, predicate_end, alias, canonical in predicate_matches:
            if is_repeated_evidence(predicate_start, predicate_end):
                continue
            source_types, target_types = TYPE_CONSTRAINTS.get(
                canonical,
                ((), ()),
            )
            sentence_start, sentence_end = _sentence_span(
                text,
                predicate_start,
                predicate_end,
            )
            sentence = text[sentence_start:sentence_end]
            candidates = [
                item
                for item in by_span
                if item[0] >= sentence_start and item[1] <= sentence_end
            ]
            left = [item for item in candidates if item[1] <= predicate_start]
            right = [item for item in candidates if item[0] >= predicate_end]
            passive_index = text.rfind(
                "由",
                sentence_start,
                predicate_start,
            )
            passive_bridge = (
                text[passive_index + 1 : predicate_start] if passive_index >= 0 else ""
            )
            passive = passive_index >= 0 and not re.search(
                r"[，,；;]|并|且",
                passive_bridge,
            )
            departure_index = text.rfind(
                "从",
                sentence_start,
                predicate_start,
            )
            if canonical == "出发" and departure_index >= 0:
                subject_side = [
                    item for item in candidates if item[1] <= departure_index
                ]
                object_side = [
                    item
                    for item in candidates
                    if item[0] >= departure_index + 1 and item[1] <= predicate_start
                ]
                subject_side.sort(key=lambda item: item[1], reverse=True)
                object_side.sort(key=lambda item: item[0])
                selected_pair = _choose_relation_pair(
                    subject_side,
                    object_side,
                    source_types,
                    target_types,
                )
            elif canonical == "发送识别信号":
                recipient_index = max(
                    (
                        text.rfind(token, sentence_start, predicate_start)
                        for token in ("向", "对", "给")
                    ),
                    default=-1,
                )
                subject_side = [
                    item
                    for item in candidates
                    if item[1] <= recipient_index
                ]
                object_side = [
                    item
                    for item in candidates
                    if item[0] >= recipient_index + 1
                    and item[1] <= predicate_start
                ]
                subject_side.sort(key=lambda item: item[1], reverse=True)
                object_side.sort(key=lambda item: item[0])
                selected_pair = (
                    _choose_relation_pair(
                        subject_side,
                        object_side,
                        source_types,
                        target_types,
                    )
                    if recipient_index >= 0
                    else None
                )
            elif canonical == "会合":
                conjunction = max(
                    (
                        text.rfind(token, sentence_start, predicate_start)
                        for token in ("与", "和", "同", "跟")
                    ),
                    default=-1,
                )
                subject_side = [item for item in candidates if item[1] <= conjunction]
                if not subject_side and conjunction >= 0:
                    paragraph_start = (
                        text.rfind(
                            "\n\n",
                            0,
                            sentence_start,
                        )
                        + 2
                    )
                    prior_equipment = [
                        item
                        for item in by_span
                        if item[0] >= paragraph_start
                        and item[1] <= sentence_start
                        and item[2].candidate_type == "Equipment"
                    ]
                    if prior_equipment:
                        subject_side = [prior_equipment[-1]]
                object_side = [
                    item
                    for item in candidates
                    if item[0] >= conjunction + 1 and item[1] <= predicate_start
                ]
                subject_side.sort(key=lambda item: item[1], reverse=True)
                object_side.sort(key=lambda item: item[0])
                selected_pair = _choose_relation_pair(
                    subject_side,
                    object_side,
                    source_types,
                    target_types,
                )
            elif passive:
                before = [item for item in candidates if item[1] <= passive_index]
                after = [
                    item
                    for item in candidates
                    if item[0] > passive_index and item[1] <= predicate_start
                ]
                if not before or not after:
                    continue
                before.sort(key=lambda item: item[1], reverse=True)
                after.sort(key=lambda item: item[1], reverse=True)
                selected_pair = _choose_relation_pair(
                    after,
                    before,
                    source_types,
                    target_types,
                )
            else:
                if not left or not right:
                    continue
                left.sort(key=lambda item: item[1], reverse=True)
                right.sort(key=lambda item: item[0])
                selected_pair = _choose_relation_pair(
                    left,
                    right,
                    source_types,
                    target_types,
                )
            chain_index = text.rfind(
                "并",
                sentence_start,
                predicate_start,
            )
            previous_relation = last_relation_by_sentence.get(
                (sentence_start, sentence_end)
            )
            if (
                selected_pair is not None
                and chain_index >= 0
                and previous_relation is not None
                and previous_relation.object_mention_id
                != selected_pair[0][2].mention_id
            ):
                previous_object = next(
                    (
                        item
                        for item in by_span
                        if item[2].mention_id == previous_relation.object_mention_id
                    ),
                    None,
                )
                if (
                    previous_object is not None
                    and _mention_matches_type(
                        previous_object[2],
                        source_types,
                    )
                    and _mention_matches_type(
                        selected_pair[1][2],
                        target_types,
                    )
                ):
                    selected_pair = (previous_object, selected_pair[1])
            if selected_pair is None:
                continue
            (
                (
                    _subject_start,
                    _subject_end,
                    subject,
                ),
                (
                    _object_start,
                    _object_end,
                    obj,
                ),
            ) = selected_pair
            time_expression = _find_time_text(sentence)
            modality_text = _relation_modality_text(
                sentence,
                predicate_start - sentence_start,
            )
            modality = _modality(modality_text)
            relation_key = (
                str(subject.attributes.get("normalized") or subject.surface),
                canonical,
                str(obj.attributes.get("normalized") or obj.surface),
                time_expression,
                modality,
            )
            if relation_key in seen_relations:
                continue
            seen_relations.add(relation_key)
            stance = _source_stance(modality_text, modality)
            roles = {}
            locations = [
                item[2]
                for item in candidates
                if item[2].candidate_type in {"Location", "Facility"}
                and item[2].mention_id not in {subject.mention_id, obj.mention_id}
            ]
            if locations:
                roles["location"] = locations[0].mention_id
            created_relation = ExtractionRelation(
                relation_id=f"r{len(relations) + 1}",
                subject_mention_id=subject.mention_id,
                predicate_raw=alias,
                object_mention_id=obj.mention_id,
                time_expression=time_expression,
                modality=modality,
                source_stance=stance,
                speaker_mention_id=None,
                roles=roles,
                evidence=_evidence_for(
                    chunk,
                    text,
                    start=sentence_start,
                    end=sentence_end,
                ),
                confidence=min(
                    subject.confidence,
                    obj.confidence,
                    0.98,
                )
                * 0.98,
                credibility=0.55,
                certainty=0.65 if modality == "actual" else 0.45,
            )
            relations.append(created_relation)
            last_relation_by_sentence[(sentence_start, sentence_end)] = created_relation
            relation_sentences.append((sentence_start, sentence_end, sentence))

        events: list[ExtractionEvent] = []
        event_sentences: set[tuple[int, int]] = set()
        for relation, (sentence_start, sentence_end, sentence) in zip(
            relations,
            relation_sentences,
            strict=False,
        ):
            if _is_instructional_sentence(sentence):
                continue
            if (sentence_start, sentence_end) in event_sentences:
                continue
            time_text = _find_time_text(sentence)
            if not time_text and relation.predicate_raw not in {
                "调动",
                "参与",
                "发生于",
                "驻泊",
                "支援",
            }:
                continue
            event_sentences.add((sentence_start, sentence_end))
            subject = next(
                item
                for item in mentions
                if item.mention_id == relation.subject_mention_id
            )
            obj = next(
                item
                for item in mentions
                if item.mention_id == relation.object_mention_id
            )
            sentence_candidates = [
                item[2]
                for item in by_span
                if item[0] >= sentence_start and item[1] <= sentence_end
            ]
            location = next(
                (
                    item
                    for item in sentence_candidates
                    if item.candidate_type in {"Location", "Facility"}
                    and item.mention_id not in {subject.mention_id, obj.mention_id}
                ),
                None,
            )
            events.append(
                ExtractionEvent(
                    event_id=f"e{len(events) + 1}",
                    event_type=relation.predicate_raw,
                    title=_relation_event_title(
                        subject.surface,
                        relation.predicate_raw,
                        obj.surface,
                    ),
                    time_expression=time_text,
                    location_mention_id=location.mention_id if location else None,
                    participant_mention_ids=(subject.mention_id, obj.mention_id),
                    relation_ids=(relation.relation_id,),
                    attributes={
                        "time_expression": time_text,
                        "predicate_raw": relation.predicate_raw,
                        "modality": relation.modality,
                        "source_stance": relation.source_stance,
                    },
                    evidence=_evidence_for(
                        chunk,
                        text,
                        sentence_start,
                        sentence_end,
                    ),
                    confidence=relation.confidence * 0.95,
                )
            )
        event_trigger = re.compile(
            r"演习|演练|演训|出航|抵港|离港|会合|派出|"
            r"会议|事故|行动|任务|谈判|袭击|部署|调动|支援|训练|"
            r"training|exercise|deployment|patrol"
        )
        for sentence_match in re.finditer(r"[^。！？!?；;\n]+", text):
            sentence_start, sentence_end = sentence_match.span()
            sentence = sentence_match.group(0)
            if _is_document_metadata_sentence(
                sentence
            ) or _is_instructional_sentence(sentence):
                continue
            if sentence.lstrip().startswith("|") or sentence.count("|") >= 3:
                continue
            if is_repeated_evidence(sentence_start, sentence_end):
                continue
            if (sentence_start, sentence_end) in event_sentences:
                continue
            if not event_trigger.search(sentence):
                continue
            participants = [
                item
                for item in by_span
                if item[0] >= sentence_start and item[1] <= sentence_end
            ]
            if not participants:
                continue
            location = next(
                (
                    item[2]
                    for item in participants
                    if item[2].candidate_type in {"Location", "Facility"}
                ),
                None,
            )
            modality = _modality(sentence)
            stance = _source_stance(sentence, modality)
            base_confidence = min(
                0.86,
                max(item[2].confidence for item in participants),
            )
            event_type = (
                "演训"
                if any(token in sentence for token in ("演训", "演习", "演练"))
                else "事件"
            )
            events.append(
                ExtractionEvent(
                    event_id=f"e{len(events) + 1}",
                    event_type=event_type,
                    title=_clean_event_title(sentence),
                    time_expression=_find_time_text(sentence),
                    location_mention_id=location.mention_id if location else None,
                    participant_mention_ids=tuple(
                        item[2].mention_id for item in participants[:20]
                    ),
                    relation_ids=(),
                    attributes={
                        "time_expression": _find_time_text(sentence),
                        "trigger": "rule_event",
                        "modality": modality,
                        "source_stance": stance,
                    },
                    evidence=_evidence_for(
                        chunk,
                        text,
                        sentence_start,
                        sentence_end,
                    ),
                    confidence=(
                        base_confidence
                        if modality == "actual"
                        else base_confidence * 0.75
                    ),
                )
            )
        mention_by_surface = {
            item.surface: item
            for item in mentions
            if item.candidate_type == "Equipment"
        }
        for ship_name, records in sorted(ais_by_name.items()):
            participant = mention_by_surface.get(ship_name)
            if participant is None or len(records) < 2:
                continue
            ordered_records = sorted(
                records,
                key=lambda item: (str(item["timestamp"]), item["char_start"]),
            )
            first_record = ordered_records[0]
            last_record = ordered_records[-1]
            patrol = any(
                "巡逻" in str(item["status"]) or "巡航" in str(item["status"])
                for item in ordered_records
            )
            events.append(
                ExtractionEvent(
                    event_id=f"e{len(events) + 1}",
                    event_type="巡逻轨迹" if patrol else "航行轨迹",
                    title=(
                        f"{ship_name} AIS"
                        f"{'巡逻' if patrol else '航行'}轨迹"
                        f"（{len(ordered_records)} 个点）"
                    ),
                    time_expression=(
                        f"{first_record['timestamp']} 至 {last_record['timestamp']}"
                    ),
                    location_mention_id=None,
                    participant_mention_ids=(participant.mention_id,),
                    relation_ids=(),
                    attributes={
                        "trigger": "ais_track",
                        "mmsi": str(first_record["mmsi"]),
                        "point_count": len(ordered_records),
                        "points": [
                            {
                                key: value
                                for key, value in item.items()
                                if key not in {"char_start", "char_end"}
                            }
                            for item in ordered_records
                        ],
                    },
                    evidence=_evidence_for(
                        chunk,
                        text,
                        first_record["char_start"],
                        last_record["char_end"],
                    ),
                    confidence=0.92,
                )
            )
        deduped_events: list[ExtractionEvent] = []
        seen_events: set[tuple[str, tuple[str, ...], str]] = set()
        for event in events:
            key = (
                event.event_type,
                tuple(sorted(event.participant_mention_ids)),
                event.time_expression,
            )
            if key in seen_events:
                continue
            seen_events.add(key)
            deduped_events.append(event)
        return ExtractionBundle(
            mentions=mentions,
            relations=relations,
            events=deduped_events,
        )


def _find_time_text(sentence: str) -> str:
    patterns = (
        r"\b(?:3[01]|[12]\d|0?[1-9])\s+"
        r"(?:January|February|March|April|May|June|July|August|September|October|November|December)"
        r"\s+\d{4}\b",
        r"20\d{2}\s*[年./-]\s*(?:1[0-2]|0?[1-9])\s*[月./-]\s*"
        r"(?:3[01]|[12]\d|0?[1-9])\s*日?"
        r"(?:\s*(?:凌晨|上午|中午|下午|傍晚|晚上|夜间))?"
        r"(?:\s*(?:[01]?\d|2[0-3]):[0-5]\d)?"
        r"(?:\s*(?:至|到|—|-)\s*(?:(?:1[0-2]|0?[1-9])\s*月\s*)?"
        r"(?:3[01]|[12]\d|0?[1-9])\s*日?"
        r"(?:\s*(?:凌晨|上午|中午|下午|傍晚|晚上|夜间))?)?",
        r"(?<!\d)(?:1[0-2]|0?[1-9])[-/.](?:3[01]|[12]\d|0?[1-9])"
        r"(?:\s+(?:[01]?\d|2[0-3]):[0-5]\d)?(?!\d)",
        r"(?<!\d)(?:1[0-2]|0?[1-9])\s*月\s*"
        r"(?:3[01]|[12]\d|0?[1-9])\s*日?"
        r"(?:\s*(?:凌晨|上午|中午|下午|傍晚|晚上|夜间))?"
        r"(?:\s*(?:[01]?\d|2[0-3]):[0-5]\d)?"
        r"(?:\s*(?:至|到|—|-)\s*(?:(?:1[0-2]|0?[1-9])\s*月\s*)?"
        r"(?:3[01]|[12]\d|0?[1-9])\s*日?"
        r"(?:\s*(?:凌晨|上午|中午|下午|傍晚|晚上|夜间))?)?",
        r"(?<!\d)(?:[01]?\d|2[0-3]):[0-5]\d(?!\d)",
        r"(?:大前天|前天|昨天|昨日|今天|今日|当天|明天|明日)"
        r"(?:凌晨|上午|中午|下午|傍晚|晚上|夜间)?",
        r"(?:近日|最近|此前|之前)(?:[^。；\n]{0,30})?",
        r"(?:持续|连续|历时|约)\s*(?:[^。；\n]{0,12}?)"
        r"[一二三四五六七八九十\d]+\s*(?:小时|钟头|分钟|天|日|周|月)",
        r"(?:凌晨|上午|中午|下午|傍晚|晚上|夜间)",
    )
    for pattern in patterns:
        match = re.search(pattern, sentence)
        if match:
            return match.group(0).strip()
    return ""


def _is_document_metadata_sentence(sentence: str) -> bool:
    text = re.sub(r"\s+", " ", sentence or "").strip()
    if not text:
        return True
    metadata_labels = len(
        re.findall(
            r"(?:签发|发布|报送|接收)(?:单位|机关|时间|日期)"
            r"|(?:密级|数据性质|文档编号|文件编号)\s*[：:]",
            text,
        )
    )
    if metadata_labels >= 2:
        return True
    return bool(
        len(text) <= 80
        and not re.search(r"[，,。；;：:]", text)
        and re.search(
            r"(?:情况通报|公告|报告|简报|快报)"
            r"(?:[（(][^）)]*[）)])?\s*$",
            text,
        )
    )


def _clean_event_title(sentence: str) -> str:
    sentence = re.sub(r"^\s*[-*•]\s*", "", sentence)
    title = re.sub(
        r"[（(][^）)]*(?:MMSI|IMO|舷号|呼号)[^）)]*[）)]",
        "",
        sentence,
        flags=re.IGNORECASE,
    )
    title = re.sub(
        r"(?:东经|西经|北纬|南纬)\s*\d+(?:\.\d+)?\s*度"
        r"(?:\s*\d+(?:\.\d+)?\s*分)?(?:附近)?",
        "",
        title,
    )
    title = re.sub(
        r"^\s*(?:(?:19|20)\d{2}\s*[年./-]\s*\d{1,2}\s*[月./-]\s*\d{1,2}\s*日?"
        r"(?:\s*(?:凌晨|上午|中午|下午|傍晚|晚上|夜间))?"
        r"(?:\s*(?:[01]?\d|2[0-3]):[0-5]\d)?"
        r"|(?:1[0-2]|0?[1-9])\s*月\s*(?:3[01]|[12]\d|0?[1-9])\s*日?"
        r"(?:\s*(?:[01]?\d|2[0-3]):[0-5]\d)?"
        r"|(?:1[0-2]|0?[1-9])[-/.](?:3[01]|[12]\d|0?[1-9])"
        r"(?:\s+(?:[01]?\d|2[0-3]):[0-5]\d)?)"
        r"\s*[，,；;、:]?\s*",
        "",
        title,
    )
    title = re.sub(
        r"(?:航向|航速|速度|SOG|COG)?\s*\d+(?:\.\d+)?\s*"
        r"(?:节|度|海里|海裡|公里/小时|km/h|m/s)",
        "",
        title,
        flags=re.IGNORECASE,
    )
    title = re.sub(r"[，,；;]\s*[，,；;]+", "，", title)
    title = re.sub(r"\s+", " ", title).strip(" ，,；;")
    return (title or sentence.strip())[:120]


def _relation_event_title(
    subject: str,
    predicate: str,
    obj: str,
) -> str:
    parts = [
        re.sub(r"\s+", " ", value).strip(" ，,；;")
        for value in (subject, predicate, obj)
    ]
    title = "".join(value for value in parts if value)
    return title[:120]


def _is_generic_model_mention(item: dict[str, Any]) -> bool:
    candidate_types = {
        str(value)
        for value in item.get("candidate_types") or [item.get("candidate_type")]
        if str(value)
    }
    return _is_generic_entity_surface(
        str(item.get("surface") or ""),
        candidate_types,
    )


def _repair_model_payload(
    payload: dict[str, Any],
    text: str,
) -> dict[str, Any]:
    """Drop only invalid references and facts before strict validation."""

    def repair_evidence(
        item: dict[str, Any],
        anchor: str,
    ) -> bool:
        evidence = item.get("evidence")
        if not isinstance(evidence, dict):
            return False
        quote = str(evidence.get("quote") or "").strip()
        try:
            expected_start = int(evidence.get("char_start") or 0)
        except (TypeError, ValueError):
            expected_start = 0
        anchor = anchor.strip()
        if quote:
            occurrences = [
                match.start() for match in re.finditer(re.escape(quote), text)
            ]
            if occurrences:
                start = min(occurrences, key=lambda value: abs(value - expected_start))
                if not anchor or anchor in text[start : start + len(quote)]:
                    evidence["char_start"] = start
                    evidence["char_end"] = start + len(quote)
                    return True
        if not anchor:
            return False
        occurrences = [match.start() for match in re.finditer(re.escape(anchor), text)]
        if not occurrences:
            return False
        anchor_start = min(
            occurrences,
            key=lambda value: abs(value - expected_start),
        )
        start, end = _sentence_span(
            text,
            anchor_start,
            anchor_start + len(anchor),
        )
        evidence["quote"] = text[start:end]
        evidence["char_start"] = start
        evidence["char_end"] = end
        return True

    mentions: list[dict[str, Any]] = []
    mention_ids: set[str] = set()
    for item in payload.get("mentions") or []:
        if not isinstance(item, dict):
            continue
        mention_id = str(item.get("mention_id") or "").strip()
        if (
            not mention_id
            or mention_id in mention_ids
            or _is_generic_model_mention(item)
            or not repair_evidence(item, str(item.get("surface") or ""))
        ):
            continue
        mention_ids.add(mention_id)
        mentions.append(item)

    relations: list[dict[str, Any]] = []
    relation_ids: set[str] = set()
    for item in payload.get("relations") or []:
        if not isinstance(item, dict):
            continue
        relation_id = str(item.get("relation_id") or "").strip()
        subject_id = str(item.get("subject_mention_id") or "").strip()
        object_id = str(item.get("object_mention_id") or "").strip()
        roles = item.get("roles") if isinstance(item.get("roles"), dict) else {}
        if (
            not relation_id
            or relation_id in relation_ids
            or subject_id not in mention_ids
            or object_id not in mention_ids
            or not repair_evidence(item, str(item.get("predicate_raw") or ""))
            or (
                subject_id == object_id
                and str(roles.get("self_relation") or "").lower() != "true"
            )
        ):
            continue
        relation_ids.add(relation_id)
        relations.append(item)

    events: list[dict[str, Any]] = []
    for item in payload.get("events") or []:
        if not isinstance(item, dict):
            continue
        event = dict(item)
        location_id = str(event.get("location_mention_id") or "").strip()
        if location_id and location_id not in mention_ids:
            event["location_mention_id"] = None
        event["participant_mention_ids"] = [
            str(value)
            for value in event.get("participant_mention_ids") or []
            if str(value) in mention_ids
        ]
        event["relation_ids"] = [
            str(value)
            for value in event.get("relation_ids") or []
            if str(value) in relation_ids
        ]
        events.append(event)
    return {
        **payload,
        "mentions": mentions,
        "relations": relations,
        "events": events,
    }


class StructuredModelExtractor:
    """Schema-constrained model adapter with deterministic validation and repair."""

    def __init__(
        self,
        runner: StructuredModelRunner,
        *,
        version: str = "structured-report-model-v1",
    ) -> None:
        self.runner = runner
        self.version = version

    def extract(self, chunk: ReportChunkData) -> ExtractionBundle:
        schema = ExtractionEnvelope.model_json_schema()
        payload = self.runner(chunk.text, schema)
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except json.JSONDecodeError as error:
                raise ExtractionContractError("模型输出不是合法 JSON") from error
        if isinstance(payload, dict):
            payload = _repair_model_payload(payload, chunk.text)
        try:
            envelope = ExtractionEnvelope.model_validate(payload)
        except ValidationError as error:
            raise ExtractionContractError(
                f"模型输出不符合抽取 Schema：{error}"
            ) from error
        text = chunk.text
        for mention in envelope.mentions:
            if (
                text[mention.evidence.char_start : mention.evidence.char_end]
                != mention.evidence.quote
            ):
                raise ExtractionContractError(
                    f"mention {mention.mention_id} 的证据跨度与原文不一致"
                )
            if mention.surface not in mention.evidence.quote:
                raise ExtractionContractError(
                    f"mention {mention.mention_id} 的表面形式不在证据中"
                )
        mentions = [
            ExtractionMention(
                mention_id=item.mention_id,
                surface=item.surface,
                candidate_type=item.candidate_type,
                candidate_types=tuple(item.candidate_types or [item.candidate_type]),
                attributes=item.attributes,
                evidence=ExtractionEvidence(
                    quote=item.evidence.quote,
                    char_start=item.evidence.char_start,
                    char_end=item.evidence.char_end,
                    page_number=item.evidence.page_number or chunk.page_start,
                    paragraph_number=item.evidence.paragraph_number
                    or chunk.paragraph_start,
                ),
                confidence=item.confidence,
            )
            for item in envelope.mentions
        ]
        relations = [
            ExtractionRelation(
                relation_id=item.relation_id,
                subject_mention_id=item.subject_mention_id,
                predicate_raw=item.predicate_raw,
                object_mention_id=item.object_mention_id,
                time_expression=str(item.event_time.get("raw_text") or ""),
                modality=item.modality,
                source_stance=item.source_stance,
                speaker_mention_id=item.speaker_mention_id,
                roles=item.roles,
                evidence=ExtractionEvidence(
                    quote=item.evidence.quote,
                    char_start=item.evidence.char_start,
                    char_end=item.evidence.char_end,
                    page_number=item.evidence.page_number or chunk.page_start,
                    paragraph_number=item.evidence.paragraph_number
                    or chunk.paragraph_start,
                ),
                confidence=item.confidence,
                credibility=item.credibility,
                certainty=item.certainty,
            )
            for item in envelope.relations
        ]
        evidence_by_relation = {item.relation_id: item.evidence for item in relations}
        events = [
            ExtractionEvent(
                event_id=item.event_id,
                event_type=item.event_type,
                title=item.title,
                time_expression=item.time_expression,
                location_mention_id=item.location_mention_id,
                participant_mention_ids=tuple(item.participant_mention_ids),
                relation_ids=tuple(item.relation_ids),
                attributes=item.attributes,
                evidence=evidence_by_relation.get(
                    item.relation_ids[0] if item.relation_ids else "",
                    ExtractionEvidence(
                        quote=text[: min(TEXT_PREVIEW_MAX_CHARS, len(text))],
                        char_start=0,
                        char_end=max(
                            1,
                            min(TEXT_PREVIEW_MAX_CHARS, len(text)),
                        ),
                        page_number=chunk.page_start,
                        paragraph_number=chunk.paragraph_start,
                    ),
                ),
                confidence=item.confidence,
            )
            for item in envelope.events
        ]
        return ExtractionBundle(mentions=mentions, relations=relations, events=events)


def extraction_bundle_hash(bundle: ExtractionBundle) -> str:
    canonical = json.dumps(
        {
            "mentions": [item.__dict__ for item in bundle.mentions],
            "relations": [item.__dict__ for item in bundle.relations],
            "events": [item.__dict__ for item in bundle.events],
        },
        ensure_ascii=False,
        sort_keys=True,
        default=str,
    )
    return sha256(canonical.encode("utf-8")).hexdigest()


def combine_model_and_rules(
    rule_bundle: ExtractionBundle,
    model_bundle: ExtractionBundle,
) -> ExtractionBundle:
    """Merge findings without allowing model/rule-local IDs to collide."""
    scoped_model = _scope_bundle_ids(model_bundle, "model:")
    scoped_rules = _scope_bundle_ids(rule_bundle, "rule:")
    mentions: list[ExtractionMention] = []
    mention_id_map: dict[str, str] = {}
    mention_signatures: dict[tuple[Any, ...], str] = {}
    for mention in [*scoped_model.mentions, *scoped_rules.mentions]:
        signature = (
            mention.surface,
            mention.candidate_type,
            mention.evidence.char_start,
            mention.evidence.char_end,
        )
        canonical_id = mention_signatures.get(signature)
        if canonical_id is None:
            canonical_id = mention.mention_id
            mention_signatures[signature] = canonical_id
            mentions.append(mention)
        mention_id_map[mention.mention_id] = canonical_id

    mention_by_id = {item.mention_id: item for item in mentions}
    relations: list[ExtractionRelation] = []
    relation_id_map: dict[str, str] = {}
    relation_signatures: dict[tuple[Any, ...], str] = {}
    for relation in [*scoped_model.relations, *scoped_rules.relations]:
        subject_id = mention_id_map.get(
            relation.subject_mention_id,
            relation.subject_mention_id,
        )
        object_id = mention_id_map.get(
            relation.object_mention_id,
            relation.object_mention_id,
        )
        subject = mention_by_id.get(subject_id)
        obj = mention_by_id.get(object_id)
        if subject is None or obj is None:
            continue
        mapped = replace(
            relation,
            subject_mention_id=subject_id,
            object_mention_id=object_id,
            speaker_mention_id=(
                mention_id_map.get(relation.speaker_mention_id)
                if relation.speaker_mention_id
                else None
            ),
            roles={
                name: mention_id_map.get(value, value)
                for name, value in relation.roles.items()
            },
        )
        signature = (
            subject.attributes.get("normalized", subject.surface),
            subject.candidate_type,
            mapped.predicate_raw,
            obj.attributes.get("normalized", obj.surface),
            obj.candidate_type,
            mapped.evidence.char_start,
            mapped.evidence.char_end,
        )
        canonical_id = relation_signatures.get(signature)
        if canonical_id is None:
            canonical_id = mapped.relation_id
            relation_signatures[signature] = canonical_id
            relations.append(mapped)
        relation_id_map[relation.relation_id] = canonical_id

    events: list[ExtractionEvent] = []
    event_signatures: set[tuple[Any, ...]] = set()
    for event in [*scoped_model.events, *scoped_rules.events]:
        signature = (
            event.event_type,
            event.title,
            event.evidence.char_start,
            event.evidence.char_end,
        )
        if signature in event_signatures:
            continue
        participant_ids = tuple(
            mention_id_map[item]
            for item in event.participant_mention_ids
            if item in mention_id_map
        )
        location_id = (
            mention_id_map.get(event.location_mention_id)
            if event.location_mention_id
            else None
        )
        relation_ids = tuple(
            relation_id_map[item]
            for item in event.relation_ids
            if item in relation_id_map
        )
        events.append(
            replace(
                event,
                participant_mention_ids=participant_ids,
                location_mention_id=location_id,
                relation_ids=relation_ids,
            )
        )
        event_signatures.add(signature)
    return ExtractionBundle(
        mentions=mentions,
        relations=relations,
        events=events,
        warnings=[
            *model_bundle.warnings,
            *rule_bundle.warnings,
        ],
    )


def _scope_bundle_ids(
    bundle: ExtractionBundle,
    prefix: str,
) -> ExtractionBundle:
    mention_ids = {
        item.mention_id: f"{prefix}{item.mention_id}" for item in bundle.mentions
    }
    relation_ids = {
        item.relation_id: f"{prefix}{item.relation_id}" for item in bundle.relations
    }
    return ExtractionBundle(
        mentions=[
            replace(
                item,
                mention_id=mention_ids[item.mention_id],
            )
            for item in bundle.mentions
        ],
        relations=[
            replace(
                item,
                relation_id=relation_ids[item.relation_id],
                subject_mention_id=mention_ids.get(
                    item.subject_mention_id,
                    item.subject_mention_id,
                ),
                object_mention_id=mention_ids.get(
                    item.object_mention_id,
                    item.object_mention_id,
                ),
                speaker_mention_id=(
                    mention_ids.get(item.speaker_mention_id)
                    if item.speaker_mention_id
                    else None
                ),
                roles={
                    name: mention_ids.get(value, value)
                    for name, value in item.roles.items()
                },
            )
            for item in bundle.relations
        ],
        events=[
            replace(
                item,
                event_id=f"{prefix}{item.event_id}",
                location_mention_id=(
                    mention_ids.get(item.location_mention_id)
                    if item.location_mention_id
                    else None
                ),
                participant_mention_ids=tuple(
                    mention_ids.get(value, value)
                    for value in item.participant_mention_ids
                ),
                relation_ids=tuple(
                    relation_ids.get(value, value) for value in item.relation_ids
                ),
            )
            for item in bundle.events
        ],
        warnings=list(bundle.warnings),
    )


def _pattern_matches(
    text: str,
    pattern: CompiledPattern,
    *,
    ignore_case: bool = False,
) -> list[re.Match[str]]:
    flags = pattern.regex.flags | (re.IGNORECASE if ignore_case else 0)
    if flags == pattern.regex.flags:
        return list(pattern.regex.finditer(text))
    return list(re.compile(pattern.regex.pattern, flags).finditer(text))


def _custom_evidence_span(
    text: str,
    start: int,
    end: int,
) -> tuple[int, int]:
    return _sentence_span(text, start, max(start + 1, end))


def _custom_mention_id(
    *,
    rule_id: str,
    entity_type: str,
    surface: str,
    start: int,
    end: int,
) -> str:
    digest = sha256(
        f"{rule_id}:{entity_type}:{surface}:{start}:{end}".encode("utf-8")
    ).hexdigest()[:14]
    return f"custom-m-{digest}"


def _custom_relation_id(
    *,
    rule_id: str,
    subject_id: str,
    object_id: str,
    start: int,
    end: int,
) -> str:
    digest = sha256(
        f"{rule_id}:{subject_id}:{object_id}:{start}:{end}".encode("utf-8")
    ).hexdigest()[:14]
    return f"custom-r-{digest}"


def _custom_event_id(
    *,
    rule_id: str,
    event_type: str,
    start: int,
    end: int,
) -> str:
    digest = sha256(
        f"{rule_id}:{event_type}:{start}:{end}".encode("utf-8")
    ).hexdigest()[:14]
    return f"custom-e-{digest}"


def apply_structured_rule_pack(
    base_bundle: ExtractionBundle,
    chunk: ReportChunkData,
    pack: StructuredRulePack,
    *,
    preserve_base: bool = False,
) -> ExtractionBundle:
    """Apply a validated deterministic user rule pack to one parsed chunk."""

    text = chunk.text
    replace_base = pack.application_mode == "replace" and not preserve_base
    mentions = [] if replace_base else list(base_bundle.mentions)
    relations = [] if replace_base else list(base_bundle.relations)
    events = [] if replace_base else list(base_bundle.events)
    warnings = list(base_bundle.warnings)
    seen_mentions = {
        (
            item.surface,
            item.candidate_type,
            item.evidence.char_start,
            item.evidence.char_end,
        )
        for item in mentions
    }

    def excluded(start: int, end: int, patterns: tuple[CompiledPattern, ...]) -> bool:
        quote_start, quote_end = _custom_evidence_span(text, start, end)
        quote = text[quote_start:quote_end]
        candidates = (*pack.exclusion_patterns, *patterns)
        return any(pattern.regex.search(quote) is not None for pattern in candidates)

    for rule in pack.entity_rules:
        term_matches: list[tuple[int, int, str]] = []
        for term in rule.terms:
            flags = 0 if rule.case_sensitive else re.IGNORECASE
            for match in re.finditer(re.escape(term), text, flags=flags):
                term_matches.append((match.start(), match.end(), match.group(0)))
        for pattern in rule.patterns:
            for match in _pattern_matches(
                text,
                pattern,
                ignore_case=not rule.case_sensitive,
            ):
                group_name = "value" if "value" in match.re.groupindex else None
                start, end = (
                    match.span(group_name) if group_name is not None else match.span()
                )
                term_matches.append((start, end, text[start:end]))
        for start, end, surface in sorted(set(term_matches)):
            cleaned = surface.strip()
            if not cleaned or excluded(start, end, rule.exclusions):
                continue
            signature = (
                cleaned,
                rule.entity_type,
                *_custom_evidence_span(text, start, end),
            )
            if signature in seen_mentions:
                continue
            canonical = rule.canonical.replace("{value}", cleaned)
            mentions.append(
                ExtractionMention(
                    mention_id=_custom_mention_id(
                        rule_id=rule.id,
                        entity_type=rule.entity_type,
                        surface=cleaned,
                        start=start,
                        end=end,
                    ),
                    surface=cleaned,
                    candidate_type=rule.entity_type,
                    candidate_types=(rule.entity_type,),
                    attributes={
                        "canonical": canonical,
                        "normalized": normalize_term(canonical),
                        "rule_id": rule.id,
                        "rule_source": "user_structured",
                    },
                    evidence=_evidence_for(chunk, text, start, end),
                    confidence=rule.confidence,
                )
            )
            seen_mentions.add(signature)

    mention_pool = list(mentions)

    def resolve_mentioned_span(
        *,
        start: int,
        end: int,
        allowed_types: tuple[str, ...],
        rule_id: str,
        confidence: float,
    ) -> ExtractionMention | None:
        surface = text[start:end].strip()
        if not surface:
            return None
        evidence_start, evidence_end = _custom_evidence_span(text, start, end)
        candidates = [
            item
            for item in mention_pool
            if (not allowed_types or item.candidate_type in allowed_types)
            and item.evidence.char_start <= evidence_start
            and item.evidence.char_end >= evidence_end
            and (
                item.surface == surface
                or item.surface in surface
                or surface in item.surface
            )
        ]
        if candidates:
            return max(candidates, key=lambda item: len(item.surface))
        fallback_type = next(
            (item for item in allowed_types if item in CANONICAL_ENTITY_TYPES),
            "",
        )
        if not fallback_type:
            return None
        mention = ExtractionMention(
            mention_id=_custom_mention_id(
                rule_id=rule_id,
                entity_type=fallback_type,
                surface=surface,
                start=start,
                end=end,
            ),
            surface=surface,
            candidate_type=fallback_type,
            candidate_types=(fallback_type,),
            attributes={
                "canonical": surface,
                "normalized": normalize_term(surface),
                "rule_id": rule_id,
                "rule_source": "user_structured",
            },
            evidence=_evidence_for(chunk, text, start, end),
            confidence=confidence,
        )
        mention_pool.append(mention)
        return mention

    seen_relations = {
        (
            item.subject_mention_id,
            item.predicate_raw,
            item.object_mention_id,
            item.evidence.char_start,
            item.evidence.char_end,
        )
        for item in relations
    }
    for rule in pack.relation_rules:
        for pattern in rule.patterns:
            for match in _pattern_matches(text, pattern):
                if excluded(*match.span(), ()):
                    continue
                try:
                    subject_start, subject_end = match.span("subject")
                    object_start, object_end = match.span("object")
                except IndexError:
                    continue
                subject = resolve_mentioned_span(
                    start=subject_start,
                    end=subject_end,
                    allowed_types=rule.subject_types,
                    rule_id=rule.id,
                    confidence=rule.confidence,
                )
                obj = resolve_mentioned_span(
                    start=object_start,
                    end=object_end,
                    allowed_types=rule.object_types,
                    rule_id=rule.id,
                    confidence=rule.confidence,
                )
                if (
                    subject is None
                    or obj is None
                    or subject.mention_id == obj.mention_id
                ):
                    continue
                evidence = _evidence_for(chunk, text, *match.span())
                signature = (
                    subject.mention_id,
                    rule.predicate,
                    obj.mention_id,
                    evidence.char_start,
                    evidence.char_end,
                )
                if signature in seen_relations:
                    continue
                relations.append(
                    ExtractionRelation(
                        relation_id=_custom_relation_id(
                            rule_id=rule.id,
                            subject_id=subject.mention_id,
                            object_id=obj.mention_id,
                            start=match.start(),
                            end=match.end(),
                        ),
                        subject_mention_id=subject.mention_id,
                        predicate_raw=rule.predicate,
                        object_mention_id=obj.mention_id,
                        time_expression=_find_time_text(evidence.quote),
                        modality=rule.modality,
                        source_stance=rule.source_stance,
                        speaker_mention_id=None,
                        roles={},
                        evidence=evidence,
                        confidence=rule.confidence,
                        credibility=rule.confidence,
                        certainty=rule.confidence,
                    )
                )
                seen_relations.add(signature)

    seen_events = {
        (
            item.event_type,
            item.evidence.char_start,
            item.evidence.char_end,
        )
        for item in events
    }
    for rule in pack.event_rules:
        trigger_matches: list[tuple[int, int]] = []
        for trigger in rule.triggers:
            for match in re.finditer(re.escape(trigger), text, flags=re.IGNORECASE):
                trigger_matches.append(match.span())
        for pattern in rule.patterns:
            for match in _pattern_matches(text, pattern):
                trigger_matches.append(match.span())
        for start, end in sorted(set(trigger_matches)):
            evidence = _evidence_for(chunk, text, start, end)
            if excluded(start, end, ()):
                continue
            signature = (
                rule.event_type,
                evidence.char_start,
                evidence.char_end,
            )
            if signature in seen_events:
                continue
            participants = [
                item
                for item in mention_pool
                if item.evidence.char_start <= evidence.char_start
                and item.evidence.char_end >= evidence.char_end
                and (
                    not rule.participant_types
                    or item.candidate_type in rule.participant_types
                )
            ]
            location = next(
                (
                    item
                    for item in mention_pool
                    if item.evidence.char_start <= evidence.char_start
                    and item.evidence.char_end >= evidence.char_end
                    and item.candidate_type in rule.location_types
                ),
                None,
            )
            relation_ids = tuple(
                item.relation_id
                for item in relations
                if item.evidence.char_start >= evidence.char_start
                and item.evidence.char_end <= evidence.char_end
            )
            events.append(
                ExtractionEvent(
                    event_id=_custom_event_id(
                        rule_id=rule.id,
                        event_type=rule.event_type,
                        start=start,
                        end=end,
                    ),
                    event_type=rule.event_type,
                    title=rule.event_type,
                    time_expression=_find_time_text(evidence.quote),
                    location_mention_id=(
                        location.mention_id if location is not None else None
                    ),
                    participant_mention_ids=tuple(
                        dict.fromkeys(item.mention_id for item in participants)
                    ),
                    relation_ids=relation_ids,
                    attributes={
                        "rule_id": rule.id,
                        "rule_source": "user_structured",
                        "trigger": text[start:end],
                    },
                    evidence=evidence,
                    confidence=rule.confidence,
                )
            )
            seen_events.add(signature)

    if pack.application_mode == "replace":
        warnings.append(
            {
                "code": "user_structured_rules_replaced_builtin",
                "message": "本次无 Agent 抽取使用用户结构化规则，未执行平台内置业务抽取规则。",
            }
        )
    return ExtractionBundle(
        mentions=mention_pool,
        relations=relations,
        events=events,
        warnings=warnings,
    )


def build_rule_extractor(terms: list[LexiconTerm]) -> RuleBasedExtractor:
    return RuleBasedExtractor(terms)


def load_model_runner(
    runner: Callable[[str, dict[str, Any]], dict[str, Any]] | None,
) -> StructuredModelRunner | None:
    return runner
