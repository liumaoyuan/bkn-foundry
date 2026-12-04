from __future__ import annotations

from dataclasses import dataclass, field
from hashlib import sha256
import json
import re
from typing import Any, Callable, Protocol

from pydantic import ValidationError

from .document import ReportChunkData
from .lexicon import LexiconTerm, predicate_surfaces, surface_forms
from .schemas import ExtractionEnvelope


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
    def __call__(self, text: str, schema: dict[str, Any]) -> dict[str, Any]:
        ...


class ExtractionContractError(ValueError):
    pass


def _sentence_span(text: str, start: int, end: int) -> tuple[int, int]:
    left_candidates = [
        text.rfind(mark, 0, start)
        for mark in ("。", "！", "？", "!", "?", "；", ";", "\n")
    ]
    left = max(left_candidates) + 1
    right_candidates = [
        text.find(mark, end)
        for mark in ("。", "！", "？", "!", "?", "；", ";", "\n")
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


def _infer_entity_type(surface: str) -> tuple[str, tuple[str, ...]]:
    patterns = (
        ("Person", r"(?:[^，。；\s]{2,4})(?:上将|中将|少将|大校|上校|中校|少校|将军|司令|指挥员|部长|局长)$"),
        ("Event", r".*(?:行动|演训|演习|会议|任务|事件|事故|谈判)$"),
        ("Facility", r".*(?:基地|机场|军港|码头|仓库|站点|阵地)$"),
        ("Location", r".*(?:省|市|县|区|海域|岛|港|湾|地区)$"),
        ("Equipment", r".*(?:舰|艇|飞机|战机|战车|雷达|导弹|系统|装备)$"),
        ("Organization", r".*(?:舰队|支队|大队|中队|部队|单位|公司|集团|部门|政府|委员会|研究所)$"),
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
    patterns = (
        (
            r"(?:中华人民共和国|中国|美国|日本|菲律宾|越南|韩国|朝鲜|俄罗斯|澳大利亚)",
            "Country",
        ),
        (r"(?:[\u4e00-\u9fffA-Za-z0-9“”\-]{2,32}?)(?:舰队|支队|大队|中队|部队|单位|公司|集团|委员会|研究所)", "Organization"),
        (r"(?:[\u4e00-\u9fffA-Za-z0-9\-]{2,28}?)(?:基地|机场|军港|港口|码头|仓库|阵地|发射场|雷达站)", "Facility"),
        (r"(?:[\u4e00-\u9fffA-Za-z0-9\-]{2,24}?)(?:省|市|县|区|海域|岛|地区)", "Location"),
        (r"(?:[\u4e00-\u9fffA-Za-z0-9\-]{2,24}?)(?:舰|艇|航母|飞机|战机|无人机|直升机|战车|雷达|导弹|系统|平台)", "Equipment"),
        (r"(?:[\u4e00-\u9fff]{2,4})(?:上将|中将|少将|大校|上校|中校|少校|将军|司令|指挥员|部长|局长)", "Person"),
        (r"《[^》\n]{2,120}》", "Report"),
    )
    results: list[tuple[int, int, str]] = []
    for pattern, entity_type in patterns:
        for match in re.finditer(pattern, text):
            if occupied and any(
                match.start() < end and match.end() > start
                for start, end in occupied
            ):
                continue
            value = match.group(0).strip()
            if value:
                results.append((match.start(), match.end(), entity_type))
    return results


def _dedupe_spans(
    values: list[tuple[int, int, str, float, tuple[str, ...]]],
) -> list[tuple[int, int, str, float, tuple[str, ...]]]:
    values.sort(key=lambda item: (item[0], -(item[1] - item[0]), -item[3]))
    selected: list[tuple[int, int, str, float, tuple[str, ...]]] = []
    occupied: list[tuple[int, int]] = []
    for item in values:
        start, end = item[0], item[1]
        if any(start < used_end and end > used_start for used_start, used_end in occupied):
            continue
        selected.append(item)
        occupied.append((start, end))
    return selected


def _modality(text: str) -> str:
    if any(token in text for token in ("否认", "没有发生", "并未", "未实施")):
        return "denied"
    if any(token in text for token in ("计划", "拟于", "拟将", "将于")):
        return "planned"
    if any(token in text for token in ("可能", "或将", "疑似")):
        return "possible"
    if any(token in text for token in ("据称", "据报道", "转述", "声称")):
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
    if any(token in text for token in ("据称", "报道", "转述", "声称")):
        return "reported_by_other"
    if modality == "actual":
        return "own_assessment"
    return "unconfirmed"


class RuleBasedExtractor:
    version = "rules-report-extractor-v2"

    def __init__(self, terms: list[LexiconTerm]) -> None:
        self.terms = terms

    def extract(self, chunk: ReportChunkData) -> ExtractionBundle:
        text = chunk.text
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
            raw_spans.append((start, end, entity_type, 0.78, (entity_type,)))
        selected = _dedupe_spans(raw_spans)

        mentions: list[ExtractionMention] = []
        by_span: list[tuple[int, int, ExtractionMention]] = []
        for index, (start, end, entity_type, confidence, types) in enumerate(selected):
            surface = text[start:end]
            normalized = re.sub(r"\s+", "", surface)
            alternatives = span_terms.get((start, end), [])
            conflicting_meanings = {
                item[0]
                for item in alternatives
            }
            conflicting_types = tuple(
                dict.fromkeys(
                    [entity_type, *(item[1] for item in alternatives)]
                )
            )
            if len(conflicting_meanings) > 1:
                confidence = min(confidence, 0.74)
            mention = ExtractionMention(
                mention_id=f"m{index + 1}",
                surface=surface,
                candidate_type=entity_type,
                candidate_types=conflicting_types,
                attributes={
                    "normalized": normalized,
                    **({"lexicon": True} if confidence >= 0.9 else {}),
                    **(
                        {
                            "canonical_surface": lexicon_canonical[(start, end)]
                        }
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
                },
                evidence=_evidence_for(chunk, text, start, end),
                confidence=confidence,
            )
            mentions.append(mention)
            by_span.append((start, end, mention))

        relations: list[ExtractionRelation] = []
        relation_sentences: list[tuple[int, int, str]] = []
        for alias, _canonical in predicate_surfaces():
            for predicate_match in re.finditer(re.escape(alias), text):
                sentence_start, sentence_end = _sentence_span(
                    text,
                    predicate_match.start(),
                    predicate_match.end(),
                )
                sentence = text[sentence_start:sentence_end]
                candidates = [
                    item
                    for item in by_span
                    if item[0] >= sentence_start and item[1] <= sentence_end
                ]
                left = [
                    item for item in candidates if item[1] <= predicate_match.start()
                ]
                right = [
                    item for item in candidates if item[0] >= predicate_match.end()
                ]
                passive_index = text.find(
                    "由",
                    sentence_start,
                    predicate_match.start(),
                )
                passive = passive_index >= 0
                if passive:
                    before = [
                        item
                        for item in candidates
                        if item[1] <= passive_index
                    ]
                    after = [
                        item
                        for item in candidates
                        if item[0] > passive_index
                        and item[1] <= predicate_match.start()
                    ]
                    if not before or not after:
                        continue
                    before.sort(key=lambda item: item[1], reverse=True)
                    after.sort(key=lambda item: item[1], reverse=True)
                    object_start, object_end, obj = before[0]
                    subject_start, subject_end, subject = after[0]
                else:
                    if not left or not right:
                        continue
                    left.sort(key=lambda item: item[1], reverse=True)
                    right.sort(key=lambda item: item[0])
                    subject_start, subject_end, subject = left[0]
                    object_start, object_end, obj = right[0]
                predicate_start = predicate_match.start()
                passed = text[object_end : sentence_end]
                modality = _modality(sentence)
                stance = _source_stance(sentence, modality)
                time_expression = _find_time_text(sentence)
                roles = {}
                locations = [
                    item[2]
                    for item in candidates
                    if item[2].candidate_type in {"Location", "Facility"}
                    and item[2].mention_id
                    not in {subject.mention_id, obj.mention_id}
                ]
                if locations:
                    roles["location"] = locations[0].mention_id
                relations.append(
                    ExtractionRelation(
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
                )
                relation_sentences.append((sentence_start, sentence_end, sentence))

        events: list[ExtractionEvent] = []
        event_sentences: set[tuple[int, int]] = set()
        for relation, (sentence_start, sentence_end, sentence) in zip(
            relations,
            relation_sentences,
            strict=False,
        ):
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
                item for item in mentions if item.mention_id == relation.subject_mention_id
            )
            obj = next(
                item for item in mentions if item.mention_id == relation.object_mention_id
            )
            location = next(
                (
                    item
                    for item in mentions
                    if item.candidate_type in {"Location", "Facility"}
                ),
                None,
            )
            events.append(
                ExtractionEvent(
                    event_id=f"e{len(events) + 1}",
                    event_type=relation.predicate_raw,
                    title=sentence[:180],
                    time_expression=time_text,
                    location_mention_id=location.mention_id if location else None,
                    participant_mention_ids=(subject.mention_id, obj.mention_id),
                    relation_ids=(relation.relation_id,),
                    attributes={
                        "time_expression": time_text,
                        "predicate_raw": relation.predicate_raw,
                        "modality": relation.modality,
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
            r"演习|演训|会议|事故|行动|任务|谈判|袭击|部署|调动|支援"
        )
        for sentence_match in re.finditer(r"[^。！？!?；;\n]+", text):
            sentence_start, sentence_end = sentence_match.span()
            sentence = sentence_match.group(0)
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
            events.append(
                ExtractionEvent(
                    event_id=f"e{len(events) + 1}",
                    event_type=(
                        "演训"
                        if "演训" in sentence or "演习" in sentence
                        else "事件"
                    ),
                    title=sentence[:180],
                    time_expression=_find_time_text(sentence),
                    location_mention_id=location.mention_id if location else None,
                    participant_mention_ids=tuple(
                        item[2].mention_id for item in participants[:20]
                    ),
                    relation_ids=(),
                    attributes={
                        "time_expression": _find_time_text(sentence),
                        "trigger": "rule_event",
                    },
                    evidence=_evidence_for(
                        chunk,
                        text,
                        sentence_start,
                        sentence_end,
                    ),
                    confidence=min(
                        0.86,
                        max(item[2].confidence for item in participants),
                    ),
                )
            )
        return ExtractionBundle(mentions=mentions, relations=relations, events=events)


def _find_time_text(sentence: str) -> str:
    patterns = (
        r"20\d{2}\s*[年./-]\s*(?:1[0-2]|0?[1-9])\s*[月./-]\s*"
        r"(?:3[01]|[12]\d|0?[1-9])\s*日?"
        r"(?:\s*(?:至|到|—|-)\s*(?:(?:1[0-2]|0?[1-9])\s*月\s*)?"
        r"(?:3[01]|[12]\d|0?[1-9])\s*日?)?",
        r"(?:大前天|前天|昨天|昨日|今天|今日|当天|明天|明日)"
        r"(?:凌晨|上午|中午|下午|傍晚|晚上|夜间)?",
        r"(?:近日|最近|此前|之前)(?:[^。；\n]{0,30})?",
        r"(?:持续|连续|历时)\s*[一二三四五六七八九十\d]+\s*(?:天|日|周|月)",
        r"(?:凌晨|上午|中午|下午|傍晚|晚上|夜间)",
    )
    for pattern in patterns:
        match = re.search(pattern, sentence)
        if match:
            return match.group(0).strip()
    return ""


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
        try:
            envelope = ExtractionEnvelope.model_validate(payload)
        except ValidationError as error:
            raise ExtractionContractError(f"模型输出不符合抽取 Schema：{error}") from error
        text = chunk.text
        for mention in envelope.mentions:
            if text[mention.evidence.char_start : mention.evidence.char_end] != mention.evidence.quote:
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
        evidence_by_relation = {
            item.relation_id: item.evidence for item in relations
        }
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
                    item.relation_ids[0],
                    ExtractionEvidence(
                        quote=text[: min(4000, len(text))],
                        char_start=0,
                        char_end=max(1, min(4000, len(text))),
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
    """Use model findings while retaining rule evidence as recall fallback."""
    mentions = {item.mention_id: item for item in rule_bundle.mentions}
    mentions.update({item.mention_id: item for item in model_bundle.mentions})
    relations = {item.relation_id: item for item in rule_bundle.relations}
    relations.update({item.relation_id: item for item in model_bundle.relations})
    events = {item.event_id: item for item in rule_bundle.events}
    events.update({item.event_id: item for item in model_bundle.events})
    return ExtractionBundle(
        mentions=list(mentions.values()),
        relations=list(relations.values()),
        events=list(events.values()),
    )


def build_rule_extractor(terms: list[LexiconTerm]) -> RuleBasedExtractor:
    return RuleBasedExtractor(terms)


def load_model_runner(
    runner: Callable[[str, dict[str, Any]], dict[str, Any]] | None,
) -> StructuredModelRunner | None:
    return runner
