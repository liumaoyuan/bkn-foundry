from __future__ import annotations

from dataclasses import dataclass

from .document import ReportChunkData
from .extractor import ExtractionBundle
from .temporal import TemporalResult


@dataclass(frozen=True)
class ValidationIssue:
    code: str
    message: str
    severity: str = "error"
    target_id: str = ""


def validate_chunks(chunks: list[ReportChunkData]) -> list[ValidationIssue]:
    issues: list[ValidationIssue] = []
    if not chunks:
        issues.append(
            ValidationIssue("REPORT_EMPTY", "报文没有可抽取文本。")
        )
    for chunk in chunks:
        if chunk.char_end <= chunk.char_start:
            issues.append(
                ValidationIssue(
                    "CHUNK_RANGE_INVALID",
                    "分块字符范围无效。",
                    target_id=str(chunk.chunk_index),
                )
            )
        if not chunk.text.strip():
            issues.append(
                ValidationIssue(
                    "CHUNK_EMPTY",
                    "分块正文为空。",
                    target_id=str(chunk.chunk_index),
                )
            )
    return issues


def validate_bundle(bundle: ExtractionBundle) -> list[ValidationIssue]:
    issues: list[ValidationIssue] = []
    mention_ids = {item.mention_id for item in bundle.mentions}
    if len(mention_ids) != len(bundle.mentions):
        issues.append(
            ValidationIssue("MENTION_ID_DUPLICATE", "实体提及 ID 重复。")
        )
    for mention in bundle.mentions:
        if not mention.evidence.quote:
            issues.append(
                ValidationIssue(
                    "MENTION_EVIDENCE_MISSING",
                    "实体提及缺少原文证据。",
                    target_id=mention.mention_id,
                )
            )
        if mention.evidence.char_end <= mention.evidence.char_start:
            issues.append(
                ValidationIssue(
                    "MENTION_EVIDENCE_INVALID",
                    "实体提及证据跨度无效。",
                    target_id=mention.mention_id,
                )
            )
    relation_ids = {item.relation_id for item in bundle.relations}
    if len(relation_ids) != len(bundle.relations):
        issues.append(
            ValidationIssue("RELATION_ID_DUPLICATE", "关系提及 ID 重复。")
        )
    for relation in bundle.relations:
        if relation.subject_mention_id not in mention_ids:
            issues.append(
                ValidationIssue(
                    "RELATION_SUBJECT_MISSING",
                    "关系主体提及不存在。",
                    target_id=relation.relation_id,
                )
            )
        if relation.object_mention_id not in mention_ids:
            issues.append(
                ValidationIssue(
                    "RELATION_OBJECT_MISSING",
                    "关系客体提及不存在。",
                    target_id=relation.relation_id,
                )
            )
        if (
            relation.subject_mention_id == relation.object_mention_id
            and relation.roles.get("self_relation") != "true"
        ):
            issues.append(
                ValidationIssue(
                    "RELATION_SELF_REFERENCE",
                    "非角色关系不允许主体和客体相同。",
                    target_id=relation.relation_id,
                )
            )
        if not relation.evidence.quote:
            issues.append(
                ValidationIssue(
                    "RELATION_EVIDENCE_MISSING",
                    "关系提及缺少原文证据。",
                    target_id=relation.relation_id,
                )
            )
        if relation.evidence.char_end <= relation.evidence.char_start:
            issues.append(
                ValidationIssue(
                    "RELATION_EVIDENCE_INVALID",
                    "关系提及证据跨度无效。",
                    target_id=relation.relation_id,
                )
            )
        if (
            relation.speaker_mention_id is not None
            and relation.speaker_mention_id not in mention_ids
        ):
            issues.append(
                ValidationIssue(
                    "RELATION_SPEAKER_MISSING",
                    "关系来源说话者提及不存在。",
                    target_id=relation.relation_id,
                )
            )
    for event in bundle.events:
        if any(item not in relation_ids for item in event.relation_ids):
            issues.append(
                ValidationIssue(
                    "EVENT_RELATION_MISSING",
                    "事件引用的关系不存在。",
                    target_id=event.event_id,
                )
            )
        if any(item not in mention_ids for item in event.participant_mention_ids):
            issues.append(
                ValidationIssue(
                    "EVENT_PARTICIPANT_MISSING",
                    "事件参与者提及不存在。",
                    target_id=event.event_id,
                )
            )
        if (
            event.location_mention_id is not None
            and event.location_mention_id not in mention_ids
        ):
            issues.append(
                ValidationIssue(
                    "EVENT_LOCATION_MISSING",
                    "事件地点提及不存在。",
                    target_id=event.event_id,
                )
            )
        if not event.evidence.quote:
            issues.append(
                ValidationIssue(
                    "EVENT_EVIDENCE_MISSING",
                    "事件缺少原文证据。",
                    target_id=event.event_id,
                )
            )
        if event.evidence.char_end <= event.evidence.char_start:
            issues.append(
                ValidationIssue(
                    "EVENT_EVIDENCE_INVALID",
                    "事件证据跨度无效。",
                    target_id=event.event_id,
                )
            )
    return issues


def validate_temporal(result: TemporalResult) -> list[ValidationIssue]:
    issues: list[ValidationIssue] = []
    if (
        result.normalized_start is not None
        and result.normalized_end is not None
        and result.normalized_start > result.normalized_end
    ):
        issues.append(
            ValidationIssue(
                "TIME_RANGE_REVERSED",
                "时间区间起点晚于终点。",
            )
        )
    if result.normalized_start is not None and result.occurred_at is None:
        issues.append(
            ValidationIssue(
                "TIME_OCCURRED_MISSING",
                "时间表达有起点但未生成发生时间。",
            )
        )
    return issues
