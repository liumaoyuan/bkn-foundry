from __future__ import annotations

from hashlib import sha256
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from ..models import utc_now
from .document import ReportChunkData
from .extractor import (
    RuleBasedExtractor,
    StructuredModelExtractor,
    StructuredModelRunner,
)
from .lexicon import LexiconTerm
from .lexicon import predicate_surfaces
from .models import EvaluationRun, EvaluationSample
from .temporal import parse_temporal_expression


DEFAULT_DATASET_VERSION = "report-graph-gold-v2"
QUALITY_GATES = {
    "entity_precision": 0.8,
    "entity_recall": 0.8,
    "entity_alignment_precision": 0.8,
    "relation_precision": 0.8,
    "relation_recall": 0.8,
    "relation_direction_accuracy": 0.8,
    "event_alignment_accuracy": 0.8,
    "time_normalization_accuracy": 0.8,
    "evidence_coverage": 0.95,
}
QUALITY_GATE_MAX = {
    "publish_error_rate": 0.05,
}

DEFAULT_SAMPLES: tuple[dict[str, Any], ...] = (
    {
        "sample_key": "organization-location-001",
        "input_text": "2026年12月3日凌晨，东海舰队下辖第3驱逐舰支队，驻泊在宁波基地。",
        "expected": {
            "entities": [
                {"surface": "东海舰队", "type": "Organization"},
                {"surface": "第3驱逐舰支队", "type": "Organization"},
                {"surface": "宁波基地", "type": "Facility"},
            ],
            "relations": [
                {
                    "subject": "东海舰队",
                    "predicate": "下辖",
                    "object": "第3驱逐舰支队",
                },
                {
                    "subject": "第3驱逐舰支队",
                    "predicate": "驻泊",
                    "object": "宁波基地",
                },
            ],
            "times": ["2026年12月3日凌晨"],
        },
        "labels": ["entity", "relation", "time", "evidence"],
    },
    {
        "sample_key": "relative-time-001",
        "input_text": "昨日凌晨，辽宁舰支援山东舰，联合演训持续3天。",
        "expected": {
            "entities": [
                {"surface": "辽宁舰", "type": "Equipment"},
                {"surface": "山东舰", "type": "Equipment"},
                {"surface": "联合演训", "type": "Event"},
            ],
            "relations": [
                {
                    "subject": "辽宁舰",
                    "predicate": "支援",
                    "object": "山东舰",
                }
            ],
            "times": ["昨日凌晨", "持续3天"],
        },
        "labels": ["entity", "relation", "time", "evidence"],
    },
    {
        "sample_key": "modality-001",
        "input_text": "据称，张三计划于2026年12月5日参与联合演训。",
        "expected": {
            "entities": [
                {"surface": "张三", "type": "Person"},
                {"surface": "联合演训", "type": "Event"},
            ],
            "relations": [
                {
                    "subject": "张三",
                    "predicate": "参与",
                    "object": "联合演训",
                }
            ],
            "times": ["2026年12月5日"],
            "modalities": ["planned"],
        },
        "labels": ["entity", "relation", "time", "modality"],
    },
    {
        "sample_key": "alias-disambiguation-001",
        "input_text": "海锋一号（HF-1，舷号 F-TW-T01）由蓝鲸联合演训指挥部指挥。",
        "expected": {
            "entities": [
                {"surface": "海锋一号", "type": "Equipment"},
                {"surface": "HF-1", "type": "Equipment"},
                {"surface": "蓝鲸联合演训指挥部", "type": "Organization"},
            ],
            "relations": [
                {
                    "subject": "蓝鲸联合演训指挥部",
                    "predicate": "指挥",
                    "object": "海锋一号",
                }
            ],
            "entity_alignments": [
                {"surface": "HF-1", "canonical": "海锋一号"},
                {"surface": "海锋一号", "canonical": "海锋一号"},
            ],
        },
        "labels": ["entity", "alias", "relation", "direction", "evidence"],
    },
    {
        "sample_key": "denied-conflict-001",
        "input_text": "据称海锋一号进入锚地。但公开渠道明确否认该舰进入锚地。",
        "expected": {
            "entities": [
                {"surface": "海锋一号", "type": "Equipment"},
                {"surface": "锚地", "type": "Facility"},
            ],
            "relations": [
                {
                    "subject": "海锋一号",
                    "predicate": "进入",
                    "object": "锚地",
                }
            ],
            "modalities": ["denied", "reported"],
        },
        "labels": ["conflict", "denial", "modality", "source_stance"],
    },
    {
        "sample_key": "relative-date-002",
        "input_text": "12月4日傍晚，云雀二号驶离东岸乙锚地，可能再次出航。",
        "expected": {
            "entities": [
                {"surface": "云雀二号", "type": "Equipment"},
                {"surface": "东岸乙锚地", "type": "Facility"},
            ],
            "relations": [
                {
                    "subject": "云雀二号",
                    "predicate": "驶离",
                    "object": "东岸乙锚地",
                }
            ],
            "times": ["12月4日傍晚"],
            "modalities": ["actual", "possible"],
        },
        "labels": ["time", "date_short", "modality", "relation"],
    },
    {
        "sample_key": "event-alignment-001",
        "input_text": "海锋一号与云雀二号会合。",
        "expected": {
            "entities": [
                {"surface": "海锋一号", "type": "Equipment"},
                {"surface": "云雀二号", "type": "Equipment"},
            ],
            "relations": [
                {
                    "subject": "海锋一号",
                    "predicate": "会合",
                    "object": "云雀二号",
                }
            ],
            "event_titles": ["海锋一号与云雀二号会合"],
        },
        "labels": ["event", "event_alignment", "relation"],
    },
    {
        "sample_key": "ais-track-001",
        "input_text": (
            "AIS航迹：\n"
            "时间 | 船名 | MMSI | 纬度 | 经度 | SOG(节) | COG(度) | 航向(度) | 状态\n"
            "2026-12-04 00:10 | 海锋一号 | 999000101 | 21.95N | 119.75E | 14 | 090 | 090 | 机动\n"
            "2026-12-04 02:30 | 海锋一号 | 999000101 | 22.08N | 119.90E | 15 | 095 | 095 | 巡逻"
        ),
        "expected": {
            "entities": [{"surface": "海锋一号", "type": "Equipment"}],
            "event_titles": ["海锋一号 AIS巡逻轨迹（2 个点）"],
        },
        "labels": ["ais", "track", "time", "evidence"],
    },
    {
        "sample_key": "facility-organization-001",
        "input_text": "东岸演练保障队部署于东岸甲训练港。",
        "expected": {
            "entities": [
                {"surface": "东岸演练保障队", "type": "Organization"},
                {"surface": "东岸甲训练港", "type": "Facility"},
            ],
            "relations": [
                {
                    "subject": "东岸演练保障队",
                    "predicate": "部署于",
                    "object": "东岸甲训练港",
                }
            ],
        },
        "labels": ["entity", "relation", "facility", "organization"],
    },
    {
        "sample_key": "signal-direction-001",
        "input_text": "云雀二号向海锋一号发送识别信号。",
        "expected": {
            "entities": [
                {"surface": "云雀二号", "type": "Equipment"},
                {"surface": "海锋一号", "type": "Equipment"},
            ],
            "relations": [
                {
                    "subject": "云雀二号",
                    "predicate": "发送识别信号",
                    "object": "海锋一号",
                }
            ],
        },
        "labels": ["relation", "direction", "signal"],
    },
    {
        "sample_key": "location-001",
        "input_text": "2026年12月4日05:30，海锋一号出现在台湾南部海域。",
        "expected": {
            "entities": [
                {"surface": "海锋一号", "type": "Equipment"},
                {"surface": "台湾南部海域", "type": "Location"},
            ],
            "relations": [
                {
                    "subject": "海锋一号",
                    "predicate": "位于",
                    "object": "台湾南部海域",
                }
            ],
            "times": ["2026年12月4日05:30"],
        },
        "labels": ["time", "location", "relation", "evidence"],
    },
)


DEFAULT_TERMS = (
    LexiconTerm("东海舰队", "东海舰队", "Organization"),
    LexiconTerm("第3驱逐舰支队", "第3驱逐舰支队", "Organization"),
    LexiconTerm("宁波基地", "宁波基地", "Facility"),
    LexiconTerm("辽宁舰", "辽宁舰", "Equipment"),
    LexiconTerm("山东舰", "山东舰", "Equipment"),
    LexiconTerm("张三", "张三", "Person"),
    LexiconTerm("联合演训", "联合演训", "Event"),
    LexiconTerm(
        "海锋一号",
        "海锋一号",
        "Equipment",
        aliases=("HF-1", "F-TW-T01"),
    ),
    LexiconTerm("云雀二号", "云雀二号", "Equipment", aliases=("LARK-2",)),
    LexiconTerm("蓝鲸联合演训指挥部", "蓝鲸联合演训指挥部", "Organization"),
    LexiconTerm("东岸乙锚地", "东岸乙锚地", "Facility"),
    LexiconTerm("东岸甲训练港", "东岸甲训练港", "Facility"),
    LexiconTerm("东岸演练保障队", "东岸演练保障队", "Organization"),
    LexiconTerm("台湾南部海域", "台湾南部海域", "Location"),
)


def seed_evaluation_samples(
    db: Session,
    *,
    space_id: str,
    dataset_version: str = DEFAULT_DATASET_VERSION,
) -> int:
    created = 0
    existing = {
        item.sample_key
        for item in db.scalars(
            select(EvaluationSample).where(
                EvaluationSample.space_id == space_id,
                EvaluationSample.dataset_version == dataset_version,
            )
        ).all()
    }
    for sample in DEFAULT_SAMPLES:
        if sample["sample_key"] in existing:
            continue
        db.add(
            EvaluationSample(
                space_id=space_id,
                dataset_version=dataset_version,
                sample_key=sample["sample_key"],
                input_text=sample["input_text"],
                expected=sample["expected"],
                labels=sample["labels"],
            )
        )
        created += 1
    db.commit()
    return created


def run_evaluation(
    db: Session,
    *,
    space_id: str,
    dataset_version: str = DEFAULT_DATASET_VERSION,
    thresholds: dict[str, float] | None = None,
    model_runner: StructuredModelRunner | None = None,
    model_version: str = "rules-report-extractor-v3",
    prompt_version: str = "report-graph-prompt-v1",
    lexicon_version: str = "report-graph-lexicon-v1",
    ontology_version: str = "report-graph-ontology-v1",
) -> EvaluationRun:
    seed_evaluation_samples(
        db,
        space_id=space_id,
        dataset_version=dataset_version,
    )
    samples = list(
        db.scalars(
            select(EvaluationSample)
            .where(
                EvaluationSample.space_id == space_id,
                EvaluationSample.dataset_version == dataset_version,
            )
            .order_by(EvaluationSample.sample_key.asc())
        ).all()
    )
    rule_extractor = RuleBasedExtractor(list(DEFAULT_TERMS))
    predicate_canonical = {
        surface: canonical
        for surface, canonical in predicate_surfaces()
    }
    structured_extractor = (
        StructuredModelExtractor(model_runner, version=model_version)
        if model_runner is not None
        else None
    )
    entity_tp = entity_fp = entity_fn = 0
    relation_tp = relation_fp = relation_fn = 0
    direction_tp = direction_total = 0
    time_tp = time_total = 0
    evidence_found = evidence_total = 0
    alignment_tp = alignment_total = 0
    event_alignment_tp = event_alignment_total = 0
    publish_errors = publish_opportunities = 0
    for sample in samples:
        chunk = ReportChunkData(
            chunk_index=0,
            page_start=1,
            page_end=1,
            paragraph_start=1,
            paragraph_end=1,
            char_start=0,
            char_end=len(sample.input_text),
            text=sample.input_text,
            text_hash=sha256(sample.input_text.encode("utf-8")).hexdigest(),
            metadata={},
        )
        bundle = (
            structured_extractor.extract(chunk)
            if structured_extractor is not None
            else rule_extractor.extract(chunk)
        )
        expected = sample.expected or {}
        expected_entities = {
            (item["surface"], item["type"])
            for item in expected.get("entities", [])
        }
        predicted_entities = {
            (item.surface, item.candidate_type)
            for item in bundle.mentions
        }
        entity_tp += len(expected_entities & predicted_entities)
        entity_fp += len(predicted_entities - expected_entities)
        entity_fn += len(expected_entities - predicted_entities)
        expected_relations = {
            (
                item["subject"],
                predicate_canonical.get(item["predicate"], item["predicate"]),
                item["object"],
            )
            for item in expected.get("relations", [])
        }
        mention_by_id = {item.mention_id: item for item in bundle.mentions}
        predicted_relations = set()
        predicted_modalities: list[str] = []
        for relation in bundle.relations:
            subject_mention = mention_by_id[relation.subject_mention_id]
            object_mention = mention_by_id[relation.object_mention_id]
            subject = str(
                subject_mention.attributes.get("canonical_surface")
                or subject_mention.surface
            )
            obj = str(
                object_mention.attributes.get("canonical_surface")
                or object_mention.surface
            )
            predicted_relations.add(
                (
                    subject,
                    predicate_canonical.get(
                        relation.predicate_raw,
                        relation.predicate_raw,
                    ),
                    obj,
                )
            )
            predicted_modalities.append(relation.modality)
        relation_tp += len(expected_relations & predicted_relations)
        relation_fp += len(predicted_relations - expected_relations)
        relation_fn += len(expected_relations - predicted_relations)
        direction_total += len(expected_relations)
        direction_tp += len(expected_relations & predicted_relations)
        expected_times = expected.get("times", [])
        time_total += len(expected_times)
        for raw in expected_times:
            result = parse_temporal_expression(
                raw,
                anchor=None,
                timezone="Asia/Shanghai",
            )
            if result.normalized_start is not None:
                time_tp += 1
        evidence_total += len(bundle.mentions)
        evidence_found += sum(
            1
            for item in bundle.mentions
            if item.evidence.quote and item.surface in item.evidence.quote
        )
        expected_alignments = {
            (item["surface"], item["canonical"])
            for item in expected.get("entity_alignments", [])
        }
        predicted_alignments = {
            (
                item.surface,
                str(item.attributes.get("canonical_surface") or item.surface),
            )
            for item in bundle.mentions
        }
        alignment_total += len(expected_alignments)
        alignment_tp += len(expected_alignments & predicted_alignments)
        expected_event_titles = set(expected.get("event_titles", []))
        predicted_event_titles = {item.title for item in bundle.events}
        event_alignment_total += len(expected_event_titles)
        event_alignment_tp += len(expected_event_titles & predicted_event_titles)
        expected_nonactual = {
            item
            for item in expected.get("modalities", [])
            if item != "actual"
        }
        publish_opportunities += len(predicted_modalities)
        if expected_nonactual:
            publish_errors += sum(
                1 for item in predicted_modalities if item == "actual"
            )
    metrics = {
        "entity_precision": _ratio(entity_tp, entity_tp + entity_fp),
        "entity_recall": _ratio(entity_tp, entity_tp + entity_fn),
        "relation_precision": _ratio(relation_tp, relation_tp + relation_fp),
        "relation_recall": _ratio(relation_tp, relation_tp + relation_fn),
        "relation_direction_accuracy": _ratio(direction_tp, direction_total),
        "time_normalization_accuracy": _ratio(time_tp, time_total),
        "evidence_coverage": _ratio(evidence_found, evidence_total),
        "entity_alignment_precision": _ratio(alignment_tp, alignment_total),
        "event_alignment_accuracy": _ratio(
            event_alignment_tp,
            event_alignment_total,
        ),
        "publish_error_rate": (
            round(publish_errors / publish_opportunities, 4)
            if publish_opportunities
            else 0.0
        ),
    }
    gates = {**QUALITY_GATES, **(thresholds or {})}
    failed_gates = {
        key: {"expected": threshold, "actual": metrics.get(key, 0.0)}
        for key, threshold in gates.items()
        if metrics.get(key, 0.0) < threshold
    }
    failed_gates.update(
        {
            key: {"expected_max": threshold, "actual": metrics.get(key, 0.0)}
            for key, threshold in QUALITY_GATE_MAX.items()
            if metrics.get(key, 0.0) > threshold
        }
    )
    run = EvaluationRun(
        space_id=space_id,
        dataset_version=dataset_version,
        model_version=model_version,
        prompt_version=prompt_version,
        ontology_version=ontology_version,
        lexicon_version=lexicon_version,
        status="passed" if not failed_gates else "failed",
        metrics=metrics,
        gate_passed=not failed_gates,
        error="",
        finished_at=utc_now(),
    )
    run.metrics["failed_gates"] = failed_gates  # type: ignore[assignment]
    db.add(run)
    db.commit()
    db.refresh(run)
    return run


def ensure_quality_gate(
    db: Session,
    *,
    space_id: str,
    model_version: str,
    prompt_version: str,
    lexicon_version: str,
    ontology_version: str,
    model_runner: StructuredModelRunner | None = None,
) -> EvaluationRun:
    passed = db.scalar(
        select(EvaluationRun)
        .where(
            EvaluationRun.space_id == space_id,
            EvaluationRun.model_version == model_version,
            EvaluationRun.prompt_version == prompt_version,
            EvaluationRun.lexicon_version == lexicon_version,
            EvaluationRun.ontology_version == ontology_version,
            EvaluationRun.gate_passed.is_(True),
        )
        .order_by(EvaluationRun.created_at.desc())
        .limit(1)
    )
    if passed is not None:
        return passed
    if not model_version.startswith("rules-") and model_runner is None:
        raise ValueError(
            "模型、提示词、术语库或本体版本尚未通过评测门槛，禁止开始抽取。"
        )
    evaluated = run_evaluation(
        db,
        space_id=space_id,
        model_runner=model_runner,
        model_version=model_version,
        prompt_version=prompt_version,
        lexicon_version=lexicon_version,
        ontology_version=ontology_version,
    )
    if not evaluated.gate_passed:
        raise ValueError("规则抽取基线未通过评测门槛。")
    return evaluated


def _ratio(numerator: int, denominator: int) -> float:
    return round(numerator / denominator, 4) if denominator else 1.0
