from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from difflib import SequenceMatcher
from functools import lru_cache
from hashlib import sha256
import math
import re
from typing import Any, Callable, Iterable
from unicodedata import normalize as unicode_normalize

from sqlalchemy import select
from sqlalchemy.orm import Session

from .cache import VECTOR_CACHE
from .models import (
    Entity,
    EntityAlias,
    EntityResolutionCandidate,
    EntityResolutionDecision,
    EventAlignment,
    EventAlignmentEvidence,
    Predicate,
    ReportEvent,
)
from .lexicon import resolve_predicate


HIGH_THRESHOLD = 0.92
MEDIUM_THRESHOLD = 0.72

try:
    from pypinyin import lazy_pinyin
except ImportError:  # pragma: no cover - deployment installs the declared dependency
    lazy_pinyin = None

EntityReranker = Callable[
    [str, str, list[dict[str, Any]]],
    dict[str, Any],
]


@dataclass(frozen=True)
class EntityAlignment:
    entity: Entity
    method: str
    confidence: float
    decision: str
    candidate_count: int


@dataclass(frozen=True)
class RelationAlignment:
    predicate: Predicate | None
    canonical_name: str
    inverse_applied: bool
    status: str
    issues: tuple[str, ...]


@dataclass(frozen=True)
class EventAlignmentResult:
    event: ReportEvent
    alignment: EventAlignment | None
    merged: bool
    rationale: str


def normalize_entity(value: str) -> str:
    normalized = unicode_normalize("NFKC", value or "").lower()
    return re.sub(r"[\W_]+", "", normalized, flags=re.UNICODE)


def canonical_entity_key(entity_type: str, value: str) -> str:
    return sha256(
        f"{entity_type}\0{normalize_entity(value)}".encode("utf-8")
    ).hexdigest()


def _tokens(value: str) -> list[str]:
    normalized = normalize_entity(value)
    if not normalized:
        return []
    if len(normalized) <= 2:
        return [normalized]
    return [
        *[normalized[index : index + 2] for index in range(len(normalized) - 1)],
        normalized,
    ]


@lru_cache(maxsize=8192)
def _phonetic_key(value: str) -> str:
    if lazy_pinyin is None:
        return normalize_entity(value)
    syllables = lazy_pinyin(value, errors="ignore")
    return "".join(str(item).lower() for item in syllables)


def _hash_vector(value: str, dimensions: int = 256) -> tuple[float, ...]:
    return VECTOR_CACHE.get_or_create(
        ("char-ngram-v1", dimensions, value),
        lambda: _build_hash_vector(value, dimensions),
    )


@lru_cache(maxsize=8192)
def _build_hash_vector(value: str, dimensions: int = 256) -> tuple[float, ...]:
    normalized = normalize_entity(value)
    vector = [0.0] * dimensions
    grams = (
        [normalized[index : index + 3] for index in range(max(1, len(normalized) - 2))]
        if normalized
        else []
    )
    for gram in grams:
        digest = sha256(gram.encode("utf-8")).digest()
        index = int.from_bytes(digest[:4], "big") % dimensions
        sign = 1.0 if digest[4] % 2 == 0 else -1.0
        vector[index] += sign
    norm = math.sqrt(sum(item * item for item in vector))
    result = [item / norm for item in vector] if norm else vector
    return tuple(result)


def _cosine(left: tuple[float, ...], right: tuple[float, ...]) -> float:
    return sum(a * b for a, b in zip(left, right, strict=False))


def _bm25_scores(
    query: str,
    documents: dict[str, str],
) -> dict[str, float]:
    query_tokens = _tokens(query)
    tokenized = {key: _tokens(value) for key, value in documents.items()}
    if not query_tokens or not tokenized:
        return {}
    document_count = len(tokenized)
    average_length = sum(len(value) for value in tokenized.values()) / max(
        1, document_count
    )
    frequencies: dict[str, Counter[str]] = {
        key: Counter(value) for key, value in tokenized.items()
    }
    document_frequency = Counter(
        token for tokens in tokenized.values() for token in set(tokens)
    )
    k1 = 1.5
    b = 0.75
    scores: dict[str, float] = {}
    for key, tokens in tokenized.items():
        score = 0.0
        length = max(1, len(tokens))
        for token in query_tokens:
            frequency = frequencies[key].get(token, 0)
            if frequency == 0:
                continue
            idf = math.log(
                1
                + (document_count - document_frequency[token] + 0.5)
                / (document_frequency[token] + 0.5)
            )
            score += idf * (
                frequency
                * (k1 + 1)
                / (frequency + k1 * (1 - b + b * length / max(1.0, average_length)))
            )
        scores[key] = score
    maximum = max(scores.values(), default=0.0)
    if maximum > 0:
        scores = {key: value / maximum for key, value in scores.items()}
    return scores


def _entity_aliases(
    db: Session,
    space_id: str,
    graph_id: str,
    entity_ids: Iterable[str],
) -> dict[str, list[str]]:
    ids = list(entity_ids)
    if not ids:
        return {}
    result: dict[str, list[str]] = {}
    for alias in db.scalars(
        select(EntityAlias).where(
            EntityAlias.space_id == space_id,
            EntityAlias.graph_id == graph_id,
            EntityAlias.entity_id.in_(ids),
            EntityAlias.review_status == "approved",
        )
    ).all():
        result.setdefault(alias.entity_id, []).append(alias.alias)
    return result


def align_entity(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    surface: str,
    entity_type: str,
    extraction_confidence: float,
    reranker: EntityReranker | None = None,
) -> EntityAlignment:
    normalized = normalize_entity(surface)
    canonical_key = canonical_entity_key(entity_type, surface)
    entities = list(
        db.scalars(
            select(Entity).where(
                Entity.space_id == space_id,
                Entity.graph_id == graph_id,
                Entity.entity_type == entity_type,
                Entity.deleted_at.is_(None),
            )
        ).all()
    )
    exact = next(
        (item for item in entities if item.canonical_key == canonical_key),
        None,
    )
    aliases = _entity_aliases(
        db,
        space_id,
        graph_id,
        (item.id for item in entities),
    )
    alias_exact = next(
        (
            item
            for item in entities
            if any(
                normalize_entity(alias) == normalized
                for alias in aliases.get(item.id, [])
            )
        ),
        None,
    )
    if exact is not None or alias_exact is not None:
        entity = exact or alias_exact
        assert entity is not None
        method = "canonical_exact" if exact is not None else "alias_exact"
        confidence = 1.0 if exact is not None else 0.98
        db.add(
            EntityResolutionCandidate(
                space_id=space_id,
                graph_id=graph_id,
                source_entity_id=entity.id,
                candidate_entity_id=entity.id,
                rank=1,
                recall_source=method,
                rule_score=confidence,
                lexical_score=1.0,
                bm25_score=1.0,
                vector_score=1.0,
                model_score=0.0,
                total_score=confidence,
                evidence_json={
                    "surface": surface,
                    "matched_method": method,
                    "ranking_reason": "strong name or alias match",
                },
            )
        )
        db.add(
            EntityResolutionDecision(
                space_id=space_id,
                graph_id=graph_id,
                source_entity_id=entity.id,
                selected_entity_id=entity.id,
                decision="auto_merge",
                confidence=confidence,
                automatic=True,
                threshold_high=HIGH_THRESHOLD,
                threshold_medium=MEDIUM_THRESHOLD,
                rationale=method,
                review_status="approved",
            )
        )
        return EntityAlignment(entity, method, confidence, "auto_merge", 1)

    corpus = {
        item.id: " ".join([item.canonical_name, *(aliases.get(item.id, []))])
        for item in entities
    }
    bm25 = _bm25_scores(surface, corpus)
    query_vector = _hash_vector(surface)
    ranked: list[dict[str, Any]] = []
    for entity in entities:
        alias_values = aliases.get(entity.id, [])
        names = [entity.canonical_name, *alias_values]
        lexical = max(
            (
                SequenceMatcher(None, normalized, normalize_entity(name)).ratio()
                for name in names
            ),
            default=0.0,
        )
        vector = max(
            (_cosine(query_vector, _hash_vector(name)) for name in names),
            default=0.0,
        )
        phonetic = max(
            (
                SequenceMatcher(
                    None,
                    _phonetic_key(surface),
                    _phonetic_key(name),
                ).ratio()
                for name in names
            ),
            default=0.0,
        )
        bm25_score = bm25.get(entity.id, 0.0)
        total = max(
            lexical,
            0.45 * bm25_score + 0.25 * vector + 0.2 * lexical + 0.1 * phonetic,
        )
        ranked.append(
            {
                "entity": entity,
                "rule_score": phonetic,
                "lexical_score": lexical,
                "bm25_score": bm25_score,
                "vector_score": vector,
                "model_score": 0.0,
                "total_score": total,
                "recall_source": "bm25_vector_phonetic_lexical",
            }
        )
    ranked.sort(key=lambda item: item["total_score"], reverse=True)
    ranked = ranked[:20]
    rerank_reason = ""
    if reranker is not None and ranked:
        reranked = reranker(
            surface,
            entity_type,
            [
                {
                    "entity_id": item["entity"].id,
                    "canonical_name": item["entity"].canonical_name,
                    "aliases": aliases.get(item["entity"].id, []),
                    "lexical_score": item["lexical_score"],
                    "bm25_score": item["bm25_score"],
                    "vector_score": item["vector_score"],
                }
                for item in ranked
            ],
        )
        model_scores = reranked.get("scores")
        rerank_reason = str(reranked.get("reason") or "")
        if isinstance(model_scores, dict):
            for item in ranked:
                model_score = model_scores.get(item["entity"].id, 0.0)
                if isinstance(model_score, (int, float)):
                    item["model_score"] = max(0.0, min(1.0, float(model_score)))
                    item["total_score"] = (
                        0.65 * float(item["total_score"]) + 0.35 * item["model_score"]
                    )
            ranked.sort(key=lambda item: item["total_score"], reverse=True)
    best = ranked[0] if ranked else None
    best_score = float(best["total_score"]) if best else 0.0

    if best is not None and best_score >= HIGH_THRESHOLD:
        entity = best["entity"]
        for rank, candidate in enumerate(ranked, start=1):
            db.add(
                EntityResolutionCandidate(
                    space_id=space_id,
                    graph_id=graph_id,
                    source_entity_id=entity.id,
                    candidate_entity_id=candidate["entity"].id,
                    rank=rank,
                    recall_source=candidate["recall_source"],
                    rule_score=candidate["rule_score"],
                    lexical_score=candidate["lexical_score"],
                    bm25_score=candidate["bm25_score"],
                    vector_score=candidate["vector_score"],
                    model_score=candidate["model_score"],
                    total_score=candidate["total_score"],
                    evidence_json={
                        "surface": surface,
                        "resolved_surface": True,
                        "ranking_reason": "strong match above automatic merge threshold",
                    },
                )
            )
        db.add(
            EntityResolutionDecision(
                space_id=space_id,
                graph_id=graph_id,
                source_entity_id=entity.id,
                selected_entity_id=entity.id,
                decision="auto_merge",
                confidence=best_score,
                automatic=True,
                threshold_high=HIGH_THRESHOLD,
                threshold_medium=MEDIUM_THRESHOLD,
                rationale="候选综合分数超过自动合并阈值",
                model_reason=rerank_reason,
                review_status="approved",
            )
        )
        return EntityAlignment(
            entity, "hybrid_auto", best_score, "auto_merge", len(ranked)
        )

    status = (
        "review"
        if best is not None and best_score >= MEDIUM_THRESHOLD
        else "candidate"
        if best is not None
        else "active"
        if extraction_confidence >= 0.9
        else "candidate"
    )
    review_status = "approved" if status == "active" else "pending"
    entity = Entity(
        space_id=space_id,
        graph_id=graph_id,
        entity_type=entity_type,
        canonical_name=surface,
        canonical_key=canonical_key,
        attributes_json={},
        status=status,
        confidence=best_score if best is not None else extraction_confidence,
        review_status=review_status,
    )
    db.add(entity)
    db.flush()
    for rank, candidate in enumerate(ranked, start=1):
        db.add(
            EntityResolutionCandidate(
                space_id=space_id,
                graph_id=graph_id,
                source_entity_id=entity.id,
                candidate_entity_id=candidate["entity"].id,
                rank=rank,
                recall_source=candidate["recall_source"],
                rule_score=candidate["rule_score"],
                lexical_score=candidate["lexical_score"],
                bm25_score=candidate["bm25_score"],
                vector_score=candidate["vector_score"],
                model_score=candidate["model_score"],
                total_score=candidate["total_score"],
                evidence_json={
                    "surface": surface,
                    "normalized": normalized,
                    "ranking_reason": (
                        "lexical + BM25 + hashed character vector; "
                        "model rerank is zero unless supplied by an adapter"
                    ),
                },
            )
        )
    decision = (
        "review"
        if best is not None and best_score >= MEDIUM_THRESHOLD
        else "create_candidate"
    )
    db.add(
        EntityResolutionDecision(
            space_id=space_id,
            graph_id=graph_id,
            source_entity_id=entity.id,
            selected_entity_id=best["entity"].id if best else None,
            decision=decision,
            confidence=best_score,
            automatic=False,
            threshold_high=HIGH_THRESHOLD,
            threshold_medium=MEDIUM_THRESHOLD,
            rationale=(
                "中置信度候选需人工确认"
                if decision == "review"
                else "低置信度结果保留为候选实体"
            ),
            model_reason=rerank_reason,
            review_status="pending",
        )
    )
    db.flush()
    return EntityAlignment(
        entity, "hybrid_candidate", best_score, decision, len(ranked)
    )


def ensure_alias(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    entity: Entity,
    surface: str,
    confidence: float,
    lexicon_version: str,
) -> None:
    normalized = normalize_entity(surface)
    if not normalized:
        return
    existing = db.scalar(
        select(EntityAlias.id)
        .where(
            EntityAlias.space_id == space_id,
            EntityAlias.graph_id == graph_id,
            EntityAlias.entity_id == entity.id,
            EntityAlias.alias == surface,
        )
        .limit(1)
    )
    if existing:
        return
    alias_type = (
        "canonical" if normalized == normalize_entity(entity.canonical_name) else "name"
    )
    db.add(
        EntityAlias(
            space_id=space_id,
            graph_id=graph_id,
            entity_id=entity.id,
            alias=surface,
            alias_type=alias_type,
            confidence=confidence,
            lexicon_version=lexicon_version,
            review_status=entity.review_status,
        )
    )


def align_relation(
    db: Session,
    *,
    space_id: str,
    predicate_raw: str,
    subject: Entity,
    obj: Entity | None,
) -> RelationAlignment:
    predicate, canonical, inverse = resolve_predicate(db, space_id, predicate_raw)
    if predicate is None:
        return RelationAlignment(
            predicate=None,
            canonical_name="",
            inverse_applied=inverse,
            status="review",
            issues=("关系词典中不存在该表达",),
        )
    issues: list[str] = []
    source_types = set(predicate.source_type_constraint or [])
    target_types = set(predicate.target_type_constraint or [])
    aligned_subject = obj if inverse and obj is not None else subject
    aligned_object = subject if inverse and obj is not None else obj
    if source_types and aligned_subject.entity_type not in source_types:
        issues.append(
            f"主体类型 {aligned_subject.entity_type} 不满足 {sorted(source_types)}"
        )
    if (
        aligned_object is not None
        and target_types
        and aligned_object.entity_type not in target_types
    ):
        issues.append(
            f"客体类型 {aligned_object.entity_type} 不满足 {sorted(target_types)}"
        )
    return RelationAlignment(
        predicate=predicate,
        canonical_name=canonical,
        inverse_applied=inverse,
        status="review" if issues else "aligned",
        issues=tuple(issues),
    )


def _overlap_ratio(
    left_start: datetime | None,
    left_end: datetime | None,
    right_start: datetime | None,
    right_end: datetime | None,
) -> float:
    if (
        left_start is None
        or left_end is None
        or right_start is None
        or right_end is None
    ):
        return 0.0
    left_seconds = max(1.0, (left_end - left_start).total_seconds())
    right_seconds = max(1.0, (right_end - right_start).total_seconds())
    overlap = max(
        0.0,
        (min(left_end, right_end) - max(left_start, right_start)).total_seconds(),
    )
    return overlap / max(left_seconds, right_seconds)


def align_event(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    event_type: str,
    title: str,
    time_start: datetime | None,
    time_end: datetime | None,
    location_entity_id: str | None,
    participant_entity_ids: list[str],
    evidence_id: str,
    confidence: float,
    attributes: dict[str, Any] | None = None,
    allow_auto_merge: bool = True,
) -> EventAlignmentResult:
    proposed = ReportEvent(
        space_id=space_id,
        graph_id=graph_id,
        event_type=event_type,
        title=title,
        time_start=time_start,
        time_end=time_end,
        time_granularity="range",
        location_entity_id=location_entity_id,
        participant_entity_ids=participant_entity_ids,
        attributes_json=attributes or {},
        status="active" if confidence >= 0.9 else "candidate",
        confidence=confidence,
        review_status="approved" if confidence >= 0.9 else "pending",
    )
    db.add(proposed)
    db.flush()
    candidates = list(
        db.scalars(
            select(ReportEvent)
            .where(
                ReportEvent.space_id == space_id,
                ReportEvent.graph_id == graph_id,
                ReportEvent.event_type == event_type,
                ReportEvent.id != proposed.id,
                ReportEvent.deleted_at.is_(None),
            )
            .order_by(ReportEvent.time_start.desc())
            .limit(30)
        ).all()
    )
    best: tuple[float, ReportEvent, str] | None = None
    legacy_match: tuple[float, ReportEvent, str] | None = None
    participants = set(participant_entity_ids)
    for candidate in candidates:
        time_score = _overlap_ratio(
            time_start,
            time_end,
            candidate.time_start,
            candidate.time_end,
        )
        location_score = (
            1.0
            if location_entity_id and location_entity_id == candidate.location_entity_id
            else 0.0
        )
        other_participants = set(candidate.participant_entity_ids or [])
        participant_score = len(participants & other_participants) / max(
            1, len(participants | other_participants)
        )
        title_score = SequenceMatcher(None, title, candidate.title).ratio()
        score = (
            0.4 * time_score
            + 0.2 * location_score
            + 0.25 * participant_score
            + 0.15 * title_score
        )
        rationale = (
            f"time={time_score:.2f}, location={location_score:.2f}, "
            f"participants={participant_score:.2f}, title={title_score:.2f}"
        )
        if (
            candidate.review_status == "approved"
            and candidate.time_start is None
            and participant_score >= 0.5
            and title_score >= 0.6
        ):
            legacy_score = 0.6 * participant_score + 0.4 * title_score
            if legacy_match is None or legacy_score > legacy_match[0]:
                legacy_match = (legacy_score, candidate, rationale)
        if best is None or score > best[0]:
            best = (score, candidate, rationale)

    if (
        legacy_match is not None
        and allow_auto_merge
        and confidence >= 0.72
    ):
        _legacy_score, event, rationale = legacy_match
        event.time_start = time_start
        event.time_end = time_end
        event.time_granularity = "range"
        event.location_entity_id = location_entity_id or event.location_entity_id
        event.participant_entity_ids = sorted(
            set(event.participant_entity_ids or []) | participants
        )
        event.attributes_json = {
            **(event.attributes_json or {}),
            **(attributes or {}),
        }
        event.confidence = max(event.confidence, confidence)
        event.status = "active"
        event.review_status = "approved"
        event.version += 1
        proposed.status = "merged"
        proposed.review_status = "approved"
        duplicate_events = db.scalars(
            select(ReportEvent).where(
                ReportEvent.space_id == space_id,
                ReportEvent.graph_id == graph_id,
                ReportEvent.event_type == event_type,
                ReportEvent.id.notin_((event.id, proposed.id)),
                ReportEvent.time_start.is_not(None),
                ReportEvent.review_status == "pending",
                ReportEvent.deleted_at.is_(None),
            )
        ).all()
        for duplicate in duplicate_events:
            duplicate_participants = set(duplicate.participant_entity_ids or [])
            if (
                len(participants & duplicate_participants)
                / max(1, len(participants | duplicate_participants))
                >= 0.5
                and SequenceMatcher(None, title, duplicate.title).ratio() >= 0.75
            ):
                duplicate.status = "withdrawn"
                duplicate.review_status = "rejected"
                duplicate.version += 1
        return EventAlignmentResult(
            event,
            None,
            True,
            "复用历史已通过事件并补齐时间：" + rationale,
        )

    if best is None or best[0] < 0.78:
        return EventAlignmentResult(
            proposed,
            None,
            False,
            "未发现足够相似的历史事件",
        )

    score, event, rationale = best
    alignment = EventAlignment(
        space_id=space_id,
        graph_id=graph_id,
        source_event_id=proposed.id,
        target_event_id=event.id,
        same_event=True,
        method="hybrid",
        score=score,
        rationale=rationale,
        review_status=(
            "pending"
            if score < 0.9 or not allow_auto_merge
            else "approved"
        ),
    )
    db.add(alignment)
    db.flush()
    db.add(
        EventAlignmentEvidence(
            alignment_id=alignment.id,
            evidence_id=evidence_id,
        )
    )
    if score < 0.9 or not allow_auto_merge:
        proposed.status = "review"
        proposed.review_status = "pending"
        return EventAlignmentResult(
            proposed,
            alignment,
            False,
            rationale + "；候选对齐等待人工确认",
        )

    participants_union = sorted(set(event.participant_entity_ids or []) | participants)
    event.participant_entity_ids = participants_union
    event.time_start = min(
        [item for item in (event.time_start, time_start) if item is not None],
        default=None,
    )
    event.time_end = max(
        [item for item in (event.time_end, time_end) if item is not None],
        default=None,
    )
    event.attributes_json = {
        **(event.attributes_json or {}),
        **(attributes or {}),
    }
    proposed.status = "merged"
    proposed.review_status = "approved"
    return EventAlignmentResult(event, alignment, True, rationale)
