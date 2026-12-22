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
from ..query_safety import ordered_models
from .review_policy import (
    ENTITY_AUTO_THRESHOLD,
    ENTITY_REVIEW_THRESHOLD,
    EVENT_AUTO_MIN_MARGIN,
    EVENT_AUTO_THRESHOLD,
    EVENT_EXTRACTION_AUTO_THRESHOLD,
    EVENT_REVIEW_THRESHOLD,
    REVIEW_POLICY_VERSION,
    conflict_messages,
    entity_decision_reason,
    identity_checks,
    identity_signature,
    thresholds_for,
)


HIGH_THRESHOLD = ENTITY_AUTO_THRESHOLD
MEDIUM_THRESHOLD = ENTITY_REVIEW_THRESHOLD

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


def _alignment_cache(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
) -> dict[str, Any]:
    """Load graph entities and aliases once per session, avoiding per-mention N+1."""
    key = f"report_graph_entity_alignment:{space_id}:{graph_id}"
    cached = db.info.get(key)
    if cached is not None:
        return cached
    all_entities = list(
        db.scalars(
            select(Entity).where(
                Entity.space_id == space_id,
                Entity.graph_id == graph_id,
                Entity.deleted_at.is_(None),
            )
        ).all()
    )
    aliases = _entity_aliases(
        db,
        space_id,
        graph_id,
        (item.id for item in all_entities),
    )
    by_type: dict[str, list[Entity]] = {}
    canonical_index: dict[tuple[str, str], Entity] = {}
    alias_index: dict[tuple[str, str], Entity] = {}
    for entity in all_entities:
        by_type.setdefault(entity.entity_type, []).append(entity)
        canonical_index[(entity.entity_type, entity.canonical_key)] = entity
        for alias in aliases.get(entity.id, []):
            alias_index[(entity.entity_type, normalize_entity(alias))] = entity
    cached = {
        "entities": all_entities,
        "aliases": aliases,
        "by_type": by_type,
        "canonical_index": canonical_index,
        "alias_index": alias_index,
    }
    db.info[key] = cached
    return cached


def clear_alignment_cache(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
) -> None:
    db.info.pop(
        f"report_graph_entity_alignment:{space_id}:{graph_id}",
        None,
    )


def align_entity(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    surface: str,
    entity_type: str,
    extraction_confidence: float,
    reranker: EntityReranker | None = None,
    attributes: dict[str, Any] | None = None,
) -> EntityAlignment:
    normalized = normalize_entity(surface)
    canonical_key = canonical_entity_key(entity_type, surface)
    incoming_attributes = dict(attributes or {})
    cache = _alignment_cache(
        db,
        space_id=space_id,
        graph_id=graph_id,
    )
    entities = list(cache["by_type"].get(entity_type, []))
    aliases = cache["aliases"]
    exact = cache["canonical_index"].get((entity_type, canonical_key))
    alias_exact = cache["alias_index"].get((entity_type, normalized))
    if exact is not None or alias_exact is not None:
        entity = exact or alias_exact
        assert entity is not None
        method = "canonical_exact" if exact is not None else "alias_exact"
        confidence = 1.0 if exact is not None else 0.98
        checks = [
            {
                "code": "same_type",
                "label": "实体主类型",
                "status": "passed",
                "passed": True,
                "message": "候选仅从同主类型实体中召回",
            },
            *identity_checks(
                incoming_attributes=incoming_attributes,
                existing_attributes=entity.attributes_json or {},
                entity_type=entity_type,
            ),
        ]
        blockers = conflict_messages(checks)
        if not blockers:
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
                    rationale=(
                        f"{method}；规范名称或已审核别名精确一致，"
                        "身份字段未发现冲突，自动关联"
                    ),
                    model_reason="",
                    review_status="approved",
                )
            )
            return EntityAlignment(entity, method, confidence, "auto_merge", 1)
        canonical_key = sha256(
            (
                f"{canonical_key}\0"
                + identity_signature(
                    attributes=incoming_attributes,
                    entity_type=entity_type,
                )
            ).encode("utf-8")
        ).hexdigest()
        same_identity = next(
            (
                item
                for item in entities
                if item.canonical_key == canonical_key and item.id != entity.id
            ),
            None,
        )
        if same_identity is not None:
            db.add(
                EntityResolutionDecision(
                    space_id=space_id,
                    graph_id=graph_id,
                    source_entity_id=same_identity.id,
                    selected_entity_id=entity.id,
                    decision="review",
                    confidence=confidence,
                    automatic=False,
                    threshold_high=HIGH_THRESHOLD,
                    threshold_medium=MEDIUM_THRESHOLD,
                    rationale=f"{method}；命中硬冲突：{'；'.join(blockers)}",
                    model_reason="",
                    review_status="pending",
                )
            )
            return EntityAlignment(
                same_identity,
                "identity_variant_review",
                confidence,
                "review",
                1,
            )

    if entity_type == "Location" and entities:
        from .deterministic import (
            GEOMETRY_MATCH_TOLERANCE,
            _geometry_match_tier,
        )

        try:
            geometry_tolerance = float(
                incoming_attributes.get("geometry_tolerance")
                or GEOMETRY_MATCH_TOLERANCE
            )
        except (TypeError, ValueError):
            geometry_tolerance = GEOMETRY_MATCH_TOLERANCE
        geometric_matches: list[tuple[str, Entity]] = []
        for candidate in entities:
            tier = _geometry_match_tier(
                incoming_attributes,
                candidate.attributes_json or {},
                tolerance=geometry_tolerance,
            )
            if tier:
                geometric_matches.append((tier, candidate))
        high_matches = [
            candidate
            for tier, candidate in geometric_matches
            if tier == "high"
        ]
        if len(high_matches) > 1:
            same_name_matches = [
                candidate
                for candidate in high_matches
                if normalize_entity(candidate.canonical_name) == normalized
                or normalized in aliases.get(candidate.id, [])
            ]
            high_matches = (
                same_name_matches if len(same_name_matches) == 1 else []
            )
        if len(high_matches) == 1:
            matched = high_matches[0]
            checks = [
                {
                    "code": "same_type",
                    "label": "实体主类型",
                    "status": "passed",
                    "passed": True,
                    "message": "候选仅从同主类型实体中召回",
                },
                *[
                    check
                    for check in identity_checks(
                        incoming_attributes=incoming_attributes,
                        existing_attributes=matched.attributes_json or {},
                        entity_type=entity_type,
                    )
                    if check.get("code") != "location_identity"
                ],
            ]
            blockers = conflict_messages(checks)
            if not blockers:
                db.add(
                    EntityResolutionDecision(
                        space_id=space_id,
                        graph_id=graph_id,
                        source_entity_id=matched.id,
                        selected_entity_id=matched.id,
                        decision="auto_merge",
                        confidence=1.0,
                        automatic=True,
                        threshold_high=HIGH_THRESHOLD,
                        threshold_medium=MEDIUM_THRESHOLD,
                        rationale=(
                            "location_geometry；规范化区域几何在容差内一致，"
                            "自动复用规范 Location"
                        ),
                        model_reason="",
                        review_status="approved",
                    )
                )
                return EntityAlignment(
                    matched,
                    "location_geometry",
                    1.0,
                    "auto_merge",
                    1,
                )
    incoming_identity = identity_signature(
        attributes=incoming_attributes,
        entity_type=entity_type,
    )
    if incoming_identity:
        identity_match = next(
            (
                item
                for item in entities
                if identity_signature(
                    attributes=item.attributes_json or {},
                    entity_type=entity_type,
                )
                == incoming_identity
            ),
            None,
        )
        if identity_match is not None:
            checks = [
                {
                    "code": "same_type",
                    "label": "实体主类型",
                    "status": "passed",
                    "passed": True,
                    "message": "候选仅从同主类型实体中召回",
                },
                *identity_checks(
                    incoming_attributes=incoming_attributes,
                    existing_attributes=identity_match.attributes_json or {},
                    entity_type=entity_type,
                ),
            ]
            blockers = conflict_messages(checks)
            if not blockers:
                method = (
                    "location_identity"
                    if entity_type == "Location"
                    else "identity_exact"
                )
                db.add(
                    EntityResolutionDecision(
                        space_id=space_id,
                        graph_id=graph_id,
                        source_entity_id=identity_match.id,
                        selected_entity_id=identity_match.id,
                        decision="auto_merge",
                        confidence=1.0,
                        automatic=True,
                        threshold_high=HIGH_THRESHOLD,
                        threshold_medium=MEDIUM_THRESHOLD,
                        rationale=f"{method}；规范化身份字段一致，自动关联",
                        model_reason="",
                        review_status="approved",
                    )
                )
                return EntityAlignment(
                    identity_match,
                    method,
                    1.0,
                    "auto_merge",
                    1,
                )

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
        checks = [
            {
                "code": "same_type",
                "label": "实体主类型",
                "status": "passed",
                "passed": True,
                "message": "候选仅从同主类型实体中召回",
            },
            *identity_checks(
                incoming_attributes=incoming_attributes,
                existing_attributes=entity.attributes_json or {},
                entity_type=entity_type,
            ),
        ]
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
                "checks": checks,
            }
        )
    ranked.sort(key=lambda item: item["total_score"], reverse=True)
    ranked = ranked[:20]
    rerank_reason = ""
    if reranker is not None and ranked:
        try:
            from ..task_executors import llm_call_slot

            with llm_call_slot():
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
                            0.65 * float(item["total_score"])
                            + 0.35 * item["model_score"]
                        )
                ranked.sort(key=lambda item: item["total_score"], reverse=True)
        except Exception as error:
            rerank_reason = f"model_rerank_unavailable: {error}"
    best = ranked[0] if ranked else None
    best_score = float(best["total_score"]) if best else 0.0
    second_score = float(ranked[1]["total_score"]) if len(ranked) > 1 else 0.0
    margin = (
        max(0.0, best_score - second_score)
        if len(ranked) > 1
        else 1.0
        if best is not None
        else 0.0
    )
    best_blockers = conflict_messages(best["checks"]) if best else []
    status, decision_reason = entity_decision_reason(
        best_score=best_score,
        margin=margin,
        extraction_confidence=extraction_confidence,
        blockers=best_blockers,
        has_candidates=best is not None,
    )
    review_status = "approved" if status == "active" else "pending"
    thresholds = thresholds_for("entity")

    def candidate_evidence(candidate: dict[str, Any]) -> dict[str, Any]:
        candidate_blockers = conflict_messages(candidate["checks"])
        return {
            "surface": surface,
            "normalized": normalized,
            "number_only_recall": True,
            "policy": {
                "version": REVIEW_POLICY_VERSION,
                "mode": "candidate_ranking",
                "thresholds": thresholds,
                "candidate_margin": margin,
                "candidate_blockers": candidate_blockers,
                "checks": candidate["checks"],
                "score_breakdown": {
                    "lexical": candidate["lexical_score"],
                    "bm25": candidate["bm25_score"],
                    "character_hash_vector": candidate["vector_score"],
                    "phonetic": candidate["rule_score"],
                    "model": candidate["model_score"],
                    "combined": candidate["total_score"],
                },
            },
            "ranking_reason": (
                "候选按词面、BM25、字符哈希向量和拼音召回；"
                "同类型、名称相似和型号相似只能召回，不能单独触发自动合并"
            ),
        }

    if status == "auto_merge":
        entity = best["entity"]
        for rank, candidate in enumerate(ranked, start=1):
            evidence = candidate_evidence(candidate)
            evidence["resolved_surface"] = True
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
                    evidence_json=evidence,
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
                rationale=decision_reason,
                model_reason=rerank_reason,
                review_status="approved",
            )
        )
        return EntityAlignment(
            entity,
            "hybrid_auto",
            best_score,
            "auto_merge",
            len(ranked),
        )

    entity = Entity(
        space_id=space_id,
        graph_id=graph_id,
        entity_type=entity_type,
        canonical_name=surface,
        canonical_key=canonical_key,
        attributes_json={
            key: value
            for key, value in incoming_attributes.items()
            if key
            not in {
                "normalized",
                "lexicon",
                "canonical_surface",
                "lexicon_alternatives",
            }
        },
        status=status,
        confidence=best_score if best is not None else extraction_confidence,
        review_status=review_status,
    )
    db.add(entity)
    db.flush()
    cache["entities"].append(entity)
    cache["by_type"].setdefault(entity_type, []).append(entity)
    cache["canonical_index"][(entity_type, entity.canonical_key)] = entity
    cache["aliases"][entity.id] = []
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
                evidence_json=candidate_evidence(candidate),
            )
        )
    decision = (
        "extraction_auto"
        if status == "active"
        else "review"
        if status == "review"
        else "create_candidate"
    )
    decision_confidence = best_score if best is not None else extraction_confidence
    db.add(
        EntityResolutionDecision(
            space_id=space_id,
            graph_id=graph_id,
            source_entity_id=entity.id,
            selected_entity_id=best["entity"].id if best else None,
            decision=decision,
            confidence=decision_confidence,
            automatic=False,
            threshold_high=HIGH_THRESHOLD,
            threshold_medium=MEDIUM_THRESHOLD,
            rationale=decision_reason,
            model_reason=rerank_reason,
            review_status="approved" if status == "active" else "pending",
        )
    )
    db.flush()
    return EntityAlignment(
        entity,
        (
            "hybrid_review"
            if status == "review"
            else "hybrid_candidate"
            if best is not None
            else "extraction_candidate"
        ),
        decision_confidence,
        decision,
        len(ranked),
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
    cache = db.info.get(
        f"report_graph_entity_alignment:{space_id}:{graph_id}"
    )
    if cache is not None and entity.review_status == "approved":
        values = cache["aliases"].setdefault(entity.id, [])
        if surface not in values:
            values.append(surface)
        cache["alias_index"][
            (entity.entity_type, normalize_entity(surface))
        ] = entity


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
    time_granularity: str = "range",
    time_precision: str = "range",
    validity_state: str | None = None,
) -> EventAlignmentResult:
    proposed = ReportEvent(
        space_id=space_id,
        graph_id=graph_id,
        event_type=event_type,
        title=title,
        time_start=time_start,
        time_end=time_end,
        time_granularity=time_granularity,
        time_precision=time_precision,
        validity_state=(
            validity_state or ("closed" if time_end is not None else "unknown")
        ),
        location_entity_id=location_entity_id,
        participant_entity_ids=participant_entity_ids,
        attributes_json=attributes or {},
        status="active" if confidence >= 0.9 else "candidate",
        confidence=confidence,
        review_status="approved" if confidence >= 0.9 else "pending",
    )
    db.add(proposed)
    db.flush()
    candidates = ordered_models(
        db,
        select(ReportEvent).where(
            ReportEvent.space_id == space_id,
            ReportEvent.graph_id == graph_id,
            ReportEvent.event_type == event_type,
            ReportEvent.id != proposed.id,
            ReportEvent.deleted_at.is_(None),
        ),
        model=ReportEvent,
        order_by=(ReportEvent.time_start.desc(),),
        limit=30,
    )
    participants = set(participant_entity_ids)
    proposed_attributes = dict(attributes or {})
    proposed_fingerprint = str(
        proposed_attributes.get("event_fingerprint") or ""
    ).strip()
    proposed_notice_number = str(
        proposed_attributes.get("notice_number")
        or proposed_attributes.get("announce_no")
        or ""
    ).strip()
    scored_candidates: list[dict[str, Any]] = []
    legacy_candidates: list[dict[str, Any]] = []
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
        blockers: list[str] = []
        candidate_attributes = dict(candidate.attributes_json or {})
        candidate_fingerprint = str(
            candidate_attributes.get("event_fingerprint") or ""
        ).strip()
        candidate_notice_number = str(
            candidate_attributes.get("notice_number")
            or candidate_attributes.get("announce_no")
            or ""
        ).strip()
        if (
            proposed_fingerprint
            and candidate_fingerprint
            and proposed_fingerprint != candidate_fingerprint
        ):
            blockers.append("事件指纹不一致")
        elif (
            proposed_notice_number
            and candidate_notice_number
            and proposed_notice_number != candidate_notice_number
        ):
            blockers.append("公告编号不一致")
        if (
            time_start is not None
            and time_end is not None
            and candidate.time_start is not None
            and candidate.time_end is not None
            and time_score <= 0
        ):
            blockers.append("事件时间区间不重叠")
        if (
            location_entity_id
            and candidate.location_entity_id
            and location_entity_id != candidate.location_entity_id
        ):
            blockers.append("事件地点不同")
        if (
            participants
            and other_participants
            and participants.isdisjoint(other_participants)
        ):
            blockers.append("关键参与方没有交集")
        item = {
            "event": candidate,
            "score": score,
            "time_score": time_score,
            "location_score": location_score,
            "participant_score": participant_score,
            "title_score": title_score,
            "blockers": blockers,
        }
        scored_candidates.append(item)
        if (
            candidate.review_status == "approved"
            and candidate.time_start is None
            and participant_score >= 0.5
            and title_score >= 0.6
            and not blockers
        ):
            legacy_score = 0.6 * participant_score + 0.4 * title_score
            legacy_candidates.append({**item, "score": legacy_score})

    def event_rationale(
        item: dict[str, Any],
        *,
        margin: float,
        decision: str,
    ) -> str:
        blockers = list(item["blockers"])
        condition_text = (
            f"总分 {item['score']:.3f}；自动阈值 {EVENT_AUTO_THRESHOLD:.3f}；"
            f"审核阈值 {EVENT_REVIEW_THRESHOLD:.3f}；"
            f"第一候选领先 {margin:.3f}；"
            f"时间 {item['time_score']:.3f}、地点 {item['location_score']:.3f}、"
            f"参与方 {item['participant_score']:.3f}、标题 {item['title_score']:.3f}"
        )
        if blockers:
            condition_text += f"；阻断条件：{'；'.join(blockers)}"
        if decision == "auto_merge":
            condition_text += "；决定：分数、分差、抽取置信度和冲突检查均通过，自动合并"
        elif decision == "review":
            condition_text += "；决定：保留候选对齐并进入人工审核"
        return condition_text

    def merge_legacy_event(
        item: dict[str, Any],
        *,
        rationale: str,
    ) -> EventAlignmentResult:
        event = item["event"]
        event.time_start = time_start
        event.time_end = time_end
        event.time_granularity = time_granularity
        event.time_precision = time_precision
        event.validity_state = validity_state or (
            "closed" if time_end is not None else "unknown"
        )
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

    if legacy_candidates:
        legacy_candidates.sort(key=lambda item: item["score"], reverse=True)
        best_legacy = legacy_candidates[0]
        legacy_margin = (
            best_legacy["score"] - legacy_candidates[1]["score"]
            if len(legacy_candidates) > 1
            else 1.0
        )
        auto_legacy = (
            allow_auto_merge
            and confidence >= EVENT_EXTRACTION_AUTO_THRESHOLD
            and best_legacy["score"] >= EVENT_AUTO_THRESHOLD
            and legacy_margin >= EVENT_AUTO_MIN_MARGIN
            and not best_legacy["blockers"]
        )
        rationale = event_rationale(
            best_legacy,
            margin=legacy_margin,
            decision="auto_merge" if auto_legacy else "review",
        )
        if auto_legacy:
            return merge_legacy_event(best_legacy, rationale=rationale)
        alignment = EventAlignment(
            space_id=space_id,
            graph_id=graph_id,
            source_event_id=proposed.id,
            target_event_id=best_legacy["event"].id,
            same_event=True,
            method="legacy_review_policy_v1",
            score=float(best_legacy["score"]),
            rationale=rationale,
            review_status="pending",
        )
        db.add(alignment)
        db.flush()
        db.add(
            EventAlignmentEvidence(
                alignment_id=alignment.id,
                evidence_id=evidence_id,
            )
        )
        proposed.status = "review"
        proposed.review_status = "pending"
        return EventAlignmentResult(
            proposed,
            alignment,
            False,
            rationale,
        )

    if not scored_candidates:
        return EventAlignmentResult(
            proposed,
            None,
            False,
            "未发现足够相似的历史事件",
        )
    scored_candidates.sort(key=lambda item: item["score"], reverse=True)
    eligible_candidates = [
        item for item in scored_candidates if not item["blockers"]
    ]
    if not eligible_candidates:
        blockers_text = "；".join(
            sorted(
                {
                    blocker
                    for item in scored_candidates
                    for blocker in item["blockers"]
                }
            )
        )
        return EventAlignmentResult(
            proposed,
            None,
            False,
            f"历史事件候选存在硬阻断条件：{blockers_text}",
        )
    best_candidate = eligible_candidates[0]
    score = float(best_candidate["score"])
    if score < EVENT_REVIEW_THRESHOLD:
        return EventAlignmentResult(
            proposed,
            None,
            False,
            (
                f"最高分 {score:.3f} 低于事件审核阈值 "
                f"{EVENT_REVIEW_THRESHOLD:.3f}，未建立事件对齐候选"
            ),
        )
    margin = (
        score - float(eligible_candidates[1]["score"])
        if len(eligible_candidates) > 1
        else 1.0
    )
    auto_merge = (
        allow_auto_merge
        and confidence >= EVENT_EXTRACTION_AUTO_THRESHOLD
        and score >= EVENT_AUTO_THRESHOLD
        and margin >= EVENT_AUTO_MIN_MARGIN
    )
    rationale = event_rationale(
        best_candidate,
        margin=margin,
        decision="auto_merge" if auto_merge else "review",
    )
    event = best_candidate["event"]
    alignment = EventAlignment(
        space_id=space_id,
        graph_id=graph_id,
        source_event_id=proposed.id,
        target_event_id=event.id,
        same_event=True,
        method="hybrid_review_policy_v1",
        score=score,
        rationale=rationale,
        review_status="approved" if auto_merge else "pending",
    )
    db.add(alignment)
    db.flush()
    db.add(
        EventAlignmentEvidence(
            alignment_id=alignment.id,
            evidence_id=evidence_id,
        )
    )
    if not auto_merge:
        proposed.status = "review"
        proposed.review_status = "pending"
        return EventAlignmentResult(
            proposed,
            alignment,
            False,
            rationale,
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
    event.time_precision = time_precision
    event.validity_state = validity_state or (
        "closed" if event.time_end is not None else "unknown"
    )
    event.attributes_json = {
        **(event.attributes_json or {}),
        **(attributes or {}),
    }
    proposed.status = "merged"
    proposed.review_status = "approved"
    return EventAlignmentResult(event, alignment, True, rationale)
