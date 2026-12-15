# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
import json
import time
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
from sqlalchemy import delete, select
from sqlalchemy.orm import Session
import yaml

from ..models import utc_now
from .lexicon import is_derived_state_predicate
from .models import (
    Assertion,
    AssertionEvidence,
    AssertionRelationMention,
    Entity,
    Evidence,
    ExtractionRuleProfile,
    Predicate,
    RelationMention,
    ReportDerivedState,
)


DERIVATION_RULE_FORMAT = "derivation-v1"
DERIVATION_SCHEMA_VERSION = "1"
DERIVATION_MAX_DEPTH = 8
DERIVATION_MAX_RULES = 50
DERIVATION_MAX_CONTENT_BYTES = 256 * 1024
DERIVATION_TIME_BUDGET_SECONDS = 2.0


class DerivationRuleError(ValueError):
    pass


class DerivationRelationCondition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    predicate: str = Field(min_length=1, max_length=120)
    target_type: str | None = Field(default=None, max_length=64)
    within_hours: int | None = Field(default=None, ge=1, le=24 * 365)
    min_count: int = Field(default=1, ge=1, le=100)


class DerivationDerivedCondition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rule_id: str = Field(min_length=1, max_length=80)
    target_state: str | None = Field(default=None, max_length=120)
    within_hours: int | None = Field(default=None, ge=1, le=24 * 365)


class DerivationAttributeCondition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    field: str = Field(min_length=1, max_length=120)
    operator: Literal[">=", ">", "<=", "<", "==", "!="] = ">="
    value: float


class DerivationRuleSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1, max_length=80)
    target_state: str = Field(min_length=1, max_length=120)
    title_template: str = Field(default="{subject}{target_state}", max_length=240)
    subject_types: list[str] = Field(default_factory=list)
    required_relations: list[DerivationRelationCondition] = Field(default_factory=list)
    forbidden_relations: list[DerivationRelationCondition] = Field(default_factory=list)
    required_derived_states: list[DerivationDerivedCondition] = Field(
        default_factory=list,
        max_length=20,
    )
    attribute_conditions: list[DerivationAttributeCondition] = Field(
        default_factory=list,
        max_length=20,
    )
    min_required: int | None = Field(default=None, ge=0)
    confidence: float = Field(default=0.75, ge=0.0, le=1.0)
    valid_hours: int = Field(default=24, ge=1, le=24 * 365)
    explanation_template: str = Field(default="", max_length=2000)
    enabled: bool = True

    @field_validator("subject_types")
    @classmethod
    def validate_subject_types(cls, values: list[str]) -> list[str]:
        allowed = {
            "Person",
            "Organization",
            "Country",
            "Location",
            "Facility",
            "Equipment",
        }
        normalized = [item.strip() for item in values if item.strip()]
        invalid = [item for item in normalized if item not in allowed]
        if invalid:
            raise ValueError(f"不支持的实体类型：{', '.join(invalid)}")
        return normalized

    def model_post_init(self, __context: Any) -> None:
        if (
            not self.required_relations
            and not self.forbidden_relations
            and not self.required_derived_states
            and not self.attribute_conditions
        ):
            raise ValueError("推导规则至少需要一个关系、属性或前置推导状态条件")
        if self.min_required is not None and self.min_required > len(self.required_relations):
            raise ValueError("min_required 不能大于 required_relations 数量")


class DerivationRuleDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: str = DERIVATION_SCHEMA_VERSION
    kind: Literal["derivation"] = "derivation"
    name: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=2000)
    max_depth: int = Field(default=DERIVATION_MAX_DEPTH, ge=1, le=DERIVATION_MAX_DEPTH)
    rules: list[DerivationRuleSpec] = Field(default_factory=list, max_length=DERIVATION_MAX_RULES)

    def model_post_init(self, __context: Any) -> None:
        if not self.rules:
            raise ValueError("推导规则文件至少需要一条 rules")
        ids = [item.id for item in self.rules]
        if len(ids) != len(set(ids)):
            raise ValueError("推导规则 id 不能重复")
        rule_ids = set(ids)
        dependencies: dict[str, list[str]] = {}
        for rule in self.rules:
            refs = [item.rule_id for item in rule.required_derived_states]
            invalid = [item for item in refs if item not in rule_ids]
            if invalid:
                raise ValueError(
                    f"规则 {rule.id} 引用了不存在的推导规则：{', '.join(invalid)}"
                )
            if rule.id in refs:
                raise ValueError(f"规则 {rule.id} 不能依赖自身")
            dependencies[rule.id] = refs

        visiting: set[str] = set()
        visited: set[str] = set()
        depths: dict[str, int] = {}

        def visit(rule_id: str) -> int:
            if rule_id in visiting:
                raise ValueError(f"推导规则存在循环依赖：{rule_id}")
            if rule_id in visited:
                return depths[rule_id]
            visiting.add(rule_id)
            depth = 1
            for dependency in dependencies.get(rule_id, []):
                depth = max(depth, visit(dependency) + 1)
            visiting.remove(rule_id)
            visited.add(rule_id)
            depths[rule_id] = depth
            return depth

        longest = max((visit(rule.id) for rule in self.rules), default=1)
        if longest > self.max_depth:
            raise ValueError(
                f"推导依赖深度 {longest} 超过规则允许的 max_depth={self.max_depth}"
            )


@dataclass(frozen=True)
class CompiledDerivationRule:
    document: DerivationRuleDocument
    normalized_content: str
    checksum: str
    metadata: dict[str, Any]

    def rule_checksum(self, rule_id: str) -> str:
        return sha256(
            f"{self.checksum}\0{rule_id}".encode("utf-8")
        ).hexdigest()


def parse_derivation_rule_document(
    content: bytes | str,
    *,
    file_name: str = "",
) -> tuple[DerivationRuleDocument, str]:
    raw = content if isinstance(content, bytes) else content.encode("utf-8")
    if len(raw) > DERIVATION_MAX_CONTENT_BYTES:
        raise DerivationRuleError("推导规则文件过大")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as error:
        raise DerivationRuleError("推导规则文件必须使用 UTF-8 编码") from error
    try:
        payload = yaml.safe_load(text)
    except yaml.YAMLError as error:
        raise DerivationRuleError(f"无法解析推导规则文件：{error}") from error
    if not isinstance(payload, dict):
        raise DerivationRuleError("推导规则文件顶层必须是对象")
    if not payload.get("name") and file_name:
        payload["name"] = file_name
    try:
        document = DerivationRuleDocument.model_validate(payload)
    except ValidationError as error:
        raise DerivationRuleError(str(error)) from error
    normalized = json.dumps(
        document.model_dump(mode="json"),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return document, normalized


def compile_derivation_rule(
    content: bytes | str,
    *,
    file_name: str = "",
) -> CompiledDerivationRule:
    document, normalized = parse_derivation_rule_document(content, file_name=file_name)
    checksum = sha256(normalized.encode("utf-8")).hexdigest()
    metadata = {
        "rule_format": DERIVATION_RULE_FORMAT,
        "schema_version": document.schema_version,
        "kind": "derivation",
        "no_agent_compatible": False,
        "application_mode": "derived_state",
        "rule_count": len(document.rules),
        "max_depth": document.max_depth,
    }
    return CompiledDerivationRule(
        document=document,
        normalized_content=normalized,
        checksum=checksum,
        metadata=metadata,
    )


def looks_like_derivation_rule(content: bytes | str) -> bool:
    raw = content if isinstance(content, bytes) else content.encode("utf-8")
    try:
        payload = yaml.safe_load(raw.decode("utf-8"))
    except Exception:
        return False
    return isinstance(payload, dict) and (
        payload.get("kind") == "derivation"
        or str(payload.get("rule_format") or "") == DERIVATION_RULE_FORMAT
    )


def _ordered_rules(
    document: DerivationRuleDocument,
) -> list[tuple[DerivationRuleSpec, int]]:
    by_id = {rule.id: rule for rule in document.rules}
    depths: dict[str, int] = {}

    def depth(rule_id: str) -> int:
        if rule_id in depths:
            return depths[rule_id]
        rule = by_id[rule_id]
        value = 1
        for dependency in rule.required_derived_states:
            value = max(value, depth(dependency.rule_id) + 1)
        depths[rule_id] = value
        return value

    ordered = sorted(
        ((rule, depth(rule.id)) for rule in document.rules),
        key=lambda item: (item[1], item[0].id),
    )
    return ordered


def derivation_rule_example(rule_format: str = "yaml") -> dict[str, str]:
    example = {
        "schema_version": DERIVATION_SCHEMA_VERSION,
        "kind": "derivation",
        "name": "出港准备状态示例",
        "description": "根据驻泊与补给状态推导准备出港，不写成抽取关系。",
        "max_depth": 1,
        "rules": [
            {
                "id": "departure-readiness",
                "target_state": "准备出港",
                "title_template": "{subject}准备出港",
                "subject_types": ["Equipment"],
                "required_relations": [
                    {"predicate": "驻泊", "within_hours": 72},
                    {"predicate": "补给", "within_hours": 24},
                ],
                "forbidden_relations": [
                    {"predicate": "出发", "within_hours": 6},
                ],
                "confidence": 0.78,
                "valid_hours": 6,
                "explanation_template": "满足驻泊和补给条件，且近期没有出发事实。",
            }
        ],
    }
    if rule_format == "json":
        return {
            "filename": "report-derivation-rules.example.json",
            "content": json.dumps(example, ensure_ascii=False, indent=2),
        }
    return {
        "filename": "report-derivation-rules.example.yaml",
        "content": yaml.safe_dump(example, allow_unicode=True, sort_keys=False),
    }


def compile_rule_metadata_to_derivation(
    db: Session,
    *,
    space_id: str,
    rule_metadata: dict[str, Any],
) -> CompiledDerivationRule | None:
    if str(rule_metadata.get("source") or "") != "user":
        return None
    profile_id = str(rule_metadata.get("profile_id") or "").strip()
    if not profile_id:
        return None
    snapshot_content = str(rule_metadata.get("content") or "")
    if snapshot_content:
        if str(rule_metadata.get("rule_format") or "") != DERIVATION_RULE_FORMAT:
            return None
        compiled = compile_derivation_rule(
            snapshot_content,
            file_name=str(rule_metadata.get("file_name") or ""),
        )
    else:
        profile = db.get(ExtractionRuleProfile, profile_id)
        if profile is None or profile.space_id != space_id:
            return None
        if str((profile.metadata_json or {}).get("rule_format") or "") != DERIVATION_RULE_FORMAT:
            return None
        compiled = compile_derivation_rule(profile.content, file_name=profile.file_name)
    expected = str(rule_metadata.get("checksum") or "")
    if expected and expected != compiled.checksum:
        raise DerivationRuleError("动态推导规则校验值发生变化，拒绝执行")
    return compiled


def _relation_matches(
    assertion: Assertion,
    predicate_name: str,
    target_entity: Entity | None,
    condition: DerivationRelationCondition,
    *,
    now: datetime,
) -> bool:
    if predicate_name.strip() != condition.predicate.strip():
        return False
    if condition.target_type and (
        target_entity is None or target_entity.entity_type != condition.target_type
    ):
        return False
    if condition.within_hours is not None:
        reference = assertion.occurred_at or assertion.valid_from or assertion.created_at
        if reference is None or (now - reference) > timedelta(hours=condition.within_hours):
            return False
    return True


def _attribute_matches(
    entity: Entity,
    condition: DerivationAttributeCondition,
) -> bool:
    value: Any = entity.attributes_json or {}
    for part in condition.field.split("."):
        if not isinstance(value, dict) or part not in value:
            return False
        value = value[part]
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return False
    target = float(condition.value)
    return {
        ">=": numeric >= target,
        ">": numeric > target,
        "<=": numeric <= target,
        "<": numeric < target,
        "==": numeric == target,
        "!=": numeric != target,
    }[condition.operator]


def _derived_state_payload(
    state: ReportDerivedState,
    subject_name: str,
) -> dict[str, Any]:
    return {
        "id": state.id,
        "space_id": state.space_id,
        "graph_id": state.graph_id,
        "subject_entity_id": state.subject_entity_id,
        "subject_name": subject_name,
        "state_type": state.state_type,
        "title": state.title,
        "status": state.status,
        "review_status": state.review_status,
        "confidence": state.confidence,
        "valid_from": state.valid_from.isoformat() if state.valid_from else "",
        "valid_to": state.valid_to.isoformat() if state.valid_to else "",
        "expires_at": state.expires_at.isoformat() if state.expires_at else "",
        "rule_profile_id": state.rule_profile_id,
        "rule_version": state.rule_version,
        "rule_checksum": state.rule_checksum,
        "input_fact_ids": list(state.input_fact_ids or []),
        "input_fact_versions": dict(state.input_fact_versions or {}),
        "evidence_ids": list(state.evidence_ids or []),
        "explanation": state.explanation,
        "calculated_at": state.calculated_at.isoformat() if state.calculated_at else "",
    }


def recompute_derived_states(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    profile_ids: set[str] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    current_time = now or utc_now()
    profiles = list(
        db.scalars(
            select(ExtractionRuleProfile).where(
                ExtractionRuleProfile.space_id == space_id,
                ExtractionRuleProfile.active.is_(True),
            )
        ).all()
    )
    compiled_profiles: list[tuple[ExtractionRuleProfile, CompiledDerivationRule]] = []
    warnings: list[dict[str, str]] = []
    for profile in profiles:
        if profile_ids is not None and profile.id not in profile_ids:
            continue
        if str((profile.metadata_json or {}).get("rule_format") or "") != DERIVATION_RULE_FORMAT:
            continue
        try:
            compiled_profiles.append(
                (profile, compile_derivation_rule(profile.content, file_name=profile.file_name))
            )
        except Exception as error:
            warnings.append(
                {
                    "profile_id": profile.id,
                    "message": f"{type(error).__name__}: {error}",
                }
            )

    if not compiled_profiles:
        return {
            "evaluated": 0,
            "created": 0,
            "updated": 0,
            "withdrawn": 0,
            "expired": 0,
            "warnings": warnings,
        }

    entities = list(
        db.scalars(
            select(Entity).where(
                Entity.space_id == space_id,
                Entity.graph_id == graph_id,
                Entity.deleted_at.is_(None),
            )
        ).all()
    )
    entity_by_id = {item.id: item for item in entities}
    rows = list(
        db.execute(
            select(Assertion, Predicate.canonical_name)
            .join(Predicate, Predicate.id == Assertion.predicate_id)
            .where(
                Assertion.space_id == space_id,
                Assertion.graph_id == graph_id,
                Assertion.status == "published",
                Assertion.deleted_at.is_(None),
            )
        ).all()
    )
    assertions_by_subject: dict[str, list[tuple[Assertion, str]]] = {}
    for assertion, predicate_name in rows:
        assertions_by_subject.setdefault(assertion.subject_entity_id, []).append(
            (assertion, predicate_name)
        )

    existing_states = list(
        db.scalars(
            select(ReportDerivedState).where(
                ReportDerivedState.space_id == space_id,
                ReportDerivedState.graph_id == graph_id,
                ReportDerivedState.deleted_at.is_(None),
            )
        ).all()
    )
    state_by_key = {item.derivation_key: item for item in existing_states}
    created = updated = evaluated = 0
    satisfied_keys: set[str] = set()
    profile_rule_prefixes: dict[str, set[str]] = {}
    produced: dict[
        str,
        list[tuple[ReportDerivedState, list[str], list[str], datetime]],
    ] = {}
    evaluation_started = time.monotonic()
    budget_exceeded = False

    for profile, compiled in compiled_profiles:
        if budget_exceeded:
            break
        profile_rule_prefixes.setdefault(profile.id, set())
        for rule, depth in _ordered_rules(compiled.document):
            if budget_exceeded:
                break
            if not rule.enabled or depth > compiled.document.max_depth:
                continue
            subjects = [
                entity
                for entity in entities
                if entity.status == "active"
                and entity.review_status == "approved"
                and (not rule.subject_types or entity.entity_type in rule.subject_types)
            ]
            for subject in subjects:
                if time.monotonic() - evaluation_started >= DERIVATION_TIME_BUDGET_SECONDS:
                    budget_exceeded = True
                    warnings.append(
                        {
                            "profile_id": profile.id,
                            "message": (
                                "动态推导超过单轮时间预算，已停止继续扩展；"
                                "已完成部分保持幂等，可在压力降低后重算。"
                            ),
                        }
                    )
                    break
                evaluated += 1
                facts = assertions_by_subject.get(subject.id, [])
                matched_assertions: list[Assertion] = []
                matched_condition_count = 0
                for condition in rule.required_relations:
                    matches = [
                        assertion
                        for assertion, predicate_name in facts
                        if _relation_matches(
                            assertion,
                            predicate_name,
                            entity_by_id.get(assertion.object_entity_id or ""),
                            condition,
                            now=current_time,
                        )
                    ]
                    if len(matches) >= condition.min_count:
                        matched_condition_count += 1
                        matched_assertions.extend(matches)
                required_count = (
                    len(rule.required_relations)
                    if rule.min_required is None
                    else rule.min_required
                )
                if matched_condition_count < required_count:
                    continue
                if not all(
                    _attribute_matches(subject, condition)
                    for condition in rule.attribute_conditions
                ):
                    continue
                if any(
                    int(item.contradict_count or 0) > 0
                    and int(item.support_count or 0) <= int(item.contradict_count or 0)
                    for item in matched_assertions
                ):
                    continue
                forbidden_hit = any(
                    _relation_matches(
                        assertion,
                        predicate_name,
                        entity_by_id.get(assertion.object_entity_id or ""),
                        forbidden,
                        now=current_time,
                    )
                    for forbidden in rule.forbidden_relations
                    for assertion, predicate_name in facts
                )
                if forbidden_hit:
                    continue

                dependency_fact_ids: list[str] = []
                dependency_evidence_ids: list[str] = []
                dependency_valid_times: list[datetime] = []
                dependency_fact_versions: dict[str, int] = {}
                dependencies_satisfied = True
                for dependency in rule.required_derived_states:
                    candidates = produced.get(
                        f"{profile.id}\0{dependency.rule_id}\0{subject.id}",
                        [],
                    )
                    matched_dependencies = [
                        item
                        for item in candidates
                        if (
                            not dependency.target_state
                            or item[0].state_type == dependency.target_state
                        )
                        and (
                            dependency.within_hours is None
                            or (
                                current_time - item[3]
                            ) <= timedelta(hours=dependency.within_hours)
                        )
                    ]
                    if not matched_dependencies:
                        dependencies_satisfied = False
                        break
                    for state, state_fact_ids, state_evidence_ids, valid_time in matched_dependencies:
                        dependency_fact_ids.extend(state_fact_ids)
                        dependency_evidence_ids.extend(state_evidence_ids)
                        dependency_valid_times.append(valid_time)
                        dependency_fact_versions.update(
                            dict(state.input_fact_versions or {})
                        )
                if not dependencies_satisfied:
                    continue

                input_fact_ids = sorted(
                    {
                        *(item.id for item in matched_assertions),
                        *dependency_fact_ids,
                    }
                )
                input_fact_versions = {
                    **dependency_fact_versions,
                    **{
                        item.id: int(item.version or 1)
                        for item in matched_assertions
                    },
                }
                if not input_fact_ids:
                    continue
                reference_times = [
                    item.occurred_at or item.valid_from or item.created_at
                    for item in matched_assertions
                ]
                reference_times.extend(dependency_valid_times)
                valid_from = max(
                    (item for item in reference_times if item is not None),
                    default=current_time,
                )
                expires_at = current_time + timedelta(hours=rule.valid_hours)
                rule_checksum = compiled.rule_checksum(rule.id)
                derivation_key = sha256(
                    "\0".join(
                        (
                            space_id,
                            graph_id,
                            subject.id,
                            rule.target_state,
                            rule.id,
                            profile.id,
                            rule_checksum,
                            valid_from.isoformat(),
                        )
                    ).encode("utf-8")
                ).hexdigest()
                satisfied_keys.add(derivation_key)
                profile_rule_prefixes[profile.id].add(derivation_key)
                title = rule.title_template.format(
                    subject=subject.canonical_name,
                    target_state=rule.target_state,
                )
                explanation = rule.explanation_template or (
                    f"满足 {len(matched_assertions)} 条基础事实"
                    f"{f'、{len(rule.required_derived_states)} 条前置推导' if rule.required_derived_states else ''}，"
                    f"推导状态“{rule.target_state}”。"
                )
                base_evidence_ids = (
                    list(
                        db.scalars(
                            select(AssertionEvidence.evidence_id).where(
                                AssertionEvidence.assertion_id.in_(
                                    [item.id for item in matched_assertions]
                                )
                            )
                        ).all()
                    )
                    if matched_assertions
                    else []
                )
                evidence_ids = sorted(
                    {
                        *base_evidence_ids,
                        *dependency_evidence_ids,
                    }
                )
                state = state_by_key.get(derivation_key)
                confidence = rule.confidence
                if state is None:
                    state = ReportDerivedState(
                        space_id=space_id,
                        graph_id=graph_id,
                        subject_entity_id=subject.id,
                        state_type=rule.target_state,
                        title=title,
                        derivation_key=derivation_key,
                        status="inferred",
                        review_status="pending",
                        confidence=confidence,
                        valid_from=valid_from,
                        valid_to=expires_at,
                        expires_at=expires_at,
                        rule_profile_id=profile.id,
                        rule_version=profile.version,
                        rule_checksum=rule_checksum,
                        input_fact_ids=input_fact_ids,
                        input_fact_versions=input_fact_versions,
                        evidence_ids=evidence_ids,
                        explanation=explanation,
                        calculated_at=current_time,
                    )
                    db.add(state)
                    state_by_key[derivation_key] = state
                    created += 1
                else:
                    state.title = title
                    state.status = "inferred"
                    state.confidence = confidence
                    state.valid_from = valid_from
                    state.valid_to = expires_at
                    state.expires_at = expires_at
                    state.rule_version = profile.version
                    state.rule_checksum = rule_checksum
                    state.input_fact_ids = input_fact_ids
                    state.input_fact_versions = input_fact_versions
                    state.evidence_ids = evidence_ids
                    state.explanation = explanation
                    state.calculated_at = current_time
                    state.deleted_at = None
                    updated += 1
                produced.setdefault(
                    f"{profile.id}\0{rule.id}\0{subject.id}",
                    [],
                ).append(
                    (
                        state,
                        input_fact_ids,
                        evidence_ids,
                        valid_from,
                    )
                )

    withdrawn = expired = 0
    for state in existing_states:
        if state.derivation_key in satisfied_keys:
            continue
        if state.status in {"withdrawn", "rejected", "expired"}:
            continue
        if state.expires_at is not None and state.expires_at <= current_time:
            state.status = "expired"
            expired += 1
        else:
            state.status = "withdrawn"
            withdrawn += 1
        state.calculated_at = current_time

    db.flush()
    return {
        "evaluated": evaluated,
        "created": created,
        "updated": updated,
        "withdrawn": withdrawn,
        "expired": expired,
        "warnings": warnings,
    }


def list_derived_states(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    status: str = "",
    subject_entity_id: str = "",
    limit: int = 200,
) -> list[dict[str, Any]]:
    query = (
        select(ReportDerivedState, Entity.canonical_name)
        .join(Entity, Entity.id == ReportDerivedState.subject_entity_id)
        .where(
            ReportDerivedState.space_id == space_id,
            ReportDerivedState.graph_id == graph_id,
            ReportDerivedState.deleted_at.is_(None),
        )
    )
    if status:
        query = query.where(ReportDerivedState.status == status)
    if subject_entity_id:
        query = query.where(ReportDerivedState.subject_entity_id == subject_entity_id)
    rows = db.execute(
        query.order_by(ReportDerivedState.calculated_at.desc()).limit(max(1, min(limit, 1000)))
    ).all()
    return [
        _derived_state_payload(state, subject_name)
        for state, subject_name in rows
    ]


def cleanup_derived_relations(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "",
    apply: bool = False,
) -> dict[str, Any]:
    query = (
        select(RelationMention, Evidence)
        .join(Evidence, Evidence.id == RelationMention.evidence_id)
        .where(RelationMention.space_id == space_id)
    )
    if graph_id:
        query = query.join(
            AssertionRelationMention,
            AssertionRelationMention.relation_mention_id == RelationMention.id,
            isouter=True,
        ).join(
            Assertion,
            Assertion.id == AssertionRelationMention.assertion_id,
            isouter=True,
        ).where(Assertion.graph_id == graph_id)
    candidates: list[dict[str, Any]] = []
    affected_assertions: dict[str, Assertion] = {}
    for relation, evidence in db.execute(query).all():
        predicate_is_derived = is_derived_state_predicate(relation.predicate_raw)
        quote_is_derived = is_derived_state_predicate(evidence.quote)
        mapped_action_relation = relation.canonical_predicate in {
            "出发",
            "调动",
        }
        if not (
            predicate_is_derived
            or (quote_is_derived and mapped_action_relation)
        ):
            continue
        assertion_ids = list(
            db.scalars(
                select(AssertionRelationMention.assertion_id).where(
                    AssertionRelationMention.relation_mention_id == relation.id
                )
            ).all()
        )
        assertion_states: list[dict[str, Any]] = []
        for assertion_id in assertion_ids:
            assertion = db.get(Assertion, assertion_id)
            if assertion is not None:
                assertion_states.append(
                    {
                        "assertion_id": assertion.id,
                        "previous_status": assertion.status,
                        "previous_graph_sync_status": assertion.graph_sync_status,
                        "previous_version": int(assertion.version or 1),
                    }
                )
        candidates.append(
            {
                "relation_mention_id": relation.id,
                "predicate_raw": relation.predicate_raw,
                "canonical_predicate": relation.canonical_predicate,
                "previous_status": relation.status,
                "evidence_id": evidence.id,
                "evidence_quote": evidence.quote[:240],
                "assertion_ids": assertion_ids,
                "assertion_states": assertion_states,
            }
        )
        for assertion_id in assertion_ids:
            assertion = db.get(Assertion, assertion_id)
            if assertion is not None:
                affected_assertions[assertion.id] = assertion
        if apply:
            relation.status = "withdrawn"
            relation.canonical_predicate = ""
    if apply:
        for assertion in affected_assertions.values():
            assertion.status = "withdrawn"
            assertion.graph_sync_status = "pending"
            assertion.version = int(assertion.version or 1) + 1
        db.flush()
    return {
        "applied": apply,
        "candidate_count": len(candidates),
        "assertion_count": len(affected_assertions),
        "candidates": candidates,
    }


def restore_derived_relations(
    db: Session,
    *,
    candidates: list[dict[str, Any]],
) -> dict[str, Any]:
    """Restore a previous cleanup using the mapping emitted by dry-run/apply."""
    restored_relations = 0
    restored_assertions = 0
    for candidate in candidates:
        relation_id = str(candidate.get("relation_mention_id") or "")
        relation = db.get(RelationMention, relation_id) if relation_id else None
        if relation is not None:
            relation.status = str(candidate.get("previous_status") or "review")
            relation.canonical_predicate = str(
                candidate.get("canonical_predicate") or ""
            )
            relation.predicate_raw = str(
                candidate.get("predicate_raw") or relation.predicate_raw
            )
            restored_relations += 1
        for item in candidate.get("assertion_states") or []:
            if not isinstance(item, dict):
                continue
            assertion = db.get(Assertion, str(item.get("assertion_id") or ""))
            if assertion is None:
                continue
            assertion.status = str(item.get("previous_status") or "review")
            assertion.graph_sync_status = "pending"
            assertion.version = int(assertion.version or 1) + 1
            restored_assertions += 1
    db.flush()
    return {
        "restored_relations": restored_relations,
        "restored_assertions": restored_assertions,
    }
