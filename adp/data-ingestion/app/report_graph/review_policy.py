from __future__ import annotations

import json
from hashlib import sha256
from typing import Any, Iterable
from unicodedata import normalize as unicode_normalize


REVIEW_POLICY_VERSION = "report-alignment-review-v1"

ENTITY_AUTO_THRESHOLD = 0.95
ENTITY_REVIEW_THRESHOLD = 0.72
ENTITY_AUTO_MIN_MARGIN = 0.08
ENTITY_EXTRACTION_AUTO_THRESHOLD = 0.90

EVENT_AUTO_THRESHOLD = 0.95
EVENT_REVIEW_THRESHOLD = 0.78
EVENT_AUTO_MIN_MARGIN = 0.08
EVENT_EXTRACTION_AUTO_THRESHOLD = 0.90

ASSERTION_AUTO_THRESHOLD = 0.90
ASSERTION_REVIEW_THRESHOLD = 0.72


IDENTITY_FIELD_GROUPS: dict[str, tuple[str, set[str]]] = {
    "instance_identifier": (
        "装备/设施实例编号",
        {
            "instance_identifier",
            "instance_id",
            "identifier",
            "asset_number",
            "hull_number",
            "tail_number",
            "vehicle_number",
            "site_number",
            "position_number",
            "mmsi",
            "imo",
            "callsign",
            "call_sign",
            "舷号",
            "尾号",
            "车号",
            "资产号",
            "阵地号",
            "设施号",
            "呼号",
        },
    ),
    "affiliation": (
        "所属部队/军种",
        {
            "affiliation",
            "operator_unit",
            "operator_unit_id",
            "unit",
            "unit_id",
            "service_branch",
            "military_branch",
            "所属部队",
            "部队",
            "军种",
            "力量",
        },
    ),
    "country": (
        "国家",
        {
            "country",
            "country_id",
            "nation",
            "state",
            "国家",
        },
    ),
    "business_role": (
        "装备/设施业务角色",
        {
            "business_role",
            "equipment_role",
            "facility_role",
            "role",
            "role_type",
            "业务角色",
            "设施类型",
            "装备角色",
        },
    ),
    "location_identity": (
        "地点几何身份",
        {
            "location_identity",
            "canonical_geometry_hash",
        },
    ),
}

COORDINATE_FIELDS = {
    "coordinate",
    "coordinates",
    "geo",
    "geometry",
    "lat_lon",
    "location",
    "position",
    "经纬度",
    "坐标",
}


def thresholds_for(policy_type: str) -> dict[str, float | str]:
    if policy_type == "entity":
        return {
            "version": REVIEW_POLICY_VERSION,
            "auto": ENTITY_AUTO_THRESHOLD,
            "review": ENTITY_REVIEW_THRESHOLD,
            "min_margin": ENTITY_AUTO_MIN_MARGIN,
            "extraction_auto": ENTITY_EXTRACTION_AUTO_THRESHOLD,
        }
    if policy_type == "event":
        return {
            "version": REVIEW_POLICY_VERSION,
            "auto": EVENT_AUTO_THRESHOLD,
            "review": EVENT_REVIEW_THRESHOLD,
            "min_margin": EVENT_AUTO_MIN_MARGIN,
            "extraction_auto": EVENT_EXTRACTION_AUTO_THRESHOLD,
        }
    return {
        "version": REVIEW_POLICY_VERSION,
        "auto": ASSERTION_AUTO_THRESHOLD,
        "review": ASSERTION_REVIEW_THRESHOLD,
    }


def _normalize(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, (dict, list, tuple, set)):
        value = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            default=str,
        )
    normalized = unicode_normalize("NFKC", str(value)).strip().lower()
    return "".join(
        character
        for character in normalized
        if character.isalnum() or "\u4e00" <= character <= "\u9fff"
    )


def _iter_attribute_values(
    attributes: dict[str, Any] | None,
    *,
    prefix: str = "",
) -> Iterable[tuple[str, Any]]:
    if not isinstance(attributes, dict):
        return
    for raw_key, value in attributes.items():
        key = str(raw_key)
        normalized_key = _normalize(key)
        if isinstance(value, dict):
            yield key, value
            yield from _iter_attribute_values(value, prefix=key)
            continue
        if isinstance(value, (list, tuple, set)):
            for item in value:
                if isinstance(item, dict):
                    yield from _iter_attribute_values(item, prefix=key)
                else:
                    yield key, item
            continue
        if prefix and key == prefix:
            yield key, value
        else:
            yield key, value
        if normalized_key and normalized_key != key:
            yield normalized_key, value


def _field_values(
    attributes: dict[str, Any] | None,
    fields: set[str],
) -> set[str]:
    normalized_fields = {_normalize(field) for field in fields}
    values: set[str] = set()
    for key, value in _iter_attribute_values(attributes):
        if _normalize(key) not in normalized_fields:
            continue
        normalized_value = _normalize(value)
        if normalized_value:
            values.add(normalized_value)
    return values


def identity_checks(
    *,
    incoming_attributes: dict[str, Any] | None,
    existing_attributes: dict[str, Any] | None,
    entity_type: str,
) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    for code, (label, fields) in IDENTITY_FIELD_GROUPS.items():
        incoming = _field_values(incoming_attributes, fields)
        existing = _field_values(existing_attributes, fields)
        if not incoming or not existing:
            checks.append(
                {
                    "code": code,
                    "label": label,
                    "status": "unavailable",
                    "passed": True,
                    "message": "至少一方缺少该字段，不能据此自动合并",
                    "incoming": sorted(incoming),
                    "existing": sorted(existing),
                }
            )
            continue
        conflict = incoming.isdisjoint(existing)
        checks.append(
            {
                "code": code,
                "label": label,
                "status": "conflict" if conflict else "passed",
                "passed": not conflict,
                "message": (
                    f"{label}明确不同，禁止自动合并" if conflict else f"{label}一致"
                ),
                "incoming": sorted(incoming),
                "existing": sorted(existing),
            }
        )
    if entity_type == "Facility":
        incoming = _field_values(incoming_attributes, COORDINATE_FIELDS)
        existing = _field_values(existing_attributes, COORDINATE_FIELDS)
        if not incoming or not existing:
            checks.append(
                {
                    "code": "fixed_coordinates",
                    "label": "固定设施坐标",
                    "status": "unavailable",
                    "passed": True,
                    "message": "至少一方缺少坐标，不能据此自动合并",
                    "incoming": sorted(incoming),
                    "existing": sorted(existing),
                }
            )
        else:
            conflict = incoming.isdisjoint(existing)
            checks.append(
                {
                    "code": "fixed_coordinates",
                    "label": "固定设施坐标",
                    "status": "conflict" if conflict else "passed",
                    "passed": not conflict,
                    "message": (
                        "固定设施坐标明确不同，禁止自动合并"
                        if conflict
                        else "固定设施坐标一致"
                    ),
                    "incoming": sorted(incoming),
                    "existing": sorted(existing),
                }
            )
    return checks


def conflict_messages(checks: Iterable[dict[str, Any]]) -> list[str]:
    return [
        str(check.get("message") or check.get("label") or check.get("code"))
        for check in checks
        if check.get("status") == "conflict"
    ]


def identity_signature(
    *,
    attributes: dict[str, Any] | None,
    entity_type: str,
) -> str:
    fields: dict[str, list[str]] = {}
    for code, (_label, names) in IDENTITY_FIELD_GROUPS.items():
        values = sorted(_field_values(attributes, names))
        if values:
            fields[code] = values
    if entity_type == "Facility":
        coordinates = sorted(_field_values(attributes, COORDINATE_FIELDS))
        if coordinates:
            fields["fixed_coordinates"] = coordinates
    if not fields:
        return ""
    return sha256(
        json.dumps(
            fields,
            ensure_ascii=False,
            sort_keys=True,
        ).encode("utf-8")
    ).hexdigest()


def entity_decision_reason(
    *,
    best_score: float,
    margin: float,
    extraction_confidence: float,
    blockers: list[str],
    has_candidates: bool,
) -> tuple[str, str]:
    if blockers:
        return "review", f"命中硬冲突：{'；'.join(blockers)}"
    if not has_candidates:
        if extraction_confidence >= ENTITY_EXTRACTION_AUTO_THRESHOLD:
            return "active", "没有相似候选，抽取置信度达到自动通过阈值"
        return "candidate", "没有相似候选，且抽取置信度不足，保留为候选"
    if best_score < ENTITY_REVIEW_THRESHOLD:
        return (
            "candidate",
            f"最高分 {best_score:.3f} 低于审核阈值 {ENTITY_REVIEW_THRESHOLD:.3f}，保留候选",
        )
    if best_score < ENTITY_AUTO_THRESHOLD:
        return (
            "review",
            f"最高分 {best_score:.3f} 达到审核阈值 {ENTITY_REVIEW_THRESHOLD:.3f}，"
            f"但低于自动合并阈值 {ENTITY_AUTO_THRESHOLD:.3f}，进入人工审核",
        )
    if margin < ENTITY_AUTO_MIN_MARGIN:
        return (
            "review",
            f"最高分 {best_score:.3f} 已达到自动阈值，但与第二候选仅差 "
            f"{margin:.3f}，低于安全分差 {ENTITY_AUTO_MIN_MARGIN:.3f}，进入人工审核",
        )
    if extraction_confidence < ENTITY_EXTRACTION_AUTO_THRESHOLD:
        return (
            "review",
            f"候选分足够，但抽取置信度 {extraction_confidence:.3f} 低于 "
            f"{ENTITY_EXTRACTION_AUTO_THRESHOLD:.3f}，进入人工审核",
        )
    return (
        "auto_merge",
        f"最高分 {best_score:.3f}，领先第二候选 {margin:.3f}，"
        "身份字段无冲突且抽取置信度达标，可安全自动合并",
    )


def assertion_policy(
    *,
    confidence: float,
    predicate_registered: bool,
    source_type_ok: bool,
    target_type_ok: bool,
    entities_approved: bool,
    status: str,
) -> dict[str, Any]:
    checks = [
        {
            "code": "predicate_registered",
            "label": "关系类型已登记",
            "passed": predicate_registered,
            "message": "关系词典中已登记"
            if predicate_registered
            else "关系词典中未登记",
        },
        {
            "code": "source_type",
            "label": "主体类型约束",
            "passed": source_type_ok,
            "message": "主体类型满足约束" if source_type_ok else "主体类型不满足约束",
        },
        {
            "code": "target_type",
            "label": "客体类型约束",
            "passed": target_type_ok,
            "message": "客体类型满足约束" if target_type_ok else "客体类型不满足约束",
        },
        {
            "code": "entities_approved",
            "label": "两端实体已审核",
            "passed": entities_approved,
            "message": "两端实体均已审核"
            if entities_approved
            else "至少一端实体尚未审核",
        },
        {
            "code": "confidence",
            "label": "关系置信度",
            "passed": confidence >= ASSERTION_AUTO_THRESHOLD,
            "message": (
                f"置信度 {confidence:.3f} "
                f"{'达到' if confidence >= ASSERTION_AUTO_THRESHOLD else '低于'} "
                f"自动发布阈值 {ASSERTION_AUTO_THRESHOLD:.3f}"
            ),
        },
    ]
    blockers = [check["message"] for check in checks if not check["passed"]]
    if status == "published":
        reason = "关系类型、类型约束、两端实体审核和置信度均通过，可自动发布"
    elif confidence < ASSERTION_REVIEW_THRESHOLD:
        reason = (
            f"置信度 {confidence:.3f} 低于审核阈值 "
            f"{ASSERTION_REVIEW_THRESHOLD:.3f}，保留候选"
        )
    else:
        reason = f"关系进入人工审核：{'；'.join(blockers)}"
    return {
        "version": REVIEW_POLICY_VERSION,
        "decision": status,
        "thresholds": thresholds_for("assertion"),
        "confidence": confidence,
        "checks": checks,
        "blockers": blockers,
        "primary_reason": reason,
    }
