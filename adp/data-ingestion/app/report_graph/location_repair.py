# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import re
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from .alignment import canonical_entity_key
from .derivation import recompute_derived_states
from .deterministic import (
    _coordinate_area_label,
    _geometry_matches,
    _normalized_area_name,
    _source_area_name,
    _unique_location_label,
)
from .models import (
    Entity,
    EntityAlias,
    EntityMention,
    Report,
    ReportEvent,
    ReportVersion,
)
from ..query_safety import ordered_models
from .repository import merge_entities
from .schemas import EntityMergeRequest
from .security import Viewer, audit


SYNTHETIC_LOCATION_NAME = re.compile(
    r"^区域-[0-9a-f]{6,12}限制区(?:\s*\(\d+\))?$",
    re.IGNORECASE,
)


def _entity_geometry(entity: Entity) -> dict[str, Any] | None:
    attributes = dict(entity.attributes_json or {})
    if attributes.get("geometry_type") and attributes.get("coordinates"):
        return attributes
    return None


def _is_synthetic_location_name(value: str) -> bool:
    return bool(SYNTHETIC_LOCATION_NAME.fullmatch(value.strip()))


def _entity_source_report(
    db: Session,
    entity_id: str,
) -> tuple[Report | None, ReportVersion | None]:
    report = db.scalar(
        select(Report)
        .join(EntityMention, EntityMention.report_id == Report.id)
        .where(EntityMention.entity_id == entity_id)
        .order_by(EntityMention.created_at.asc(), EntityMention.id.asc())
        .limit(1)
    )
    if report is None:
        return None, None
    version = (
        db.get(ReportVersion, report.current_version_id)
        if report.current_version_id
        else None
    )
    return report, version


def _preferred_location_name(
    db: Session,
    entity: Entity,
) -> tuple[str, str]:
    report, version = _entity_source_report(db, entity.id)
    for candidate in (
        report.title if report is not None else "",
        version.original_name if version is not None else "",
    ):
        label = _source_area_name(candidate)
        if label:
            return label, "source_file"
    geometry = _entity_geometry(entity)
    if geometry is not None:
        return _coordinate_area_label(geometry), "coordinates"
    return entity.canonical_name, "preserved"


def repair_duplicate_locations(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    apply: bool = False,
) -> dict[str, Any]:
    """Find approximate duplicate Location entities and optionally merge them.

    Merges go through the audited entity merge service, which keeps mention and
    assertion references and records merge history for rollback.
    """
    entities = ordered_models(
        db,
        select(Entity).where(
            Entity.space_id == space_id,
            Entity.graph_id == graph_id,
            Entity.entity_type == "Location",
            Entity.status == "active",
            Entity.deleted_at.is_(None),
        ),
        model=Entity,
        order_by=(
            Entity.created_at.asc(),
            Entity.id.asc(),
        ),
    )
    groups: list[list[Entity]] = []
    for entity in entities:
        geometry = _entity_geometry(entity)
        normalized_name = _normalized_area_name(entity.canonical_name)
        matched_group: list[Entity] | None = None
        for group in groups:
            representative = group[0]
            representative_geometry = _entity_geometry(representative)
            if geometry and representative_geometry:
                if _geometry_matches(geometry, representative_geometry):
                    matched_group = group
                    break
            elif geometry is None and representative_geometry is None:
                if (
                    normalized_name
                    and normalized_name
                    == _normalized_area_name(representative.canonical_name)
                ):
                    matched_group = group
                    break
        if matched_group is None:
            groups.append([entity])
        else:
            matched_group.append(entity)

    duplicate_groups = [group for group in groups if len(group) > 1]
    planned: list[dict[str, Any]] = []
    merge_results: list[dict[str, Any]] = []
    planned_names: list[dict[str, Any]] = []
    renamed: list[dict[str, Any]] = []
    event_title_cleanups: list[dict[str, Any]] = []
    viewer = Viewer(subject="system:location-repair", is_admin=True)
    for group in duplicate_groups:
        target = group[0]
        for source in group[1:]:
            item = {
                "source_entity_id": source.id,
                "source_name": source.canonical_name,
                "target_entity_id": target.id,
                "target_name": target.canonical_name,
                "reason": "历史射击公告区域实体去重/重投影",
            }
            planned.append(item)
            if apply:
                result = merge_entities(
                    db,
                    space_id=space_id,
                    graph_id=graph_id,
                    viewer=viewer,
                    payload=EntityMergeRequest(
                        source_entity_id=source.id,
                        target_entity_id=target.id,
                        redirection_alias=source.canonical_name,
                        reason=item["reason"],
                    ),
                )
                merge_results.append(result)
    if apply and merge_results:
        db.flush()
    merged_source_ids = {
        str(item["source_entity_id"])
        for item in planned
        if item.get("source_entity_id")
    }
    active_entities = ordered_models(
        db,
        select(Entity).where(
            Entity.space_id == space_id,
            Entity.graph_id == graph_id,
            Entity.entity_type == "Location",
            Entity.status == "active",
            Entity.deleted_at.is_(None),
        ),
        model=Entity,
        order_by=(
            Entity.created_at.asc(),
            Entity.id.asc(),
        ),
    )
    if merged_source_ids:
        active_entities = [
            entity
            for entity in active_entities
            if entity.id not in merged_source_ids
        ]
    used_labels = {
        entity.canonical_name
        for entity in active_entities
        if not _is_synthetic_location_name(entity.canonical_name)
    }
    all_location_entities = list(
        db.scalars(
            select(Entity).where(
                Entity.space_id == space_id,
                Entity.graph_id == graph_id,
                Entity.entity_type == "Location",
            )
        ).all()
    )
    location_by_id = {entity.id: entity for entity in all_location_entities}

    def redirect_root_id(entity_id: str) -> str:
        current = entity_id
        visited: set[str] = set()
        while current and current not in visited:
            visited.add(current)
            entity = location_by_id.get(current)
            if entity is None or not entity.redirect_to_id:
                return current
            current = entity.redirect_to_id
        return current

    legacy_names_by_root: dict[str, set[str]] = {}
    for candidate in all_location_entities:
        root_id = redirect_root_id(candidate.id)
        names = legacy_names_by_root.setdefault(root_id, set())
        if (
            candidate.id != root_id
            and _is_synthetic_location_name(candidate.canonical_name)
        ):
            names.add(candidate.canonical_name)
    aliases_by_entity: dict[str, list[str]] = {}
    for alias in db.scalars(
        select(EntityAlias).where(
            EntityAlias.space_id == space_id,
            EntityAlias.graph_id == graph_id,
        )
    ).all():
        aliases_by_entity.setdefault(alias.entity_id, []).append(alias.alias)
    for candidate in all_location_entities:
        root_id = redirect_root_id(candidate.id)
        names = legacy_names_by_root.setdefault(root_id, set())
        for alias in aliases_by_entity.get(candidate.id, []):
            if _is_synthetic_location_name(alias):
                names.add(alias)

    for entity in active_entities:
        synthetic = _is_synthetic_location_name(entity.canonical_name)
        legacy_names = set(legacy_names_by_root.get(entity.id, set()))
        if synthetic:
            preferred_label, name_source = _preferred_location_name(db, entity)
            next_label = _unique_location_label(preferred_label, used_labels)
            used_labels.add(next_label)
        else:
            next_label = entity.canonical_name
            name_source = "preserved"
        old_names = sorted(
            {
                *([entity.canonical_name] if synthetic else []),
                *legacy_names,
            },
            key=len,
            reverse=True,
        )
        if synthetic:
            item = {
                "entity_id": entity.id,
                "old_name": entity.canonical_name,
                "new_name": next_label,
                "name_source": name_source,
                "old_names": old_names,
            }
            planned_names.append(item)
            if apply and next_label != entity.canonical_name:
                attributes = dict(entity.attributes_json or {})
                attributes["legacy_location_names"] = old_names
                attributes["canonical_name_source"] = name_source
                entity.canonical_name = next_label
                entity.canonical_key = canonical_entity_key("Location", next_label)
                entity.attributes_json = attributes
                audit(
                    db,
                    space_id=space_id,
                    viewer=viewer,
                    action="report.locations.rename",
                    target_type="location",
                    target_id=entity.id,
                    detail={
                        "old_name": item["old_name"],
                        "new_name": next_label,
                        "name_source": name_source,
                    },
                )
                renamed.append(item)
        for event in db.scalars(
            select(ReportEvent).where(
                ReportEvent.space_id == space_id,
                ReportEvent.graph_id == graph_id,
                ReportEvent.location_entity_id == entity.id,
                ReportEvent.deleted_at.is_(None),
            )
        ).all():
            original_title = event.title
            title = original_title
            for old_name in old_names:
                if old_name and old_name != next_label:
                    title = title.replace(old_name, next_label)
            if title == original_title:
                continue
            if apply:
                event.title = title
            event_title_cleanups.append(
                {
                    "entity_id": entity.id,
                    "event_id": event.id,
                    "old_title": original_title,
                    "new_title": title,
                    "canonical_name": next_label,
                }
            )
    if apply and (merge_results or renamed or event_title_cleanups):
        if merge_results or renamed:
            recompute_derived_states(
                db,
                space_id=space_id,
                graph_id=graph_id,
            )
        db.commit()
    return {
        "applied": apply,
        "duplicate_group_count": len(duplicate_groups),
        "planned_merge_count": len(planned),
        "merges": planned,
        "results": merge_results,
        "planned_rename_count": len(planned_names) - sum(
            1 for item in planned_names if item["old_name"] == item["new_name"]
        ),
        "renames": planned_names,
        "renamed": renamed,
        "planned_event_title_cleanup_count": len(event_title_cleanups),
        "event_title_cleanups": event_title_cleanups,
    }
