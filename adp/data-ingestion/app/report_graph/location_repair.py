# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from .derivation import recompute_derived_states
from .deterministic import _geometry_matches, _normalized_area_name
from .models import Entity
from .repository import merge_entities
from .schemas import EntityMergeRequest
from .security import Viewer


def _entity_geometry(entity: Entity) -> dict[str, Any] | None:
    attributes = dict(entity.attributes_json or {})
    if attributes.get("geometry_type") and attributes.get("coordinates"):
        return attributes
    return None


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
    entities = list(
        db.scalars(
            select(Entity)
            .where(
                Entity.space_id == space_id,
                Entity.graph_id == graph_id,
                Entity.entity_type == "Location",
                Entity.status == "active",
                Entity.deleted_at.is_(None),
            )
            .order_by(Entity.created_at.asc(), Entity.id.asc())
        ).all()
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
    }
