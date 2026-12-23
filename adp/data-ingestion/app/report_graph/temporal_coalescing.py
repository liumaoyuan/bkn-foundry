from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime
import hashlib
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from ..models import utc_now
from .graph_projection import (
    assertion_projection_payload,
    current_projection_version,
    outbox_event,
    time_point_projection_payload,
)
from .models import (
    Assertion,
    AssertionEvidence,
    AssertionRelationMention,
    AssertionRole,
    FactRevision,
    GraphOutbox,
    HardCase,
    Predicate,
    ReportVersion,
)
from .revisions import (
    assertion_snapshot,
    record_fact_revision,
)


ACTIVE_ASSERTION_STATUSES = ("published", "review", "candidate")


def _snapshot_changed_fields(
    before: dict[str, Any],
    after: dict[str, Any],
) -> list[str]:
    ignored = {"revision_no", "version", "asserted_at", "superseded_at"}
    return sorted(
        key
        for key in set(before) | set(after)
        if key not in ignored and before.get(key) != after.get(key)
    )


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def assertion_interval(
    assertion: Assertion,
) -> tuple[datetime, datetime | None] | None:
    """Return the interval represented by an assertion.

    ``valid_from`` without ``valid_to`` is an open interval. When only
    ``occurred_at`` is present, the assertion is a point in time.
    """
    if assertion.valid_from is not None:
        start = _as_utc(assertion.valid_from)
        end = _as_utc(assertion.valid_to)
    elif assertion.occurred_at is not None:
        start = _as_utc(assertion.occurred_at)
        end = _as_utc(assertion.valid_to) or start
    else:
        return None
    if start is None:
        return None
    if end is not None and end < start:
        return None
    return start, end


def _intervals_touch_or_overlap(
    left: tuple[datetime, datetime | None],
    right: tuple[datetime, datetime | None],
) -> bool:
    left_start, left_end = left
    right_start, right_end = right
    if left_end is None or right_end is None:
        return left_start <= right_start if left_end is None else right_start <= left_start
    return left_start <= right_end and right_start <= left_end


def _relation_key(assertion: Assertion) -> tuple[Any, ...]:
    target_key = assertion.object_entity_id or (
        f"event:{assertion.event_id}" if assertion.event_id else ""
    )
    return (
        assertion.graph_id,
        assertion.subject_entity_id,
        assertion.predicate_id,
        target_key,
        assertion.modality,
        assertion.source_stance,
        assertion.status,
    )


def _time_range(
    intervals: list[tuple[datetime, datetime | None]],
) -> tuple[datetime, datetime | None]:
    starts = [item[0] for item in intervals]
    final_start = min(starts)
    if any(item[1] is None for item in intervals):
        return final_start, None
    final_end = max(item[1] for item in intervals if item[1] is not None)
    return final_start, final_end


def _queue_assertion_upsert(
    db: Session,
    assertion: Assertion,
    *,
    projection_version: str = "",
) -> bool:
    projection_version = projection_version or current_projection_version(
        db,
        space_id=assertion.space_id,
        graph_id=assertion.graph_id,
    )
    existing = db.scalar(
        select(GraphOutbox.id)
        .where(
            GraphOutbox.space_id == assertion.space_id,
            GraphOutbox.projection_version == projection_version,
            GraphOutbox.aggregate_type == "assertion",
            GraphOutbox.aggregate_id == assertion.id,
            GraphOutbox.version == assertion.version,
        )
        .limit(1)
    )
    if existing is not None:
        return False
    report_version = db.get(ReportVersion, assertion.report_version_id)
    evidence_ids = list(
        db.scalars(
            select(AssertionEvidence.evidence_id)
            .where(AssertionEvidence.assertion_id == assertion.id)
            .order_by(AssertionEvidence.evidence_id.asc())
        ).all()
    )
    predicate = db.get(Predicate, assertion.predicate_id)
    db.add(
        outbox_event(
            space_id=assertion.space_id,
            graph_id=assertion.graph_id,
            projection_version=projection_version,
            aggregate_type="assertion",
            aggregate_id=assertion.id,
            operation="upsert",
            version=assertion.version,
            payload=assertion_projection_payload(
                assertion,
                predicate_name=predicate.canonical_name if predicate else "",
                report_id=report_version.report_id if report_version else "",
                evidence_ids=evidence_ids,
            ),
        )
    )
    time_value = assertion.occurred_at or assertion.valid_from
    if assertion.status == "published" and time_value is not None:
        time_id = hashlib.sha256(
            (
                f"{assertion.space_id}:{assertion.graph_id}:"
                f"{time_value.isoformat()}:{assertion.time_granularity}"
            ).encode("utf-8")
        ).hexdigest()[:16]
        existing_time = db.scalar(
            select(GraphOutbox.id)
            .where(
                GraphOutbox.space_id == assertion.space_id,
                GraphOutbox.projection_version == projection_version,
                GraphOutbox.aggregate_type == "time_point",
                GraphOutbox.aggregate_id == time_id,
                GraphOutbox.version == 1,
            )
            .limit(1)
        )
        if existing_time is None:
            db.add(
                outbox_event(
                    space_id=assertion.space_id,
                    graph_id=assertion.graph_id,
                    projection_version=projection_version,
                    aggregate_type="time_point",
                    aggregate_id=time_id,
                    operation="upsert",
                    version=1,
                    payload=time_point_projection_payload(
                        space_id=assertion.space_id,
                        graph_id=assertion.graph_id,
                        time_id=time_id,
                        value=time_value,
                        granularity=assertion.time_granularity,
                    ),
                )
            )
    return True


def _queue_assertion_delete(
    db: Session,
    assertion: Assertion,
    *,
    projection_version: str = "",
) -> None:
    projection_version = projection_version or current_projection_version(
        db,
        space_id=assertion.space_id,
        graph_id=assertion.graph_id,
    )
    existing = db.scalar(
        select(GraphOutbox.id)
        .where(
            GraphOutbox.space_id == assertion.space_id,
            GraphOutbox.projection_version == projection_version,
            GraphOutbox.aggregate_type == "assertion",
            GraphOutbox.aggregate_id == assertion.id,
            GraphOutbox.version == assertion.version,
        )
        .limit(1)
    )
    if existing is not None:
        return
    db.add(
        outbox_event(
            space_id=assertion.space_id,
            graph_id=assertion.graph_id,
            projection_version=projection_version,
            aggregate_type="assertion",
            aggregate_id=assertion.id,
            operation="delete",
            version=assertion.version,
            payload={
                "space_id": assertion.space_id,
                "graph_id": assertion.graph_id,
                "id": assertion.id,
                "kind": "assertion",
                "deleted": True,
            },
        )
    )


def resolve_current_assertion(
    db: Session,
    assertion: Assertion | None,
) -> Assertion | None:
    """Follow temporal-merge replacement links to the active record."""
    seen: set[str] = set()
    current = assertion
    while current is not None and current.id not in seen:
        seen.add(current.id)
        if current.superseded_at is None and current.status != "superseded":
            return current
        revision = db.scalar(
            select(FactRevision)
            .where(
                FactRevision.space_id == current.space_id,
                FactRevision.target_type == "assertion",
                FactRevision.target_id == current.id,
                FactRevision.replacement_target_id != "",
            )
            .order_by(
                FactRevision.revision_no.desc(),
                FactRevision.asserted_at.desc(),
            )
            .limit(1)
        )
        if revision is None or not revision.replacement_target_id:
            return None
        current = db.get(Assertion, revision.replacement_target_id)
    return None


def _move_assertion_links(
    db: Session,
    canonical: Assertion,
    secondary_ids: list[str],
) -> tuple[list[str], list[str]]:
    source_ids = [canonical.id, *secondary_ids]
    evidence_ids = sorted(
        set(
            db.scalars(
                select(AssertionEvidence.evidence_id).where(
                    AssertionEvidence.assertion_id.in_(source_ids)
                )
            ).all()
        )
    )
    canonical_evidence = set(
        db.scalars(
            select(AssertionEvidence.evidence_id).where(
                AssertionEvidence.assertion_id == canonical.id
            )
        ).all()
    )
    for evidence_id in evidence_ids:
        if evidence_id not in canonical_evidence:
            db.add(
                AssertionEvidence(
                    assertion_id=canonical.id,
                    evidence_id=evidence_id,
                )
            )

    relation_ids = sorted(
        set(
            db.scalars(
                select(AssertionRelationMention.relation_mention_id).where(
                    AssertionRelationMention.assertion_id.in_(source_ids)
                )
            ).all()
        )
    )
    canonical_relations = set(
        db.scalars(
            select(AssertionRelationMention.relation_mention_id).where(
                AssertionRelationMention.assertion_id == canonical.id
            )
        ).all()
    )
    for relation_id in relation_ids:
        if relation_id not in canonical_relations:
            db.add(
                AssertionRelationMention(
                    assertion_id=canonical.id,
                    relation_mention_id=relation_id,
                )
            )

    role_rows = list(
        db.scalars(
            select(AssertionRole).where(
                AssertionRole.assertion_id.in_(source_ids)
            )
        ).all()
    )
    canonical_roles = {
        (item.role_name, item.entity_id or "")
        for item in role_rows
        if item.assertion_id == canonical.id
    }
    for item in role_rows:
        role_key = (item.role_name, item.entity_id or "")
        if item.assertion_id == canonical.id or role_key in canonical_roles:
            continue
        canonical_roles.add(role_key)
        db.add(
            AssertionRole(
                assertion_id=canonical.id,
                role_name=item.role_name,
                entity_id=item.entity_id,
                value=dict(item.value or {}),
            )
        )
    return evidence_ids, relation_ids


def _merge_component(
    db: Session,
    *,
    assertions: list[Assertion],
    intervals: list[tuple[datetime, datetime | None]],
    preferred_assertion_id: str,
    projection_version: str,
    now: datetime,
) -> str:
    final_start, final_end = _time_range(intervals)
    interval_by_id = {
        assertion.id: interval
        for assertion, interval in zip(assertions, intervals, strict=True)
    }
    canonical = next(
        (
            item
            for item in assertions
            if preferred_assertion_id and item.id == preferred_assertion_id
        ),
        None,
    )
    if canonical is None:
        canonical = next(
            (
                item
                for item in assertions
                if interval_by_id[item.id] == (final_start, final_end)
            ),
            None,
        )
    if canonical is None:
        canonical = sorted(
            assertions,
            key=lambda item: (item.created_at, item.id),
        )[0]
    secondary = [item for item in assertions if item.id != canonical.id]
    if not secondary:
        return canonical.id

    secondary_ids = [item.id for item in secondary]
    evidence_ids, _ = _move_assertion_links(db, canonical, secondary_ids)

    support_by_fact: dict[str, int] = {}
    contradict_by_fact: dict[str, int] = {}
    for item in assertions:
        fact_key = item.fact_key or f"row:{item.id}"
        support_by_fact[fact_key] = max(
            support_by_fact.get(fact_key, 0),
            int(item.support_count or 0),
        )
        contradict_by_fact[fact_key] = max(
            contradict_by_fact.get(fact_key, 0),
            int(item.contradict_count or 0),
        )

    canonical_before = assertion_snapshot(db, canonical)
    canonical.valid_from = final_start
    canonical.valid_to = final_end
    canonical.occurred_at = final_start
    canonical.lower_bound = min(
        [
            value
            for value in (
                _as_utc(item.lower_bound)
                for item in assertions
            )
            if value is not None
        ]
        or [final_start]
    )
    canonical.upper_bound = final_end
    canonical.validity_state = "open" if final_end is None else "closed"
    canonical.time_precision = "range" if final_start != final_end else canonical.time_precision
    canonical.time_granularity = (
        "range" if final_start != final_end else canonical.time_granularity
    )
    raw_times = list(
        dict.fromkeys(
            item.time_raw_text.strip()
            for item in assertions
            if item.time_raw_text and item.time_raw_text.strip()
        )
    )
    if raw_times:
        canonical.time_raw_text = " | ".join(raw_times)[:255]
    canonical.evidence_count = len(evidence_ids)
    canonical.support_count = sum(support_by_fact.values())
    canonical.contradict_count = sum(contradict_by_fact.values())
    canonical.certainty = max(float(item.certainty or 0) for item in assertions)
    canonical.confidence = max(float(item.confidence or 0) for item in assertions)
    canonical.credibility = max(float(item.credibility or 0) for item in assertions)
    canonical.version += 1
    canonical.superseded_at = None
    canonical.graph_sync_status = "pending"

    for item in secondary:
        before = assertion_snapshot(db, item)
        item_evidence_ids = list(
            db.scalars(
                select(AssertionEvidence.evidence_id).where(
                    AssertionEvidence.assertion_id == item.id
                )
            ).all()
        )
        item.status = "superseded"
        item.validity_state = "superseded"
        item.superseded_at = now
        item.version += 1
        item.graph_sync_status = "pending"
        after = assertion_snapshot(db, item)
        record_fact_revision(
            db,
            target=item,
            change_type="temporal_merge",
            changed_fields=_snapshot_changed_fields(before, after),
            before_snapshot=before,
            after_snapshot=after,
            changed_by="system:interval-coalescing",
            change_reason="合并同一关系的重叠或连续时间区间",
            evidence_ids=item_evidence_ids,
            report_version_id=item.report_version_id,
            replacement_target_id=canonical.id,
            asserted_at=now,
        )
        _queue_assertion_delete(
            db,
            item,
            projection_version=projection_version,
        )

    canonical_after = assertion_snapshot(db, canonical)
    record_fact_revision(
        db,
        target=canonical,
        change_type="temporal_merge",
        changed_fields=_snapshot_changed_fields(canonical_before, canonical_after),
        before_snapshot=canonical_before,
        after_snapshot=canonical_after,
        changed_by="system:interval-coalescing",
        change_reason="合并同一关系的重叠或连续时间区间",
        evidence_ids=evidence_ids,
        report_version_id=canonical.report_version_id,
        asserted_at=now,
    )
    _queue_assertion_upsert(
        db,
        canonical,
        projection_version=projection_version,
    )
    if secondary_ids:
        db.execute(
            update(HardCase)
            .where(
                HardCase.space_id == canonical.space_id,
                HardCase.target_type == "assertion",
                HardCase.target_id.in_(secondary_ids),
            )
            .values(target_id=canonical.id)
        )
    return canonical.id


def coalesce_graph_assertions(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "",
    projection_version: str = "",
    preferred_assertion_id: str = "",
) -> dict[str, Any]:
    """Coalesce overlapping or adjacent intervals for the same relation.

    All source rows remain available through immutable fact revisions. Rows
    absorbed into a later interval are marked ``superseded`` and removed from
    the live graph; disjoint intervals remain separate records.
    """
    statement = select(Assertion).where(
        Assertion.space_id == space_id,
        Assertion.deleted_at.is_(None),
        Assertion.superseded_at.is_(None),
        Assertion.status.in_(ACTIVE_ASSERTION_STATUSES),
    )
    if graph_id:
        statement = statement.where(Assertion.graph_id == graph_id)
    rows = list(
        db.scalars(
            statement.order_by(
                Assertion.graph_id.asc(),
                Assertion.created_at.asc(),
                Assertion.id.asc(),
            )
        ).all()
    )
    grouped: dict[tuple[Any, ...], list[tuple[Assertion, tuple[datetime, datetime | None]]]] = defaultdict(list)
    for assertion in rows:
        interval = assertion_interval(assertion)
        if interval is None:
            continue
        grouped[_relation_key(assertion)].append((assertion, interval))

    merged_into: dict[str, str] = {}
    merged_groups = 0
    now = utc_now()
    for entries in grouped.values():
        if len(entries) < 2:
            continue
        entries.sort(
            key=lambda item: (
                item[1][0],
                item[1][1] is None,
                item[1][1] or item[1][0],
                item[0].created_at,
                item[0].id,
            )
        )
        components: list[
            list[tuple[Assertion, tuple[datetime, datetime | None]]]
        ] = []
        current: list[
            tuple[Assertion, tuple[datetime, datetime | None]]
        ] = []
        current_interval: tuple[datetime, datetime | None] | None = None
        for assertion, interval in entries:
            if current_interval is None:
                current = [(assertion, interval)]
                current_interval = interval
                continue
            if _intervals_touch_or_overlap(current_interval, interval):
                current.append((assertion, interval))
                starts = [current_interval[0], interval[0]]
                if current_interval[1] is None or interval[1] is None:
                    current_interval = (min(starts), None)
                else:
                    current_interval = (
                        min(starts),
                        max(current_interval[1], interval[1]),
                    )
                continue
            components.append(current)
            current = [(assertion, interval)]
            current_interval = interval
        if current:
            components.append(current)

        for component in components:
            if len(component) < 2:
                continue
            assertions = [item[0] for item in component]
            intervals = [item[1] for item in component]
            canonical_id = _merge_component(
                db,
                assertions=assertions,
                intervals=intervals,
                preferred_assertion_id=preferred_assertion_id,
                projection_version=projection_version,
                now=now,
            )
            for item in assertions:
                if item.id != canonical_id:
                    merged_into[item.id] = canonical_id
            merged_groups += 1
        db.flush()

    return {
        "merged_groups": merged_groups,
        "superseded_assertions": len(merged_into),
        "merged_into": merged_into,
    }


def coalesce_space_assertions(
    db: Session,
    *,
    space_id: str,
) -> dict[str, Any]:
    graph_ids = list(
        db.scalars(
            select(Assertion.graph_id)
            .where(
                Assertion.space_id == space_id,
                Assertion.deleted_at.is_(None),
                Assertion.superseded_at.is_(None),
                Assertion.status.in_(ACTIVE_ASSERTION_STATUSES),
            )
            .distinct()
        ).all()
    )
    merged_into: dict[str, str] = {}
    merged_groups = 0
    for graph_id in graph_ids:
        result = coalesce_graph_assertions(
            db,
            space_id=space_id,
            graph_id=graph_id,
        )
        merged_groups += int(result["merged_groups"])
        merged_into.update(result["merged_into"])
    return {
        "merged_groups": merged_groups,
        "superseded_assertions": len(merged_into),
        "merged_into": merged_into,
    }
