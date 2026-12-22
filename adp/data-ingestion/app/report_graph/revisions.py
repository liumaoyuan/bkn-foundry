from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from ..models import utc_now
from .models import (
    Assertion,
    AssertionEvidence,
    AssertionRole,
    FactRevision,
    ReportEvent,
)
from ..query_safety import ordered_models


def _datetime_value(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).isoformat()


def assertion_snapshot(db: Session, assertion: Assertion) -> dict[str, Any]:
    evidence_ids = list(
        db.scalars(
            select(AssertionEvidence.evidence_id)
            .where(AssertionEvidence.assertion_id == assertion.id)
            .order_by(AssertionEvidence.evidence_id.asc())
        ).all()
    )
    roles = [
        {
            "role_name": item.role_name,
            "entity_id": item.entity_id,
            "value": item.value or {},
        }
        for item in db.scalars(
            select(AssertionRole)
            .where(AssertionRole.assertion_id == assertion.id)
            .order_by(
                AssertionRole.role_name.asc(),
                AssertionRole.entity_id.asc(),
            )
        ).all()
    ]
    return {
        "id": assertion.id,
        "graph_id": assertion.graph_id,
        "subject_entity_id": assertion.subject_entity_id,
        "predicate_id": assertion.predicate_id,
        "object_entity_id": assertion.object_entity_id,
        "event_id": assertion.event_id,
        "report_version_id": assertion.report_version_id,
        "extraction_run_id": assertion.extraction_run_id,
        "valid_from": _datetime_value(assertion.valid_from),
        "valid_to": _datetime_value(assertion.valid_to),
        "occurred_at": _datetime_value(assertion.occurred_at),
        "observed_at": _datetime_value(assertion.observed_at),
        "reported_at": _datetime_value(assertion.reported_at),
        "processed_at": _datetime_value(assertion.processed_at),
        "lower_bound": _datetime_value(assertion.lower_bound),
        "upper_bound": _datetime_value(assertion.upper_bound),
        "validity_state": assertion.validity_state,
        "time_precision": assertion.time_precision,
        "time_granularity": assertion.time_granularity,
        "timezone": assertion.timezone,
        "time_raw_text": assertion.time_raw_text,
        "modality": assertion.modality,
        "source_stance": assertion.source_stance,
        "speaker_entity_id": assertion.speaker_entity_id,
        "reported_source": assertion.reported_source,
        "certainty": assertion.certainty,
        "confidence": assertion.confidence,
        "credibility": assertion.credibility,
        "evidence_count": assertion.evidence_count,
        "support_count": assertion.support_count,
        "contradict_count": assertion.contradict_count,
        "status": assertion.status,
        "version": assertion.version,
        "revision_no": assertion.revision_no,
        "assertion_key": assertion.assertion_key,
        "fact_key": assertion.fact_key,
        "relation_role_digest": assertion.relation_role_digest,
        "roles": roles,
        "evidence_ids": evidence_ids,
    }


def event_snapshot(event: ReportEvent) -> dict[str, Any]:
    return {
        "id": event.id,
        "graph_id": event.graph_id,
        "event_type": event.event_type,
        "title": event.title,
        "time_start": _datetime_value(event.time_start),
        "time_end": _datetime_value(event.time_end),
        "time_granularity": event.time_granularity,
        "validity_state": event.validity_state,
        "time_precision": event.time_precision,
        "location_entity_id": event.location_entity_id,
        "participant_entity_ids": list(event.participant_entity_ids or []),
        "attributes": event.attributes_json or {},
        "status": event.status,
        "confidence": event.confidence,
        "review_status": event.review_status,
        "version": event.version,
        "revision_no": event.revision_no,
    }


def record_fact_revision(
    db: Session,
    *,
    target: Assertion | ReportEvent,
    change_type: str,
    changed_fields: list[str] | tuple[str, ...] = (),
    before_snapshot: dict[str, Any] | None = None,
    after_snapshot: dict[str, Any] | None = None,
    changed_by: str = "",
    change_reason: str = "",
    evidence_ids: list[str] | tuple[str, ...] = (),
    report_version_id: str = "",
    replacement_target_id: str = "",
    asserted_at: datetime | None = None,
    initial: bool = False,
    revision_superseded_at: datetime | None = None,
) -> FactRevision:
    """Append a revision and move the current fact row to the latest version."""

    now = asserted_at or utc_now()
    target_type = "assertion" if isinstance(target, Assertion) else "event"
    previous_rows = ordered_models(
        db,
        select(FactRevision).where(
            FactRevision.space_id == target.space_id,
            FactRevision.target_type == target_type,
            FactRevision.target_id == target.id,
        ),
        model=FactRevision,
        order_by=(FactRevision.revision_no.desc(),),
        limit=1,
    )
    previous = previous_rows[0] if previous_rows else None
    if previous is not None:
        previous.superseded_at = now
        revision_no = previous.revision_no + 1
    else:
        revision_no = 1 if initial else max(1, target.revision_no)
    if not initial:
        target.revision_no = revision_no
        target.asserted_at = now
    else:
        target.revision_no = revision_no
        target.asserted_at = target.asserted_at or now

    if after_snapshot is None:
        after_snapshot = (
            assertion_snapshot(db, target)
            if isinstance(target, Assertion)
            else event_snapshot(target)
        )
    resolved_valid_from = (
        target.valid_from
        if isinstance(target, Assertion)
        else target.time_start
    )
    resolved_valid_to = (
        target.valid_to
        if isinstance(target, Assertion)
        else target.time_end
    )
    resolved_occurred_at = (
        target.occurred_at
        if isinstance(target, Assertion)
        else target.time_start
    )
    resolved_event_id = target.event_id if isinstance(target, Assertion) else target.id
    resolved_report_version_id = (
        target.report_version_id
        if isinstance(target, Assertion)
        else report_version_id
    )
    revision = FactRevision(
        space_id=target.space_id,
        graph_id=target.graph_id,
        target_type=target_type,
        target_id=target.id,
        revision_no=revision_no,
        supersedes_revision_id=previous.id if previous is not None else "",
        replacement_target_id=replacement_target_id,
        status=(
            target.status
            if isinstance(target, Assertion)
            else target.review_status
        ),
        change_type=change_type,
        changed_fields=list(dict.fromkeys(changed_fields)),
        valid_from=resolved_valid_from,
        valid_to=resolved_valid_to,
        occurred_at=resolved_occurred_at,
        event_id=resolved_event_id,
        asserted_at=now,
        superseded_at=revision_superseded_at,
        changed_at=now,
        changed_by=changed_by,
        change_reason=change_reason,
        evidence_ids=list(dict.fromkeys(evidence_ids)),
        report_version_id=resolved_report_version_id,
        before_snapshot=before_snapshot or {},
        after_snapshot=after_snapshot,
    )
    db.add(revision)
    db.flush()
    return revision
