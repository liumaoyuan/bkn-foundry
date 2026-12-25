from __future__ import annotations

import hashlib
import json
from typing import Any

from sqlalchemy.orm import Session

from ..instance_mount_validation import (
    SourceRecordSnapshot,
    source_content_fingerprint,
)
from .models import (
    Assertion,
    Entity,
    Evidence,
    Predicate,
    Report,
    ReportEvent,
    ReportGraphCollection,
)

REPORT_GRAPH_RECORD_TYPES = ("entity", "assertion", "event", "evidence")
_SOURCE_KIND_PREFIX = "report_graph_"
_TABLE_NAMES = {
    "entity": "实体",
    "assertion": "关系事实",
    "event": "事件",
    "evidence": "原文证据",
}


def report_graph_source_kind(record_type: str) -> str:
    normalized = str(record_type or "").strip().lower()
    if normalized not in REPORT_GRAPH_RECORD_TYPES:
        raise ValueError(f"unsupported report graph record type: {record_type}")
    return f"{_SOURCE_KIND_PREFIX}{normalized}"


def report_graph_record_type(source_kind: str) -> str | None:
    normalized = str(source_kind or "").strip().lower()
    if not normalized.startswith(_SOURCE_KIND_PREFIX):
        return None
    record_type = normalized[len(_SOURCE_KIND_PREFIX) :]
    return record_type if record_type in REPORT_GRAPH_RECORD_TYPES else None


def report_graph_stable_record_id(
    *,
    space_id: str,
    graph_id: str,
    record_type: str,
    record_id: str,
) -> str:
    identity = "\0".join((space_id, graph_id, record_type, record_id))
    digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()
    return f"rg:{digest[:61]}"


def _json_text(value: Any) -> str:
    if value in (None, "", [], {}):
        return ""
    if isinstance(value, str):
        return value
    try:
        return json.dumps(value, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        return str(value)


def _preview(parts: list[tuple[str, Any]]) -> str:
    values = [f"{label}: {_json_text(value)}" for label, value in parts if value]
    return " | ".join(values)[:2000]


def _active_collection(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
) -> ReportGraphCollection | None:
    collection = db.get(ReportGraphCollection, graph_id)
    if (
        collection is None
        or collection.space_id != space_id
        or collection.deleted_at is not None
        or collection.lifecycle_status in {"deleted", "purging"}
    ):
        return None
    return collection


def _snapshot(
    *,
    space_id: str,
    collection: ReportGraphCollection,
    record_type: str,
    record_id: str,
    run_id: str,
    title: str,
    payload: dict[str, Any],
    locator: dict[str, Any] | None = None,
) -> SourceRecordSnapshot:
    source_kind = report_graph_source_kind(record_type)
    stable_record_id = report_graph_stable_record_id(
        space_id=space_id,
        graph_id=collection.id,
        record_type=record_type,
        record_id=record_id,
    )
    normalized_payload = {
        **payload,
        "record_type": record_type,
        "filename": title,
        "media_type": "application/json",
        "text_preview": _preview(
            [
                ("标题", title),
                ("内容", payload),
            ]
        ),
    }
    source_locator = {
        "source_type": "report_graph",
        "space_id": space_id,
        "graph_id": collection.id,
        "graph_name": collection.name,
        "record_type": record_type,
        "record_id": record_id,
        **(locator or {}),
    }
    return SourceRecordSnapshot(
        record_id=record_id,
        stable_record_id=stable_record_id,
        content_fingerprint=source_content_fingerprint(
            data_type=source_kind,
            payload=normalized_payload,
            asset_path="",
        ),
        run_id=run_id,
        data_type=source_kind,
        payload=normalized_payload,
        asset_path="",
        source_id=None,
        source_object=f"{collection.name} / {_TABLE_NAMES[record_type]}",
        source_locator=source_locator,
        table_id=record_type,
        table_name=_TABLE_NAMES[record_type],
    )


def load_report_graph_record_snapshot(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    record_type: str,
    record_id: str,
    stable_record_id_value: str = "",
) -> SourceRecordSnapshot | None:
    normalized_type = str(record_type or "").strip().lower()
    if normalized_type not in REPORT_GRAPH_RECORD_TYPES:
        return None
    collection = _active_collection(db, space_id=space_id, graph_id=graph_id)
    if collection is None:
        return None
    if normalized_type == "entity":
        entity = db.get(Entity, record_id)
        if (
            entity is None
            or entity.space_id != space_id
            or entity.graph_id != graph_id
            or entity.deleted_at is not None
        ):
            return None
        return _snapshot(
            space_id=space_id,
            collection=collection,
            record_type=normalized_type,
            record_id=entity.id,
            run_id="",
            title=f"{entity.canonical_name} · 实体",
            payload={
                "entity_id": entity.id,
                "entity_type": entity.entity_type,
                "canonical_name": entity.canonical_name,
                "canonical_key": entity.canonical_key,
                "attributes": entity.attributes_json or {},
                "status": entity.status,
                "review_status": entity.review_status,
                "confidence": entity.confidence,
                "version": entity.version,
            },
            locator={"entity_type": entity.entity_type},
        )

    if normalized_type == "assertion":
        assertion = db.get(Assertion, record_id)
        if (
            assertion is None
            or assertion.space_id != space_id
            or assertion.graph_id != graph_id
            or assertion.deleted_at is not None
            or assertion.superseded_at is not None
        ):
            return None
        subject = db.get(Entity, assertion.subject_entity_id)
        target = (
            db.get(Entity, assertion.object_entity_id)
            if assertion.object_entity_id
            else None
        )
        predicate = db.get(Predicate, assertion.predicate_id)
        event = db.get(ReportEvent, assertion.event_id) if assertion.event_id else None
        predicate_name = predicate.canonical_name if predicate else assertion.predicate_id
        subject_name = subject.canonical_name if subject else assertion.subject_entity_id
        target_name = target.canonical_name if target else ""
        target_label = target_name or (event.title if event else "事件")
        title = f"{subject_name} {predicate_name} {target_label} · 关系事实"
        return _snapshot(
            space_id=space_id,
            collection=collection,
            record_type=normalized_type,
            record_id=assertion.id,
            run_id=assertion.extraction_run_id,
            title=title.strip(),
            payload={
                "assertion_id": assertion.id,
                "subject_entity_id": assertion.subject_entity_id,
                "subject_name": subject_name,
                "predicate_id": assertion.predicate_id,
                "predicate": predicate_name,
                "object_entity_id": assertion.object_entity_id,
                "object_name": target_name,
                "event_id": assertion.event_id,
                "event_title": event.title if event else "",
                "occurred_at": assertion.occurred_at,
                "valid_from": assertion.valid_from,
                "valid_to": assertion.valid_to,
                "status": assertion.status,
                "validity_state": assertion.validity_state,
                "confidence": assertion.confidence,
                "evidence_count": assertion.evidence_count,
                "version": assertion.version,
            },
            locator={
                "subject_entity_id": assertion.subject_entity_id,
                "predicate": predicate_name,
                "object_entity_id": assertion.object_entity_id or "",
            },
        )

    if normalized_type == "event":
        event = db.get(ReportEvent, record_id)
        if (
            event is None
            or event.space_id != space_id
            or event.graph_id != graph_id
            or event.deleted_at is not None
            or event.superseded_at is not None
        ):
            return None
        location = (
            db.get(Entity, event.location_entity_id)
            if event.location_entity_id
            else None
        )
        participants = [
            db.get(Entity, entity_id)
            for entity_id in (event.participant_entity_ids or [])
        ]
        participant_names = [
            entity.canonical_name for entity in participants if entity is not None
        ]
        return _snapshot(
            space_id=space_id,
            collection=collection,
            record_type=normalized_type,
            record_id=event.id,
            run_id="",
            title=f"{event.title} · 事件",
            payload={
                "event_id": event.id,
                "event_type": event.event_type,
                "title": event.title,
                "time_start": event.time_start,
                "time_end": event.time_end,
                "time_granularity": event.time_granularity,
                "location_entity_id": event.location_entity_id,
                "location_name": location.canonical_name if location else "",
                "participant_entity_ids": event.participant_entity_ids or [],
                "participant_names": participant_names,
                "attributes": event.attributes_json or {},
                "status": event.status,
                "review_status": event.review_status,
                "confidence": event.confidence,
                "version": event.version,
            },
            locator={"event_type": event.event_type},
        )

    evidence = db.get(Evidence, record_id)
    if evidence is None or evidence.space_id != space_id:
        return None
    report = db.get(Report, evidence.report_id)
    if (
        report is None
        or report.space_id != space_id
        or report.graph_id != graph_id
        or report.deleted_at is not None
    ):
        return None
    return _snapshot(
        space_id=space_id,
        collection=collection,
        record_type=normalized_type,
        record_id=evidence.id,
        run_id="",
        title=f"{report.title} · 原文证据",
        payload={
            "evidence_id": evidence.id,
            "report_id": evidence.report_id,
            "report_title": report.title,
            "page_number": evidence.page_number,
            "paragraph_number": evidence.paragraph_number,
            "quote": evidence.quote,
            "char_start": evidence.char_start,
            "char_end": evidence.char_end,
        },
        locator={
            "report_id": evidence.report_id,
            "page_number": evidence.page_number,
            "paragraph_number": evidence.paragraph_number,
        },
    )
