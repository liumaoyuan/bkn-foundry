# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import json
import hashlib
from dataclasses import dataclass
from contextlib import nullcontext
from typing import Any

from sqlalchemy import delete, inspect, select, text
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.postgresql import insert as postgresql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session

from .models import (
    DatasetRecord,
    DatasetRecordDedupe,
    DatasetRecordRevision,
    DatasetRecordSnapshot,
    DatasetTable,
    IngestionRun,
    new_id,
    utc_now,
)
from .query_safety import ordered_models
from .record_storage import (
    _chunks,
    _quote_table,
    insert_dedicated_records,
    upsert_dedicated_records,
)
from .dataset_table_service import shared_record_conditions, table_uses_physical_storage


@dataclass
class TableWriteResult:
    inserted: int
    updated: int
    duplicates: int
    outcomes: list[dict[str, Any]]


def _parse_json(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value:
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {}
        except ValueError:
            return {}
    return {}


def _existing_physical_rows(
    db: Session,
    table: DatasetTable,
    *,
    record_keys: list[str],
    fingerprints: list[str],
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    quoted = _quote_table(table.physical_table, db.connection())
    available = {
        column["name"]
        for column in inspect(db.connection()).get_columns(table.physical_table)
    }
    selected = [
        "id",
        "table_id" if "table_id" in available else "'' AS table_id",
        "run_id",
        "fingerprint",
        "record_key",
        "data_type",
        "asset_path",
        "source_id" if "source_id" in available else "NULL AS source_id",
        (
            "source_object"
            if "source_object" in available
            else "'' AS source_object"
        ),
        (
            "source_locator"
            if "source_locator" in available
            else "NULL AS source_locator"
        ),
        (
            "raw_locator"
            if "raw_locator" in available
            else "NULL AS raw_locator"
        ),
        "payload",
    ]
    by_key: dict[str, dict[str, Any]] = {}
    by_fingerprint: dict[str, dict[str, Any]] = {}
    with nullcontext(db.connection()) as connection:
        for chunk in _chunks(record_keys):
            placeholders = ", ".join(
                f":record_key_{index}" for index in range(len(chunk))
            )
            rows = connection.execute(
                text(
                    f"SELECT {', '.join(selected)} FROM {quoted} "
                    f"WHERE record_key IN ({placeholders})"
                ),
                {
                    f"record_key_{index}": value
                    for index, value in enumerate(chunk)
                },
            ).mappings()
            for row in rows:
                item = {
                    **dict(row),
                    "payload": _parse_json(row["payload"]),
                    "source_locator": _parse_json(row.get("source_locator")),
                    "raw_locator": _parse_json(row.get("raw_locator")),
                }
                by_key[str(item["record_key"])] = item
        for chunk in _chunks(fingerprints):
            placeholders = ", ".join(
                f":fingerprint_{index}" for index in range(len(chunk))
            )
            rows = connection.execute(
                text(
                    f"SELECT {', '.join(selected)} FROM {quoted} "
                    f"WHERE fingerprint IN ({placeholders})"
                ),
                {
                    f"fingerprint_{index}": value
                    for index, value in enumerate(chunk)
                },
            ).mappings()
            for row in rows:
                item = {
                    **dict(row),
                    "payload": _parse_json(row["payload"]),
                    "source_locator": _parse_json(row.get("source_locator")),
                    "raw_locator": _parse_json(row.get("raw_locator")),
                }
                by_fingerprint[str(item["fingerprint"])] = item
    return by_key, by_fingerprint


def _upsert_dedupe_entries(
    db: Session,
    entries: list[dict[str, Any]],
) -> None:
    if not entries:
        return
    table = DatasetRecordDedupe.__table__
    dialect = db.get_bind().dialect.name
    update_columns = (
        "fingerprint",
        "record_key",
        "file_sha256",
        "pipeline_signature",
        "dedupe_result",
        "record_id",
        "run_id",
        "updated_at",
    )
    for chunk in _chunks(entries, 100):
        if dialect == "sqlite":
            statement = sqlite_insert(table).values(chunk)
            statement = statement.on_conflict_do_update(
                index_elements=["dataset_id", "table_id", "dedupe_key"],
                set_={name: getattr(statement.excluded, name) for name in update_columns},
            )
        elif dialect == "postgresql":
            statement = postgresql_insert(table).values(chunk)
            statement = statement.on_conflict_do_update(
                index_elements=["dataset_id", "table_id", "dedupe_key"],
                set_={name: getattr(statement.excluded, name) for name in update_columns},
            )
        elif dialect in {"mysql", "mariadb"}:
            statement = mysql_insert(table).values(chunk)
            statement = statement.on_duplicate_key_update(
                **{name: getattr(statement.inserted, name) for name in update_columns}
            )
        else:
            statement = table.insert().values(chunk)
        db.execute(statement)


def write_table_records(
    db: Session,
    *,
    table: DatasetTable,
    run: IngestionRun,
    records: list[dict[str, Any]],
    upsert_keys: list[str] | None = None,
) -> TableWriteResult:
    """Deduplicate, upsert, keep revisions, and update the table registry atomically."""
    if not records:
        return TableWriteResult(0, 0, 0, [])
    upsert_keys = list(upsert_keys or [])
    record_keys = sorted(
        {
            str(record.get("record_key") or "")
            for record in records
            if str(record.get("record_key") or "")
        }
    )
    fingerprints = sorted(
        {str(record.get("fingerprint") or "") for record in records}
    )
    existing_by_key, existing_by_fingerprint = _existing_physical_rows(
        db,
        table,
        record_keys=record_keys,
        fingerprints=fingerprints,
    )
    seen_batch_keys: set[str] = set()
    seen_batch_fingerprints: set[str] = set()
    to_write: list[dict[str, Any]] = []
    outcomes: list[dict[str, Any]] = []
    revisions: list[DatasetRecordRevision] = []
    registry_entries: list[dict[str, Any]] = []
    now = utc_now()

    for record in records:
        record = dict(record)
        record["table_id"] = table.id
        fingerprint = str(record["fingerprint"])
        record_key = str(record.get("record_key") or "")
        existing_key = existing_by_key.get(record_key) if record_key else None
        existing_fp = existing_by_fingerprint.get(fingerprint)
        result = "inserted"
        record_id = str(record.get("id") or "")
        before_payload: dict[str, Any] = {}
        before_locator: dict[str, Any] = {}
        before_fingerprint = ""

        if record_key and record_key in seen_batch_keys:
            existing_key = next(
                (
                    item
                    for item in to_write
                    if str(item.get("record_key") or "") == record_key
                ),
                existing_key,
            )
            if existing_key is not None and str(
                existing_key.get("fingerprint") or ""
            ) != fingerprint:
                existing_key.update(record)
                result = "updated"
                record_id = str(existing_key.get("id") or record_id)
                registry_entry = _registry_entry(
                    table=table,
                    run=run,
                    record=record,
                    result=result,
                    record_id=record_id,
                    now=now,
                )
                registry_entries.append(registry_entry)
                outcomes.append(
                    {
                        **registry_entry,
                        "record_id": record_id,
                        "fingerprint": fingerprint,
                        "record_key": record_key,
                    }
                )
                continue
            result = "duplicate"
        elif record_key and existing_key is not None:
            if str(existing_key["fingerprint"]) == fingerprint:
                result = "duplicate"
                record_id = str(existing_key["id"])
            else:
                result = "updated"
                record_id = str(existing_key["id"])
                before_payload = existing_key.get("payload") or {}
                before_locator = existing_key.get("source_locator") or {}
                before_fingerprint = str(existing_key["fingerprint"])
                record["id"] = record_id
                to_write.append(record)
        elif fingerprint in seen_batch_fingerprints or existing_fp is not None:
            result = "duplicate"
            record_id = (
                str(existing_fp["id"])
                if existing_fp is not None
                else record_id
            )
        else:
            result = "inserted"
            to_write.append(record)

        if record_key:
            seen_batch_keys.add(record_key)
        seen_batch_fingerprints.add(fingerprint)
        registry_entry = _registry_entry(
            table=table,
            run=run,
            record=record,
            result=result,
            record_id=record_id,
            now=now,
        )
        registry_entries.append(registry_entry)
        outcome = {
            **registry_entry,
            "record_id": record_id,
            "fingerprint": fingerprint,
            "record_key": record_key,
            "before_payload": before_payload,
            "after_payload": record["payload"],
        }
        outcomes.append(outcome)
        if result == "updated":
            revisions.append(
                DatasetRecordRevision(
                    dataset_id=table.dataset_id,
                    table_id=table.id,
                    record_id=record_id,
                    run_id=run.id,
                    revision_number=table.table_revision + 1,
                    change_type="updated",
                    before_fingerprint=before_fingerprint,
                    after_fingerprint=fingerprint,
                    before_payload=before_payload,
                    after_payload=record["payload"],
                    before_source_locator=before_locator,
                    after_source_locator=record.get("source_locator") or {},
                )
            )

    with nullcontext(db.connection()) as connection:
        if to_write:
            if upsert_keys or revisions:
                upsert_dedicated_records(
                    connection,
                    table.physical_table,
                    to_write,
                )
            else:
                insert_dedicated_records(
                    connection,
                    table.physical_table,
                    to_write,
                )
        _upsert_dedupe_entries(db, registry_entries)
    for revision in revisions:
        db.add(revision)
    inserted = sum(1 for outcome in outcomes if outcome["dedupe_result"] == "inserted")
    updated = sum(1 for outcome in outcomes if outcome["dedupe_result"] == "updated")
    duplicates = sum(1 for outcome in outcomes if outcome["dedupe_result"] == "duplicate")
    return TableWriteResult(
        inserted=inserted,
        updated=updated,
        duplicates=duplicates,
        outcomes=outcomes,
    )


def _registry_entry(
    *,
    table: DatasetTable,
    run: IngestionRun,
    record: dict[str, Any],
    result: str,
    record_id: str,
    now,
) -> dict[str, Any]:
    record_key = str(record.get("record_key") or "")
    fingerprint = str(record["fingerprint"])
    return {
        "id": f"dd-{table.id[:10]}-{fingerprint[:17]}",
        "dataset_id": table.dataset_id,
        "table_id": table.id,
        "dedupe_key": (
            f"key:{record_key}" if record_key else f"fp:{fingerprint}"
        )[:128],
        "fingerprint": fingerprint,
        "record_key": record_key,
        "file_sha256": run.fingerprint,
        "pipeline_signature": run.pipeline_signature or run.template_code,
        "dedupe_result": result,
        "record_id": record_id,
        "run_id": run.id,
        "created_at": now,
        "updated_at": now,
    }


def create_version_snapshot(
    db: Session,
    *,
    table: DatasetTable,
    run: IngestionRun,
    outcomes: list[dict[str, Any]] | None = None,
) -> int:
    """Persist the complete current table view for historical read/compare/restore."""
    db.query(DatasetRecordSnapshot).filter(
        DatasetRecordSnapshot.run_id == run.id
    ).delete(synchronize_session=False)
    outcome_by_fingerprint = {
        str(item.get("fingerprint") or ""): item
        for item in (outcomes or [])
    }
    snapshots: list[dict[str, Any]] = []
    snapshot_created_at = utc_now()
    if table_uses_physical_storage(db, table):
        quoted = _quote_table(table.physical_table, db.connection())
        available = {
            column["name"]
            for column in inspect(db.connection()).get_columns(table.physical_table)
        }
        selected = [
            "id",
            "run_id",
            "fingerprint",
            "record_key",
            "data_type",
            "payload",
            "source_id" if "source_id" in available else "NULL AS source_id",
            (
                "source_object"
                if "source_object" in available
                else "'' AS source_object"
            ),
            (
                "source_locator"
                if "source_locator" in available
                else "NULL AS source_locator"
            ),
            (
                "raw_locator"
                if "raw_locator" in available
                else "NULL AS raw_locator"
            ),
            "asset_path",
        ]
        with nullcontext(db.connection()) as connection:
            stream = connection.execution_options(stream_results=True).execute(
                text(
                    f"SELECT {', '.join(selected)} FROM {quoted} "
                    "ORDER BY created_at ASC, id ASC"
                )
            )
            while True:
                batch = stream.mappings().fetchmany(500)
                if not batch:
                    break
                for row in batch:
                    fingerprint = str(row["fingerprint"] or "")
                    outcome = outcome_by_fingerprint.get(fingerprint, {})
                    snapshots.append(
                        {
                            "id": new_id(),
                            "dataset_id": table.dataset_id,
                            "table_id": table.id,
                            "run_id": run.id,
                            "record_id": str(row["id"] or ""),
                            "record_key": str(row["record_key"] or ""),
                            "fingerprint": fingerprint,
                            "data_type": str(row["data_type"] or "row"),
                            "payload": _parse_json(row["payload"]),
                            "raw_locator": _parse_json(row.get("raw_locator")),
                            "source_id": (
                                str(row["source_id"])
                                if row.get("source_id") is not None
                                else None
                            ),
                            "source_object": str(row.get("source_object") or ""),
                            "source_locator": _parse_json(row.get("source_locator")),
                            "asset_path": str(row.get("asset_path") or ""),
                            "change_type": str(
                                outcome.get("dedupe_result") or "unchanged"
                            ),
                            "created_at": snapshot_created_at,
                        }
                    )
    else:
        records = ordered_models(
            db,
            select(DatasetRecord).where(
                    *shared_record_conditions(
                        dataset_id=table.dataset_id,
                        table=table,
                    ),
                    DatasetRecord.is_deleted.is_(False),
            ),
            model=DatasetRecord,
            order_by=(
                    DatasetRecord.created_at.asc(),
                    DatasetRecord.id.asc(),
            ),
        )
        for record in records:
            outcome = outcome_by_fingerprint.get(record.fingerprint, {})
            snapshots.append(
                {
                    "id": new_id(),
                    "dataset_id": table.dataset_id,
                    "table_id": table.id,
                    "run_id": run.id,
                    "record_id": record.id,
                    "record_key": record.record_key,
                    "fingerprint": record.fingerprint,
                    "data_type": record.data_type,
                    "payload": record.payload or {},
                    "raw_locator": record.raw_locator or {},
                    "source_id": record.source_id,
                    "source_object": record.source_object or "",
                    "source_locator": record.source_locator or {},
                    "asset_path": record.asset_path or "",
                    "change_type": str(outcome.get("dedupe_result") or "unchanged"),
                    "created_at": snapshot_created_at,
                }
            )
    for chunk in _chunks(snapshots, 500):
        db.execute(DatasetRecordSnapshot.__table__.insert(), chunk)
    return len(snapshots)


def load_version_snapshot(
    db: Session,
    table: DatasetTable,
    run_id: str,
) -> list[dict[str, Any]]:
    snapshots = ordered_models(
        db,
        select(DatasetRecordSnapshot).where(
                DatasetRecordSnapshot.table_id == table.id,
                DatasetRecordSnapshot.run_id == run_id,
        ),
        model=DatasetRecordSnapshot,
        order_by=(
                DatasetRecordSnapshot.created_at.asc(),
                DatasetRecordSnapshot.id.asc(),
        ),
    )
    if snapshots:
        run_ids = {str(item.run_id or "") for item in snapshots}
        run_times = {
            str(run_id_value): created_at
            for run_id_value, created_at in db.execute(
                select(IngestionRun.id, IngestionRun.created_at).where(
                    IngestionRun.id.in_(run_ids)
                )
            ).all()
        } if run_ids else {}

        def snapshot_order_key(item: DatasetRecordSnapshot) -> tuple[Any, ...]:
            locator = item.source_locator or {}
            payload = item.payload or {}
            try:
                row_number = int(locator.get("row_number") or 0)
            except (TypeError, ValueError):
                row_number = 0
            if row_number <= 0:
                raw_index = (
                    payload.get("chunkIndex")
                    if payload.get("chunkIndex") is not None
                    else payload.get("page_number")
                    if payload.get("page_number") is not None
                    else payload.get("pageIndex")
                )
                try:
                    row_number = int(raw_index) + 1
                except (TypeError, ValueError):
                    row_number = 0
            run_created_at = run_times.get(str(item.run_id or ""))
            return (
                run_created_at.isoformat()
                if hasattr(run_created_at, "isoformat")
                else str(run_created_at or ""),
                str(item.run_id or ""),
                row_number,
                str(item.record_id or item.id or ""),
            )

        return [
            {
                "id": item.record_id or item.id,
                "run_id": item.run_id,
                "record_key": item.record_key,
                "fingerprint": item.fingerprint,
                "data_type": item.data_type,
                "payload": item.payload or {},
                "raw_locator": item.raw_locator or {},
                "source_id": item.source_id,
                "source_object": item.source_object,
                "source_locator": item.source_locator or {},
                "asset_path": item.asset_path,
                "change_type": item.change_type,
            }
            for item in sorted(snapshots, key=snapshot_order_key)
        ]
    # Compatibility for pre-migration runs.
    if table_uses_physical_storage(db, table):
        quoted = _quote_table(table.physical_table, db.connection())
        with nullcontext(db.connection()) as connection:
            rows = connection.execute(
                text(
                    f"SELECT id, run_id, fingerprint, record_key, data_type, "
                    f"payload, source_id, source_object, source_locator, asset_path "
                    f"FROM {quoted} WHERE run_id = :run_id "
                    "ORDER BY created_at ASC, id ASC"
                ),
                {"run_id": run_id},
            ).mappings()
            return [
                {
                    "id": str(row["id"]),
                    "run_id": str(row["run_id"]),
                    "record_key": str(row["record_key"] or ""),
                    "fingerprint": str(row["fingerprint"] or ""),
                    "data_type": str(row["data_type"] or "row"),
                    "payload": _parse_json(row["payload"]),
                    "raw_locator": {},
                    "source_id": row["source_id"],
                    "source_object": str(row["source_object"] or ""),
                    "source_locator": _parse_json(row["source_locator"]),
                    "asset_path": str(row["asset_path"] or ""),
                    "change_type": "unchanged",
                }
                for row in rows
            ]
    records = ordered_models(
        db,
        select(DatasetRecord).where(
                *shared_record_conditions(
                    dataset_id=table.dataset_id,
                    table=table,
                ),
                DatasetRecord.run_id == run_id,
        ),
        model=DatasetRecord,
        order_by=(
            DatasetRecord.created_at.asc(),
            DatasetRecord.id.asc(),
        ),
    )
    return [
        {
            "id": record.id,
            "run_id": record.run_id,
            "record_key": record.record_key,
            "fingerprint": record.fingerprint,
            "data_type": record.data_type,
            "payload": record.payload or {},
            "raw_locator": record.raw_locator or {},
            "source_id": record.source_id,
            "source_object": record.source_object or "",
            "source_locator": record.source_locator or {},
            "asset_path": record.asset_path or "",
            "change_type": "unchanged",
        }
        for record in records
    ]


def _record_identity(record: dict[str, Any]) -> str:
    return str(record.get("record_key") or "") or str(
        record.get("fingerprint") or ""
    )


def compare_record_sets(
    left_records: list[dict[str, Any]],
    right_records: list[dict[str, Any]],
    *,
    sample_limit: int = 100,
) -> dict[str, Any]:
    left = {_record_identity(item): item for item in left_records}
    right = {_record_identity(item): item for item in right_records}
    added = [right[key] for key in right if key not in left]
    deleted = [left[key] for key in left if key not in right]
    modified: list[dict[str, Any]] = []
    unchanged = 0
    for key in left.keys() & right.keys():
        before = left[key]
        after = right[key]
        if (
            before.get("fingerprint") == after.get("fingerprint")
            and (before.get("payload") or {}) == (after.get("payload") or {})
        ):
            unchanged += 1
            continue
        before_payload = before.get("payload") or {}
        after_payload = after.get("payload") or {}
        changed_fields = {
            field: {
                "before": before_payload.get(field),
                "after": after_payload.get(field),
            }
            for field in set(before_payload) | set(after_payload)
            if before_payload.get(field) != after_payload.get(field)
        }
        modified.append(
            {
                "identity": key,
                "before": before,
                "after": after,
                "changed_fields": changed_fields,
            }
        )
    return {
        "added_count": len(added),
        "modified_count": len(modified),
        "deleted_count": len(deleted),
        "unchanged_count": unchanged,
        "added": added[:sample_limit],
        "modified": modified[:sample_limit],
        "deleted": deleted[:sample_limit],
    }


def current_table_records(
    db: Session,
    table: DatasetTable,
) -> list[dict[str, Any]]:
    if not table.current_run_id:
        return []
    snapshot = load_version_snapshot(db, table, table.current_run_id)
    if snapshot:
        return snapshot
    if table_uses_physical_storage(db, table):
        quoted = _quote_table(table.physical_table, db.connection())
        with nullcontext(db.connection()) as connection:
            rows = connection.execute(
                text(
                    f"SELECT id, run_id, fingerprint, record_key, data_type, "
                    f"payload, source_id, source_object, source_locator, asset_path "
                    f"FROM {quoted} ORDER BY created_at ASC, id ASC"
                )
            ).mappings()
            return [
                {
                    "id": str(row["id"]),
                    "run_id": str(row["run_id"]),
                    "record_key": str(row["record_key"] or ""),
                    "fingerprint": str(row["fingerprint"] or ""),
                    "data_type": str(row["data_type"] or "row"),
                    "payload": _parse_json(row["payload"]),
                    "raw_locator": {},
                    "source_id": row["source_id"],
                    "source_object": str(row["source_object"] or ""),
                    "source_locator": _parse_json(row["source_locator"]),
                    "asset_path": str(row["asset_path"] or ""),
                    "change_type": "unchanged",
                }
                for row in rows
            ]
    records = list(
        db.scalars(
            select(DatasetRecord).where(
                *shared_record_conditions(
                    dataset_id=table.dataset_id,
                    table=table,
                ),
                DatasetRecord.is_deleted.is_(False),
            )
        ).all()
    )
    return [
        {
            "id": record.id,
            "record_key": record.record_key,
            "fingerprint": record.fingerprint,
            "data_type": record.data_type,
            "payload": record.payload or {},
            "raw_locator": record.raw_locator or {},
            "source_id": record.source_id,
            "source_object": record.source_object or "",
            "source_locator": record.source_locator or {},
            "asset_path": record.asset_path or "",
            "change_type": "unchanged",
        }
        for record in records
    ]


def replace_current_records(
    db: Session,
    *,
    table: DatasetTable,
    run: IngestionRun,
    target_records: list[dict[str, Any]],
    outcomes: list[dict[str, Any]],
) -> tuple[int, int, int]:
    """Replace the current table view for restore/rebuild operations."""
    if table_uses_physical_storage(db, table):
        quoted = _quote_table(table.physical_table, db.connection())
        with nullcontext(db.connection()) as connection:
            connection.execute(text(f"DELETE FROM {quoted}"))
    else:
        db.query(DatasetRecord).filter(
            *shared_record_conditions(
                dataset_id=table.dataset_id,
                table=table,
            )
        ).delete(synchronize_session=False)
    now = utc_now()
    physical_records = [
        {
            "id": str(item.get("id") or f"{run.id[:20]}{index:012x}"[:32]),
            "table_id": table.id,
            "run_id": run.id,
            "fingerprint": str(item.get("fingerprint") or ""),
            "record_key": str(item.get("record_key") or ""),
            "data_type": str(item.get("data_type") or "row"),
            "asset_path": str(item.get("asset_path") or ""),
            "source_id": item.get("source_id"),
            "source_object": str(item.get("source_object") or ""),
            "source_locator": item.get("source_locator") or {},
            "raw_locator": item.get("raw_locator") or {},
            "row_index": index,
            "payload": item.get("payload") or {},
            "created_at": now,
        }
        for index, item in enumerate(target_records)
    ]
    with nullcontext(db.connection()) as connection:
        if table_uses_physical_storage(db, table):
            insert_dedicated_records(
                connection,
                table.physical_table,
                physical_records,
            )
        else:
            for item in physical_records:
                db.add(
                    DatasetRecord(
                        id=item["id"],
                        dataset_id=table.dataset_id,
                        table_id=table.id,
                        run_id=run.id,
                        fingerprint=item["fingerprint"],
                        record_key=item["record_key"],
                        data_type=item["data_type"],
                        asset_path=item["asset_path"],
                        source_id=item["source_id"],
                        source_object=item["source_object"],
                        source_locator=item["source_locator"],
                        raw_locator=item["raw_locator"],
                        payload=item["payload"],
                    )
                )
        db.query(DatasetRecordDedupe).filter(
            DatasetRecordDedupe.table_id == table.id
        ).delete(synchronize_session=False)
        registry_entries = [
            _registry_entry(
                table=table,
                run=run,
                record=record,
                result="restored",
                record_id=str(record["id"]),
                now=now,
            )
            for record in physical_records
        ]
        _upsert_dedupe_entries(db, registry_entries)
    for outcome in outcomes:
        if outcome.get("change_type") not in {"modified", "deleted"}:
            continue
        after = outcome.get("after") or {}
        before = outcome.get("before") or {}
        record_id = str(
            after.get("id")
            or before.get("id")
            or hashlib.sha256(
                str(
                    before.get("record_key")
                    or before.get("fingerprint")
                    or len(physical_records)
                ).encode("utf-8")
            )
            .hexdigest()[:32]
        )
        db.add(
            DatasetRecordRevision(
                dataset_id=table.dataset_id,
                table_id=table.id,
                record_id=record_id,
                run_id=run.id,
                revision_number=table.table_revision + 1,
                change_type=str(outcome["change_type"]),
                before_fingerprint=str(before.get("fingerprint") or ""),
                after_fingerprint=str(after.get("fingerprint") or ""),
                before_payload=before.get("payload") or {},
                after_payload=after.get("payload") or {},
                before_source_locator=before.get("source_locator") or {},
                after_source_locator=after.get("source_locator") or {},
            )
        )
    inserted = sum(1 for item in outcomes if item.get("change_type") == "added")
    deleted = sum(1 for item in outcomes if item.get("change_type") == "deleted")
    modified = sum(1 for item in outcomes if item.get("change_type") == "modified")
    return inserted, modified, deleted


def restore_table_rows_without_version(
    db: Session,
    *,
    table: DatasetTable,
    records: list[dict[str, Any]],
) -> None:
    """Rollback a failed physical-table write to the prior current snapshot."""
    now = utc_now()
    fallback_run_id = table.current_run_id or ""
    physical_records = [
        {
            "id": str(
                item.get("id")
                or hashlib.sha256(
                    (
                        str(item.get("record_key") or "")
                        + ":"
                        + str(item.get("fingerprint") or "")
                    ).encode("utf-8")
                ).hexdigest()[:32]
            ),
            "table_id": table.id,
            "run_id": str(item.get("run_id") or fallback_run_id),
            "fingerprint": str(item.get("fingerprint") or ""),
            "record_key": str(item.get("record_key") or ""),
            "data_type": str(item.get("data_type") or "row"),
            "asset_path": str(item.get("asset_path") or ""),
            "source_id": item.get("source_id"),
            "source_object": str(item.get("source_object") or ""),
            "source_locator": item.get("source_locator") or {},
            "raw_locator": item.get("raw_locator") or {},
            "row_index": index,
            "payload": item.get("payload") or {},
            "created_at": now,
        }
        for index, item in enumerate(records)
    ]
    with nullcontext(db.connection()) as connection:
        if table_uses_physical_storage(db, table):
            quoted = _quote_table(table.physical_table, connection)
            connection.execute(text(f"DELETE FROM {quoted}"))
            if physical_records:
                insert_dedicated_records(
                    connection,
                    table.physical_table,
                    physical_records,
                )
        else:
            db.query(DatasetRecord).filter(
                *shared_record_conditions(
                    dataset_id=table.dataset_id,
                    table=table,
                )
            ).delete(synchronize_session=False)
            for item in physical_records:
                db.add(
                    DatasetRecord(
                        id=item["id"],
                        dataset_id=table.dataset_id,
                        table_id=table.id,
                        run_id=item["run_id"],
                        fingerprint=item["fingerprint"],
                        record_key=item["record_key"],
                        data_type=item["data_type"],
                        asset_path=item["asset_path"],
                        source_id=item["source_id"],
                        source_object=item["source_object"],
                        source_locator=item["source_locator"],
                        raw_locator=item["raw_locator"],
                        payload=item["payload"],
                    )
                )
        db.query(DatasetRecordDedupe).filter(
            DatasetRecordDedupe.table_id == table.id
        ).delete(synchronize_session=False)
        registry_entries = []
        for record in physical_records:
            registry_entries.append(
                {
                    "id": f"dd-{table.id[:10]}-{record['fingerprint'][:17]}",
                    "dataset_id": table.dataset_id,
                    "table_id": table.id,
                    "dedupe_key": (
                        f"key:{record['record_key']}"
                        if record["record_key"]
                        else f"fp:{record['fingerprint']}"
                    )[:128],
                    "fingerprint": record["fingerprint"],
                    "record_key": record["record_key"],
                    "file_sha256": "",
                    "pipeline_signature": "",
                    "dedupe_result": "restored",
                    "record_id": record["id"],
                    "run_id": record["run_id"],
                    "created_at": now,
                    "updated_at": now,
                }
            )
        _upsert_dedupe_entries(db, registry_entries)
    table.record_count = len(physical_records)


def delete_stale_source_records(
    db: Session,
    *,
    table: DatasetTable,
    source_id: str | None,
    source_object: str,
    keep_fingerprints: set[str],
) -> list[dict[str, Any]]:
    """Remove rows no longer present in a source or whole-table snapshot."""
    deleted: list[dict[str, Any]] = []
    if table_uses_physical_storage(db, table):
        quoted = _quote_table(table.physical_table, db.connection())
        conditions: list[str] = []
        params: dict[str, Any] = {}
        if source_object:
            conditions.append("source_object = :source_object")
            params["source_object"] = source_object
        if source_id and source_object:
            conditions.append("source_id = :source_id")
            params["source_id"] = source_id
        where_sql = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        with nullcontext(db.connection()) as connection:
            rows = connection.execute(
                text(
                    f"SELECT id, run_id, fingerprint, record_key, data_type, "
                    f"payload, source_id, source_object, source_locator, "
                    f"raw_locator, asset_path FROM {quoted} "
                    f"{where_sql}"
                ),
                params,
            ).mappings()
            stale = [
                row
                for row in rows
                if str(row["fingerprint"]) not in keep_fingerprints
            ]
            for row in stale:
                deleted.append(
                    {
                        "id": str(row["id"]),
                        "run_id": str(row["run_id"]),
                        "fingerprint": str(row["fingerprint"]),
                        "record_key": str(row["record_key"] or ""),
                        "data_type": str(row["data_type"] or "row"),
                        "payload": _parse_json(row["payload"]),
                        "source_id": row["source_id"],
                        "source_object": str(row["source_object"] or ""),
                        "source_locator": _parse_json(row["source_locator"]),
                        "raw_locator": _parse_json(row["raw_locator"]),
                        "asset_path": str(row["asset_path"] or ""),
                    }
                )
            for chunk in _chunks([str(row["id"]) for row in stale], 200):
                placeholders = ", ".join(
                    f":record_id_{index}" for index in range(len(chunk))
                )
                connection.execute(
                    text(
                        f"DELETE FROM {quoted} WHERE id IN ({placeholders})"
                    ),
                    {
                        f"record_id_{index}": record_id
                        for index, record_id in enumerate(chunk)
                    },
                )
    else:
        query = select(DatasetRecord).where(
            *shared_record_conditions(
                dataset_id=table.dataset_id,
                table=table,
            ),
        )
        if source_object:
            query = query.where(
                DatasetRecord.source_object == source_object
            )
        if source_id and source_object:
            query = query.where(DatasetRecord.source_id == source_id)
        records = list(db.scalars(query).all())
        stale_records = [
            record
            for record in records
            if record.fingerprint not in keep_fingerprints
        ]
        for record in stale_records:
            deleted.append(
                {
                    "id": record.id,
                    "run_id": record.run_id,
                    "fingerprint": record.fingerprint,
                    "record_key": record.record_key,
                    "data_type": record.data_type,
                    "payload": record.payload or {},
                    "source_id": record.source_id,
                    "source_object": record.source_object or "",
                    "source_locator": record.source_locator or {},
                    "raw_locator": record.raw_locator or {},
                    "asset_path": record.asset_path or "",
                }
            )
        for record in stale_records:
            db.delete(record)
    if deleted:
        fingerprints = {
            item["fingerprint"] for item in deleted if item["fingerprint"]
        }
        record_keys = {
            item["record_key"] for item in deleted if item["record_key"]
        }
        dedupe_rows = list(
            db.scalars(
                select(DatasetRecordDedupe).where(
                    DatasetRecordDedupe.table_id == table.id
                )
            ).all()
        )
        for row in dedupe_rows:
            if (
                row.fingerprint in fingerprints
                or (row.record_key and row.record_key in record_keys)
            ):
                db.delete(row)
    return deleted
