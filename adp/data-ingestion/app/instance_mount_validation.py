from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from .downstream_contract import stable_record_id
from .dataset_table_service import stable_record_id_for_table
from .models import Dataset, DatasetRecord, DatasetTable
from .record_storage import (
    dedicated_record_identity,
    dedicated_record_snapshot,
)
from .storage import storage


@dataclass(frozen=True)
class SourceRecordSnapshot:
    record_id: str
    stable_record_id: str
    content_fingerprint: str
    run_id: str
    data_type: str
    payload: dict[str, Any]
    asset_path: str
    source_id: str | None
    source_object: str
    source_locator: dict[str, Any]
    table_id: str = ""
    table_name: str = ""


def source_content_fingerprint(
    *,
    data_type: str,
    payload: dict[str, Any],
    asset_path: str,
) -> str:
    stored_hash = str(payload.get("sha256") or "").strip()
    if stored_hash and len(stored_hash) == 64:
        return stored_hash
    if asset_path:
        try:
            content = storage.read_bytes(asset_path)
            if content:
                return hashlib.sha256(content).hexdigest()
        except Exception:
            pass
    canonical = json.dumps(
        {"data_type": data_type, "payload": payload},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def load_source_record_snapshot(
    db: Session,
    dataset: Dataset,
    *,
    record_id: str,
    stable_record_id_value: str,
    table_id: str = "",
) -> SourceRecordSnapshot | None:
    candidate_tables: list[DatasetTable] = []
    if table_id:
        target = db.get(DatasetTable, table_id)
        if target is None or target.dataset_id != dataset.id:
            return None
        candidate_tables = [target]
    else:
        default = db.scalar(
            select(DatasetTable)
            .where(
                DatasetTable.dataset_id == dataset.id,
                DatasetTable.is_default.is_(True),
            )
            .limit(1)
        )
        if default is not None:
            candidate_tables.append(default)
        candidate_tables.extend(
            table
            for table in db.scalars(
                select(DatasetTable).where(
                    DatasetTable.dataset_id == dataset.id
                )
            )
            if table.id not in {item.id for item in candidate_tables}
        )

    for table in candidate_tables:
        if not table.physical_table:
            continue
        identity = dedicated_record_identity(
            db.get_bind(),
            table.physical_table,
            record_id,
        )
        if identity is None:
            continue
        row = dedicated_record_snapshot(
            db.get_bind(),
            table.physical_table,
            record_id,
        )
        if row is None:
            return None
        current_stable_id = stable_record_id_for_table(
            dataset_id=dataset.id,
            table=table,
            fingerprint=row["fingerprint"],
            record_key=row["record_key"],
        )
        if current_stable_id != stable_record_id_value:
            return None
        return SourceRecordSnapshot(
            record_id=row["id"],
            stable_record_id=current_stable_id,
            content_fingerprint=source_content_fingerprint(
                data_type=row["data_type"],
                payload=row["payload"],
                asset_path=row["asset_path"],
            ),
            run_id=row["run_id"],
            data_type=row["data_type"],
            payload=row["payload"],
            asset_path=row["asset_path"],
            source_id=(
                str(row["source_id"])
                if row.get("source_id") is not None
                else None
            ),
            source_object=row["source_object"],
            source_locator=row["source_locator"],
            table_id=table.id,
            table_name=table.display_name,
        )

    table_filter = (
        [DatasetRecord.table_id == table_id]
        if table_id
        else []
    )
    record = db.scalar(
        select(DatasetRecord).where(
            DatasetRecord.id == record_id,
            DatasetRecord.dataset_id == dataset.id,
            *table_filter,
        )
    )
    if record is None or record.stable_record_id != stable_record_id_value:
        return None
    return SourceRecordSnapshot(
        record_id=record.id,
        stable_record_id=record.stable_record_id,
        content_fingerprint=source_content_fingerprint(
            data_type=record.data_type,
            payload=record.payload or {},
            asset_path=record.asset_path or "",
        ),
        run_id=record.run_id,
        data_type=record.data_type,
        payload=record.payload or {},
        asset_path=record.asset_path or "",
        source_id=record.source_id,
        source_object=record.source_object or "",
        source_locator=record.source_locator or {},
        table_id=record.table_id or "",
        table_name=record.table.display_name if record.table else "",
    )


def source_record_matches(
    db: Session,
    dataset: Dataset,
    *,
    record_id: str,
    stable_record_id_value: str,
) -> bool:
    """Check that the record belongs to this dataset and keeps the same identity."""
    return (
        load_source_record_snapshot(
            db,
            dataset,
            record_id=record_id,
            stable_record_id_value=stable_record_id_value,
        )
        is not None
    )
