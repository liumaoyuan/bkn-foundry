from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from .downstream_contract import stable_record_id
from .models import Dataset, DatasetRecord
from .record_storage import dedicated_record_snapshot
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
) -> SourceRecordSnapshot | None:
    if dataset.physical_table:
        row = dedicated_record_snapshot(
            db.get_bind(),
            dataset.physical_table,
            record_id,
        )
        if row is None:
            return None
        current_stable_id = stable_record_id(
            dataset.id,
            row["fingerprint"],
            row["record_key"],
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
        )

    record = db.scalar(
        select(DatasetRecord).where(
            DatasetRecord.id == record_id,
            DatasetRecord.dataset_id == dataset.id,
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
