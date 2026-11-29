from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.orm import Session

from .downstream_contract import stable_record_id
from .models import Dataset, DatasetRecord
from .record_storage import dedicated_record_identity


def source_record_matches(
    db: Session,
    dataset: Dataset,
    *,
    record_id: str,
    stable_record_id_value: str,
) -> bool:
    """Check that the record belongs to this dataset and keeps the same identity."""
    if dataset.physical_table:
        identity = dedicated_record_identity(
            db.get_bind(),
            dataset.physical_table,
            record_id,
        )
        if identity is None:
            return False
        current_stable_id = stable_record_id(
            dataset.id,
            identity["fingerprint"],
            identity["record_key"],
        )
        return current_stable_id == stable_record_id_value

    record = db.scalar(
        select(DatasetRecord).where(
            DatasetRecord.id == record_id,
            DatasetRecord.dataset_id == dataset.id,
        )
    )
    return (
        record is not None
        and record.stable_record_id == stable_record_id_value
    )
