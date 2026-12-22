from __future__ import annotations

from typing import Any, Iterable, Iterator

from sqlalchemy import func
from sqlalchemy.orm import Session


ORDERED_MODEL_FETCH_BATCH_SIZE = 500


def count_models(db: Session, statement: Any, *, model: Any) -> int:
    """Count filtered rows without selecting their large payload columns."""

    count_statement = statement.order_by(None).with_only_columns(
        func.count(model.id),
        maintain_column_froms=True,
    )
    return int(db.scalar(count_statement) or 0)


def iter_ordered_models(
    db: Session,
    statement: Any,
    *,
    model: Any,
    order_by: Iterable[Any],
    offset: int | None = None,
    limit: int | None = None,
) -> Iterator[Any]:
    """Sort lightweight IDs first, then fetch full rows without a sort buffer.

    Rows in data ingestion and report graph tables can contain large JSON or
    text columns. Sorting the full row makes MySQL/MariaDB materialize those
    payloads in its sort buffer and can fail with error 1038 even for a small
    result set. Keeping the ordering query to the primary key avoids that
    failure while preserving the exact ordering.
    """

    ordered_id_statement = (
        statement.order_by(None)
        .with_only_columns(model.id, maintain_column_froms=True)
        .order_by(*tuple(order_by))
    )
    if offset is not None:
        ordered_id_statement = ordered_id_statement.offset(offset)
    if limit is not None:
        ordered_id_statement = ordered_id_statement.limit(limit)
    ordered_ids = list(db.scalars(ordered_id_statement).all())
    if not ordered_ids:
        return
    for start in range(0, len(ordered_ids), ORDERED_MODEL_FETCH_BATCH_SIZE):
        batch = ordered_ids[start : start + ORDERED_MODEL_FETCH_BATCH_SIZE]
        rows_by_id: dict[Any, Any] = {}
        row_statement = (
            statement.order_by(None)
            .offset(None)
            .limit(None)
            .where(model.id.in_(batch))
        )
        for row in db.scalars(row_statement).all():
            rows_by_id[row.id] = row
        for item_id in batch:
            if item_id in rows_by_id:
                yield rows_by_id[item_id]


def ordered_models(
    db: Session,
    statement: Any,
    *,
    model: Any,
    order_by: Iterable[Any],
    offset: int | None = None,
    limit: int | None = None,
) -> list[Any]:
    return list(
        iter_ordered_models(
            db,
            statement,
            model=model,
            order_by=order_by,
            offset=offset,
            limit=limit,
        )
    )
