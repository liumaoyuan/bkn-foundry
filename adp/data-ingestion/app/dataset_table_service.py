# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from sqlalchemy import func, inspect, or_, select
from sqlalchemy.orm import Session

from .models import (
    AgentBatchGroup,
    AgentBatchItem,
    AgentBatchRun,
    AutoScanEvent,
    AutoScanJob,
    AutoScanRun,
    DataQualityCheck,
    DataSourceRoute,
    Dataset,
    DatasetPublication,
    DatasetRecord,
    DatasetRecordDedupe,
    DatasetRecordRevision,
    DatasetRecordSnapshot,
    DatasetTable,
    DatasetTablePublication,
    IngestionBatch,
    IngestionRun,
    new_id,
    utc_now,
)
from .record_storage import count_dedicated_records, ensure_record_table
from .record_contract import normalize_field_schema, normalize_field_type
from .cleaning import cleaning_rule_version, resolve_cleaning_rules
from .query_safety import ordered_models


_MAX_TABLE_NAME_LENGTH = 64
def _ascii_fragment(value: str, *, fallback: str, limit: int) -> str:
    raw = unicodedata.normalize("NFKD", str(value or ""))
    token = re.sub(
        r"[^a-zA-Z0-9]+",
        "_",
        raw.encode("ascii", "ignore").decode("ascii").lower(),
    ).strip("_")
    return (token or fallback)[:limit].strip("_") or fallback


def normalize_table_display_name(value: str, *, fallback: str = "数据表") -> str:
    normalized = " ".join(
        unicodedata.normalize("NFKC", str(value or "")).split()
    ).strip()
    return (normalized or fallback)[:160]


def table_slug(value: str, *, fallback: str = "table") -> str:
    normalized = normalize_table_display_name(value, fallback=fallback).casefold()
    raw = unicodedata.normalize("NFKD", normalized)
    token = re.sub(
        r"[^a-z0-9]+",
        "-",
        raw.encode("ascii", "ignore").decode("ascii").lower(),
    ).strip("-")
    if not token or any(ord(char) > 127 for char in normalized):
        token = f"{fallback}-{hashlib.sha256(normalized.encode('utf-8')).hexdigest()[:10]}"
    return token[:120].strip("-") or fallback


def table_type_for(
    *,
    data_type: str = "mixed",
    file_type: str = "",
    preview_type: str = "",
) -> str:
    concrete = str(file_type or "").strip().lower()
    if concrete in {"image", "video", "document"}:
        return concrete
    if concrete in {"pdf", "txt"}:
        return "document"
    if concrete in {"csv", "excel"}:
        return "tabular"
    concrete_preview = str(preview_type or "").strip().lower()
    if concrete_preview == "document":
        return "document"
    if concrete_preview == "media":
        return "mixed"
    normalized = str(data_type or "").strip().lower()
    if normalized in {"tabular", "document", "image", "video", "mixed"}:
        return normalized
    return "mixed"


def _scalar_type(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    if isinstance(value, (list, tuple)):
        return "array"
    if isinstance(value, dict):
        return "object"
    text = unicodedata.normalize("NFKC", str(value)).strip()
    if not text:
        return "null"
    lowered = text.casefold()
    if lowered in {"true", "false", "yes", "no", "y", "n", "是", "否"}:
        return "boolean"
    numeric_text = (
        text.replace(",", "")
        .replace(" ", "")
        .replace("\u00a0", "")
    )
    for symbol in "¥￥$€£元":
        numeric_text = numeric_text.replace(symbol, "")
    if numeric_text.startswith("(") and numeric_text.endswith(")"):
        numeric_text = numeric_text[1:-1]
    if re.fullmatch(r"[+-]?\d+", numeric_text):
        if re.fullmatch(r"[+-]?0\d+", numeric_text):
            return "string"
        return "integer"
    if re.fullmatch(r"[+-]?(?:\d+\.\d*|\d*\.\d+)", numeric_text):
        return "number"
    iso_candidate = text.replace("Z", "+00:00")
    try:
        datetime.fromisoformat(iso_candidate)
        return (
            "datetime"
            if re.search(r"[ T]\d{2}:\d{2}", text)
            else "date"
        )
    except ValueError:
        pass
    for pattern in (
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d %H:%M",
        "%Y.%m.%d %H:%M:%S",
        "%Y.%m.%d %H:%M",
        "%Y年%m月%d日 %H:%M:%S",
        "%Y年%m月%d日 %H:%M",
    ):
        try:
            datetime.strptime(text, pattern)
            return "datetime"
        except ValueError:
            continue
    for pattern in ("%Y/%m/%d", "%Y.%m.%d", "%Y年%m月%d日"):
        try:
            datetime.strptime(text, pattern)
            return "date"
        except ValueError:
            continue
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}[ T].+", text):
        return "datetime"
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return "date"
    return "string"


def _summarize_types(
    values: list[str],
    *,
    allow_majority: bool = False,
) -> str:
    concrete = {value for value in values if value != "null"}
    if not concrete:
        return "string"
    if concrete <= {"integer", "number"}:
        return "number" if "number" in concrete else "integer"
    if concrete <= {"date", "datetime"}:
        return "datetime" if "datetime" in concrete else "date"
    if len(concrete) == 1:
        return next(iter(concrete))
    if allow_majority:
        counts = Counter(value for value in values if value != "null")
        total = sum(counts.values())
        if total:
            numeric_count = counts["integer"] + counts["number"]
            if numeric_count / total >= 0.8:
                return "number" if counts["number"] else "integer"
            temporal_count = counts["date"] + counts["datetime"]
            if temporal_count / total >= 0.8:
                return "datetime" if counts["datetime"] else "date"
            dominant, count = counts.most_common(1)[0]
            if (
                dominant not in {"array", "object", "string"}
                and count / total >= 0.8
            ):
                return dominant
    return "string"


def _looks_like_identifier(name: str) -> bool:
    text = str(name or "")
    text = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", text)
    text = re.sub(r"(?<=[A-Z])(?=[A-Z][a-z])", "_", text)
    normalized = unicodedata.normalize("NFKC", text).strip().casefold()
    normalized = re.sub(
        r"[^0-9a-z\u4e00-\u9fff]+",
        "_",
        normalized,
    ).strip("_")
    return (
        normalized
        in {
            "id",
            "sku",
            "mmsi",
            "imo",
            "phone",
            "mobile",
            "tel",
            "email",
        }
        or normalized.endswith(("_id", "_no", "_code", "_key", "_number"))
        or any(
            token in normalized
            for token in ("编号", "单号", "编码", "主键", "证件号")
        )
    )


def infer_table_field_schema(
    columns: list[str],
    rows: list[dict[str, Any]] | None = None,
    *,
    primary_keys: list[str] | None = None,
    media_kind: str = "",
    extraction_schema: dict[str, Any] | None = None,
    field_schema_hint: list[dict[str, Any]] | None = None,
    identifier_fields: list[str] | tuple[str, ...] | None = None,
    type_overrides: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Build a stable table field contract from preview columns and rows."""
    rows = rows or []
    primary_key_set = {str(item).strip() for item in primary_keys or [] if str(item).strip()}
    primary_key_folded = {item.casefold() for item in primary_key_set}
    identifier_set = {
        str(item).strip()
        for item in (identifier_fields or [])
        if str(item).strip()
    }
    identifier_folded = {item.casefold() for item in identifier_set}
    normalized_overrides = {
        str(key).strip(): normalize_field_type(value)
        for key, value in (type_overrides or {}).items()
        if str(key).strip()
    }
    hint_by_name = {
        str(item.get("name") or ""): dict(item)
        for item in normalize_field_schema(
            field_schema_hint,
            allow_reserved=True,
        )
        if str(item.get("name") or "").strip()
    }
    hint_folded = {
        name.casefold(): name
        for name in hint_by_name
    }
    ordered_columns: list[str] = []
    seen: set[str] = set()
    for raw in [*hint_by_name, *columns]:
        name = " ".join(str(raw or "").split()).strip()
        if not name or name.startswith("__"):
            continue
        folded = name.casefold()
        if folded in seen:
            continue
        seen.add(folded)
        ordered_columns.append(name)

    fields: list[dict[str, Any]] = []
    for position, name in enumerate(ordered_columns, start=1):
        values = [row.get(name) for row in rows if isinstance(row, dict)]
        observed = [_scalar_type(value) for value in values]
        hint_name = hint_folded.get(name.casefold())
        hint = hint_by_name.get(hint_name) if hint_name else None
        identifier = (
            name.casefold() in identifier_folded
            or _looks_like_identifier(name)
        )
        override = normalized_overrides.get(name) or normalized_overrides.get(
            hint_name or ""
        )
        if hint is not None:
            field = dict(hint)
            data_type = normalize_field_type(field.get("data_type"))
        else:
            field = {"name": name}
            concrete_observed = {
                item for item in observed if item != "null"
            }
            identifier_text_only = identifier and not concrete_observed <= {
                "array",
                "object",
            }
            data_type = (
                "string"
                if identifier_text_only
                else _summarize_types(
                    observed,
                    allow_majority=not identifier,
                )
            )
        if (
            identifier
            and not override
            and data_type not in {"array", "object"}
        ):
            data_type = "string"
        if override:
            data_type = override
        field.update(
            {
                "name": name,
                "data_type": data_type,
                "nullable": (
                    bool(field.get("nullable", True))
                    or (
                        any(value in (None, "") for value in values)
                        if values
                        else True
                    )
                ),
                "primary_key": bool(field.get("primary_key", False))
                or name in primary_key_set
                or name.casefold() in primary_key_folded,
                "position": position,
            }
        )
        fields.append(field)
    if not fields and (media_kind or extraction_schema):
        if media_kind:
            fields.append(
                {
                    "name": "media_kind",
                    "data_type": "string",
                    "nullable": False,
                    "primary_key": False,
                    "position": 1,
                    "semantic_value": str(media_kind),
                }
            )
        for key, value in sorted((extraction_schema or {}).items()):
            fields.append(
                {
                    "name": str(key),
                    "data_type": "string",
                    "nullable": True,
                    "primary_key": False,
                    "position": len(fields) + 1,
                    "semantic_value": str(value) if value is not None else "",
                }
            )
    return fields


def table_schema_signature(
    field_schema: list[dict[str, Any]],
    *,
    table_type: str,
    media_kind: str = "",
) -> str:
    canonical_fields = sorted(
        (
            {
                "name": " ".join(str(field.get("name") or "").split()).casefold(),
                "data_type": str(field.get("data_type") or "string").casefold(),
            }
            for field in field_schema
            if str(field.get("name") or "").strip()
        ),
        key=lambda item: (item["name"], item["data_type"]),
    )
    payload = {
        "table_type": str(table_type or "mixed").casefold(),
        "media_kind": str(media_kind or "").casefold(),
        "fields": canonical_fields,
    }
    return hashlib.sha256(
        json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()


def physical_table_for(
    *,
    dataset_id: str,
    slug: str,
    table_id: str,
    table_type: str,
) -> str:
    prefix = "di_table"
    if table_type == "tabular":
        prefix = "di_records"
    elif table_type == "document":
        prefix = "di_excel"
    fragment = _ascii_fragment(slug, fallback="table", limit=30)
    digest = hashlib.sha256(
        f"{dataset_id}\0{table_id}\0{slug}".encode("utf-8")
    ).hexdigest()[:10]
    return f"{prefix}_{fragment}_{digest}"[:_MAX_TABLE_NAME_LENGTH].rstrip("_")


def _next_unique_name_and_slug(
    db: Session,
    dataset_id: str,
    display_name: str,
    *,
    exclude_table_id: str = "",
) -> tuple[str, str]:
    base_name = normalize_table_display_name(display_name)
    base_slug = table_slug(base_name)
    existing_names = {
        row[0]
        for row in db.execute(
            select(DatasetTable.display_name).where(
                DatasetTable.dataset_id == dataset_id,
                DatasetTable.id != exclude_table_id,
            )
        ).all()
    }
    existing_slugs = {
        row[0]
        for row in db.execute(
            select(DatasetTable.slug).where(
                DatasetTable.dataset_id == dataset_id,
                DatasetTable.id != exclude_table_id,
            )
        ).all()
    }
    if base_name not in existing_names and base_slug not in existing_slugs:
        return base_name, base_slug
    for suffix in range(2, 10000):
        candidate_name = f"{base_name} ({suffix})"[:160]
        candidate_slug = f"{base_slug}-{suffix}"[:160]
        if candidate_name not in existing_names and candidate_slug not in existing_slugs:
            return candidate_name, candidate_slug
    token = uuid4().hex[:8]
    return f"{base_name} ({token})"[:160], f"{base_slug}-{token}"[:160]


def _physical_table_owner(
    db: Session,
    physical_table: str,
    *,
    exclude_table_id: str = "",
) -> str | None:
    if not physical_table:
        return None
    query = select(DatasetTable.id).where(
        DatasetTable.physical_table == physical_table
    )
    if exclude_table_id:
        query = query.where(DatasetTable.id != exclude_table_id)
    return db.scalar(query.limit(1))


def create_dataset_table_record(
    db: Session,
    *,
    dataset: Dataset,
    display_name: str,
    table_type: str = "tabular",
    field_schema: list[dict[str, Any]] | None = None,
    schema_signature: str = "",
    media_kind: str = "",
    upsert_keys: list[str] | None = None,
    is_default: bool = False,
    legacy_dataset_id: str | None = None,
    physical_table: str = "",
    source_metadata: dict[str, Any] | None = None,
    table_id: str | None = None,
    commit: bool = False,
) -> DatasetTable:
    fields = list(field_schema or [])
    normalized_name, normalized_slug = _next_unique_name_and_slug(
        db,
        dataset.id,
        display_name,
    )
    resolved_id = table_id or new_id()
    signature = schema_signature or table_schema_signature(
        fields,
        table_type=table_type,
        media_kind=media_kind,
    )
    resolved_physical = physical_table
    if not resolved_physical or _physical_table_owner(
        db,
        resolved_physical,
        exclude_table_id=resolved_id,
    ):
        resolved_physical = physical_table_for(
            dataset_id=dataset.id,
            slug=normalized_slug,
            table_id=resolved_id,
            table_type=table_type,
        )
    resolved_upsert_keys = (
        list(dataset.upsert_keys or [])
        if upsert_keys is None
        else list(upsert_keys)
    )
    table = DatasetTable(
        id=resolved_id,
        dataset_id=dataset.id,
        display_name=normalized_name,
        slug=normalized_slug,
        is_default=is_default,
        table_type=table_type,
        schema_signature=signature,
        field_schema=fields,
        physical_table=resolved_physical,
        storage_mode="dedicated",
        partition_mode="",
        upsert_keys=resolved_upsert_keys,
        source_metadata={
            **dict(source_metadata or {}),
            **({"media_kind": media_kind} if media_kind else {}),
        },
        legacy_dataset_id=legacy_dataset_id,
    )
    ensure_record_table(db.connection(), table.physical_table)
    if db.get_bind().dialect.name in {"mysql", "mariadb"}:
        table.partition_mode = "month"
    db.add(table)
    db.flush()
    if commit:
        db.commit()
        db.refresh(table)
    return table


def ensure_default_dataset_table(
    db: Session,
    dataset: Dataset,
    *,
    commit: bool = False,
) -> DatasetTable:
    existing = db.scalar(
        select(DatasetTable)
        .where(
            DatasetTable.dataset_id == dataset.id,
            DatasetTable.is_default.is_(True),
        )
        .limit(1)
    )
    if existing is not None:
        return existing
    physical_table = dataset.physical_table
    if not physical_table or _physical_table_owner(
        db,
        physical_table,
    ):
        physical_table = ""
    table = create_dataset_table_record(
        db,
        dataset=dataset,
        display_name=dataset.name,
        table_type=table_type_for(data_type=dataset.data_type),
        upsert_keys=list(dataset.upsert_keys or []),
        is_default=True,
        physical_table=physical_table,
        source_metadata={
            "kind": "default",
            "migrated_from_dataset": dataset.id,
        },
        commit=False,
    )
    if dataset.storage_mode == "dedicated" or dataset.physical_table:
        dataset.physical_table = table.physical_table
        dataset.partition_mode = table.partition_mode
    db.flush()
    if commit:
        db.commit()
        db.refresh(table)
    return table


def tables_for_dataset(
    db: Session,
    dataset_id: str,
    *,
    create_default: bool = True,
    include_deleted: bool = False,
) -> list[DatasetTable]:
    dataset = db.get(Dataset, dataset_id)
    alias = db.scalar(
        select(DatasetTable).where(DatasetTable.legacy_dataset_id == dataset_id)
    )
    if alias is not None:
        parent = db.get(Dataset, alias.dataset_id)
        if parent is not None and create_default:
            ensure_default_dataset_table(db, parent)
        # A legacy derived dataset ID is a compatibility alias for exactly one
        # table. Never expose sibling tables through that historical identifier.
        return [alias]
    if dataset is None:
        return []
    statement = select(DatasetTable).where(DatasetTable.dataset_id == dataset.id)
    if not include_deleted:
        statement = statement.where(
            or_(
                DatasetTable.lifecycle_status == "active",
                DatasetTable.lifecycle_status == "",
                DatasetTable.lifecycle_status.is_(None),
            )
        )
    tables = ordered_models(
        db,
        statement,
        model=DatasetTable,
        order_by=(
            DatasetTable.is_default.desc(),
            DatasetTable.created_at.asc(),
            DatasetTable.id.asc(),
        ),
    )
    if not tables and create_default:
        tables = [ensure_default_dataset_table(db, dataset)]
    return tables


def recalculate_dataset_record_count(
    db: Session,
    dataset: Dataset,
    *,
    create_default: bool = False,
) -> int:
    """Refresh a dataset aggregate from all of its current canonical tables."""
    db.flush()
    dataset.record_count = sum(
        int(table.record_count or 0)
        for table in tables_for_dataset(
            db,
            dataset.id,
            create_default=create_default,
        )
    )
    return dataset.record_count


def resolve_dataset_table(
    db: Session,
    *,
    dataset_id: str,
    table_id: str | None = None,
    allow_default: bool = True,
    create_default: bool = True,
) -> tuple[DatasetTable | None, list[DatasetTable], str]:
    dataset = db.get(Dataset, dataset_id)
    alias = db.scalar(
        select(DatasetTable).where(DatasetTable.legacy_dataset_id == dataset_id)
    )
    effective_dataset_id = alias.dataset_id if alias is not None else dataset_id
    if dataset is None and alias is None:
        return None, [], "数据集不存在"
    tables = tables_for_dataset(
        db,
        dataset_id,
        create_default=create_default,
    )
    if table_id:
        table = next((item for item in tables if item.id == table_id), None)
        if table is None:
            return None, tables, "目标表不存在或不属于当前数据集"
        return table, tables, ""
    if alias is not None:
        return alias, tables, ""
    if len(tables) == 1:
        return tables[0], tables, ""
    if allow_default:
        default = next((item for item in tables if item.is_default), None)
        if default is not None:
            return default, tables, ""
    if len(tables) > 1:
        return None, tables, "当前数据集包含多张表，请选择 table_id"
    return None, tables, "数据集中没有可用的表"


def _resolve_legacy_table_map(db: Session) -> tuple[dict[str, str], dict[str, str]]:
    datasets = ordered_models(
        db,
        select(Dataset),
        model=Dataset,
        order_by=(Dataset.created_at.asc(),),
    )
    dataset_by_id = {item.id: item for item in datasets}
    table_by_dataset: dict[str, DatasetTable] = {}
    table_by_legacy: dict[str, DatasetTable] = {}
    for table in db.scalars(select(DatasetTable)):
        if table.legacy_dataset_id:
            table_by_legacy[table.legacy_dataset_id] = table
        elif table.is_default:
            table_by_dataset[table.dataset_id] = table
    return (
        {item.id: item.id for item in datasets},
        {
            **{dataset_id: table.id for dataset_id, table in table_by_dataset.items()},
            **{
                legacy_id: table.id
                for legacy_id, table in table_by_legacy.items()
            },
        },
    )


def _backfill_versions_for_table(db: Session, table: DatasetTable) -> None:
    runs = ordered_models(
        db,
        select(IngestionRun).where(IngestionRun.table_id == table.id),
        model=IngestionRun,
        order_by=(
            IngestionRun.created_at.asc(),
            IngestionRun.id.asc(),
        ),
    )
    changed_runs: list[IngestionRun] = []
    for run in runs:
        resource_key = run.resource_key.strip() or f"run:{run.id}"
        member_key = run.member_key.strip() or run.original_name.casefold()
        run.resource_key = resource_key
        run.member_key = member_key
        made_changes = (
            int(run.inserted_count or 0)
            + int(run.updated_count or 0)
            + int(run.deleted_count or 0)
            > 0
            or int(run.version_number or 0) > 0
            or int(run.dataset_version_number or 0) > 0
        )
        if run.status == "success" and made_changes:
            changed_runs.append(run)
    changed_ids = {run.id for run in changed_runs}
    new_table_model = any(
        int(run.dataset_version_number or 0) > 0
        for run in changed_runs
    )
    cursor = 0
    for index, run in enumerate(changed_runs, start=1):
        existing = int(run.version_number or 0)
        if new_table_model and existing > 0:
            cursor = max(cursor, existing)
        else:
            expected = index if not new_table_model else cursor + 1
            run.version_number = expected
            cursor = max(cursor, expected)
    current = (
        max(
            changed_runs,
            key=lambda item: (
                int(item.version_number or 0),
                item.finished_at or item.created_at,
                item.id,
            ),
        )
        if changed_runs
        else None
    )
    current_ids = {current.id} if current is not None else set()
    for run in runs:
        run.is_current = run.id in current_ids
        if run.id not in changed_ids and run.status == "success":
            run.version_number = 0
        if run.is_current and run.activated_at is None:
            run.activated_at = run.finished_at or run.created_at
    table.current_run_id = current.id if current is not None else ""
    table.current_version_number = (
        int(current.version_number or 0) if current is not None else 0
    )
    table.table_revision = max(table.table_revision, table.current_version_number)
    if current is not None and current.finished_at and (
        table.updated_at is None or current.finished_at > table.updated_at
    ):
        table.updated_at = current.finished_at


def backfill_dataset_tables(
    db: Session,
    *,
    space_id: str = "",
) -> dict[str, int]:
    """Idempotently create default/compatibility tables and backfill table IDs."""
    counts = {
        "tables_created": 0,
        "runs_backfilled": 0,
        "records_backfilled": 0,
        "batches_created": 0,
        "publications_backfilled": 0,
        "checks_backfilled": 0,
        "scan_links_backfilled": 0,
        "agent_links_backfilled": 0,
    }
    before_tables = set(db.scalars(select(DatasetTable.id)).all())
    datasets = ordered_models(
        db,
        select(Dataset),
        model=Dataset,
        order_by=(Dataset.created_at.asc(),),
    )
    dataset_by_id = {item.id: item for item in datasets}

    # First create default tables for every existing logical dataset.
    for dataset in datasets:
        kind = str((dataset.source_metadata or {}).get("kind") or "")
        if kind in {"excel_sheet", "database_table"}:
            continue
        existing = db.scalar(
            select(DatasetTable)
            .where(
                DatasetTable.dataset_id == dataset.id,
                DatasetTable.is_default.is_(True),
            )
            .limit(1)
        )
        if existing is None:
            ensure_default_dataset_table(db, dataset)
        db.commit()

    # Then map legacy derived datasets to compatibility tables under their parent.
    for dataset in datasets:
        metadata = dict(dataset.source_metadata or {})
        kind = str(metadata.get("kind") or "")
        if kind not in {"excel_sheet", "database_table"}:
            continue
        parent = dataset_by_id.get(str(metadata.get("base_dataset_id") or ""))
        if parent is None:
            continue
        alias = db.scalar(
            select(DatasetTable).where(DatasetTable.legacy_dataset_id == dataset.id)
        )
        if alias is None:
            display_name = str(
                metadata.get("sheet_name")
                or metadata.get("qualified_name")
                or metadata.get("table_name")
                or dataset.name
            )
            physical = dataset.physical_table
            if physical and _physical_table_owner(db, physical):
                physical = ""
            alias = create_dataset_table_record(
                db,
                dataset=parent,
                display_name=display_name,
                table_type=table_type_for(data_type=dataset.data_type),
                upsert_keys=list(dataset.upsert_keys or []),
                is_default=False,
                legacy_dataset_id=dataset.id,
                physical_table=physical,
                source_metadata={
                    **metadata,
                    "compatibility_alias": dataset.id,
                    "legacy_dataset_name": dataset.name,
                },
                commit=False,
            )
        db.commit()

    _, table_id_by_dataset = _resolve_legacy_table_map(db)
    tables = list(db.scalars(select(DatasetTable)))
    table_by_id = {item.id: item for item in tables}
    after_tables = set(table_by_id)
    counts["tables_created"] += len(after_tables - before_tables)

    # Backfill ingestion runs and batches.
    runs = ordered_models(
        db,
        select(IngestionRun),
        model=IngestionRun,
        order_by=(IngestionRun.created_at.asc(),),
    )
    batch_by_run = {}
    for run in runs:
        if not run.table_id or run.table_id not in table_by_id:
            target_table_id = table_id_by_dataset.get(run.dataset_id)
            if target_table_id:
                run.table_id = target_table_id
                counts["runs_backfilled"] += 1
        if run.table_id and not run.pipeline_signature:
            run.pipeline_signature = run.template_code
        if not run.batch_id:
            batch = IngestionBatch(
                dataset_id=run.dataset_id,
                original_name=run.original_name,
                file_sha256=run.fingerprint,
                file_size=run.file_size,
                source=str((run.source_context or {}).get("kind") or "upload"),
                resource_key=run.resource_key,
                member_key=run.member_key,
                raw_snapshot_path=run.source_path,
                raw_snapshot_sha256=run.fingerprint,
                raw_snapshot_format=run.file_type,
                status=run.status,
                created_at=run.created_at,
                completed_at=run.finished_at,
            )
            db.add(batch)
            db.flush()
            run.batch_id = batch.id
            batch_by_run[run.id] = batch.id
            counts["batches_created"] += 1
    db.commit()

    # Backfill table IDs onto shared control records.
    for record in db.scalars(
        select(DatasetRecord)
        .where(DatasetRecord.table_id.is_(None))
        .execution_options(yield_per=1000)
    ):
        run = db.get(IngestionRun, record.run_id)
        target_table_id = (
            run.table_id if run is not None and run.table_id else None
        ) or table_id_by_dataset.get(record.dataset_id)
        if target_table_id:
            record.table_id = target_table_id
            counts["records_backfilled"] += 1
    db.commit()

    # Recompute version chains per table.
    for table in tables:
        _backfill_versions_for_table(db, table)
        if table.legacy_dataset_id:
            legacy_dataset = dataset_by_id.get(table.legacy_dataset_id)
            if legacy_dataset is not None:
                table.record_count = (
                    count_dedicated_records(db.connection(), table.physical_table)
                    if table.physical_table
                    else 0
                )
            else:
                table.record_count = int(
                    db.scalar(
                        select(func.count(DatasetRecord.id)).where(
                            DatasetRecord.table_id == table.id,
                            DatasetRecord.is_deleted.is_(False),
                        )
                    )
                    or 0
                )
        else:
            dataset = dataset_by_id.get(table.dataset_id)
            if dataset is not None:
                physical_count = (
                    count_dedicated_records(db.connection(), table.physical_table)
                    if table.physical_table
                    else 0
                )
                shared_count = int(
                    db.scalar(
                        select(func.count(DatasetRecord.id)).where(
                            DatasetRecord.table_id == table.id,
                            DatasetRecord.is_deleted.is_(False),
                        )
                    )
                    or 0
                )
                table.record_count = max(physical_count, shared_count)
                if table.is_default and not table.current_run_id:
                    table.current_run_id = dataset.current_run_id
        db.commit()

    # Keep the parent aggregate aligned with its default, regular and legacy
    # compatibility tables after the table counts above have been rebuilt.
    record_count_by_dataset: dict[str, int] = {}
    for table in tables:
        record_count_by_dataset[table.dataset_id] = (
            record_count_by_dataset.get(table.dataset_id, 0)
            + int(table.record_count or 0)
        )
        if table.legacy_dataset_id:
            record_count_by_dataset[table.legacy_dataset_id] = int(
                table.record_count or 0
            )
    for dataset in datasets:
        dataset.record_count = record_count_by_dataset.get(dataset.id, 0)
    db.commit()

    # Publications, quality checks, catalog aliases.
    for table in tables:
        source_publication = db.get(DatasetPublication, table.dataset_id) or (
            db.get(DatasetPublication, table.legacy_dataset_id)
            if table.legacy_dataset_id
            else None
        )
        publication = db.get(DatasetTablePublication, table.id)
        if publication is None and source_publication is not None:
            publication = DatasetTablePublication(
                table_id=table.id,
                dataset_id=table.dataset_id,
                catalog_id=source_publication.catalog_id,
                resource_id=(
                    (
                        f"data-ingestion:table:{space_id}:"
                        if space_id
                        else "data-ingestion:table:"
                    )
                    + f"{table.dataset_id}:{table.id}"
                ),
                status=source_publication.status,
                discovery_started=source_publication.discovery_started,
                last_error=source_publication.last_error,
                last_published_at=source_publication.last_published_at,
            )
            db.add(publication)
            counts["publications_backfilled"] += 1
        if publication is not None:
            table.publication_status = publication.status
    db.commit()

    for check in db.scalars(
        select(DataQualityCheck).where(DataQualityCheck.table_id.is_(None))
    ):
        target_table_id = table_id_by_dataset.get(check.dataset_id)
        if target_table_id:
            check.table_id = target_table_id
            counts["checks_backfilled"] += 1
    db.commit()

    # Scan and routing table links.
    tables_by_dataset: dict[str, list[str]] = {}
    for table in tables:
        tables_by_dataset.setdefault(table.dataset_id, []).append(table.id)
    for job in db.scalars(select(AutoScanJob)):
        if job.dataset_id and not job.target_table_id:
            dataset_table_ids = tables_by_dataset.get(job.dataset_id, [])
            if len(dataset_table_ids) == 1:
                job.target_table_id = dataset_table_ids[0]
        if job.target_table_id:
            counts["scan_links_backfilled"] += 1
        state = dict(job.scan_state or {})
        legacy_links = dict(state.get("legacy_dataset_table_ids") or {})
        for key in ("sheet_dataset_ids", "table_dataset_ids"):
            for legacy_id in state.get(key) or []:
                if not isinstance(legacy_id, str):
                    continue
                target_table_id = table_id_by_dataset.get(legacy_id)
                if target_table_id:
                    legacy_links[legacy_id] = target_table_id
        if legacy_links:
            state["legacy_dataset_table_ids"] = legacy_links
        legacy_routes = state.get("route_dataset_ids") or []
        if legacy_routes and not state.get("route_targets"):
            state["route_targets"] = [
                {
                    "dataset_id": dataset_id,
                    "table_id": table_id_by_dataset.get(dataset_id, ""),
                }
                for dataset_id in legacy_routes
                if isinstance(dataset_id, str)
            ]
        job.scan_state = state
    for route in db.scalars(select(DataSourceRoute)):
        if route.target_dataset_id and not route.target_table_id:
            dataset_table_ids = tables_by_dataset.get(
                route.target_dataset_id,
                [],
            )
            if len(dataset_table_ids) == 1:
                route.target_table_id = dataset_table_ids[0]
        if route.target_table_id:
            counts["scan_links_backfilled"] += 1
    for scan_run in db.scalars(select(AutoScanRun)):
        if scan_run.table_id:
            continue
        job = db.get(AutoScanJob, scan_run.job_id)
        table = table_by_id.get(job.target_table_id) if job and job.target_table_id else None
        if table is not None:
            scan_run.table_id = table.id
            scan_run.table_name = table.display_name
            counts["scan_links_backfilled"] += 1
    for event in db.scalars(select(AutoScanEvent)):
        if event.table_id:
            continue
        scan_run = db.get(AutoScanRun, event.scan_run_id)
        if scan_run and scan_run.table_id:
            event.table_id = scan_run.table_id
            event.table_name = scan_run.table_name
            event.table_action = event.table_action or "reuse"
            counts["scan_links_backfilled"] += 1
    db.commit()

    # Agent batch links.
    for group in db.scalars(select(AgentBatchGroup)):
        if group.target_dataset_id and not group.target_table_id:
            group.target_table_id = table_id_by_dataset.get(group.target_dataset_id)
        if group.target_table_id:
            table = table_by_id.get(group.target_table_id)
            if table is not None:
                group.target_table_name = group.target_table_name or table.display_name
                counts["agent_links_backfilled"] += 1
    for item in db.scalars(select(AgentBatchItem)):
        if item.target_dataset_id and not item.target_table_id:
            item.target_table_id = table_id_by_dataset.get(item.target_dataset_id)
        if item.target_table_id:
            table = table_by_id.get(item.target_table_id)
            if table is not None:
                item.target_table_name = item.target_table_name or table.display_name
                counts["agent_links_backfilled"] += 1
    for batch_run in db.scalars(select(AgentBatchRun)):
        run = db.get(IngestionRun, batch_run.run_id)
        if run and run.table_id and not batch_run.table_id:
            batch_run.table_id = run.table_id
            table = table_by_id.get(run.table_id)
            if table is not None:
                batch_run.table_name = table.display_name
            counts["agent_links_backfilled"] += 1
    db.commit()
    return counts


def delete_dataset_table(
    db: Session,
    table: DatasetTable,
) -> set[str]:
    """Delete one table and return stored paths that may now be unreferenced."""
    runs = list(
        db.scalars(
            select(IngestionRun).where(IngestionRun.table_id == table.id)
        ).all()
    )
    run_ids = [run.id for run in runs]
    paths = {
        path
        for run in runs
        for path in (run.source_path, run.artifact_path)
        if path
    }
    if run_ids:
        from .models import DataAsset

        for asset in db.scalars(
            select(DataAsset).where(DataAsset.run_id.in_(run_ids))
        ):
            paths.update(
                path
                for path in (
                    asset.stored_path,
                    asset.thumbnail_path,
                    asset.preview_path,
                )
                if path
            )
    db.query(DatasetTablePublication).filter(
        DatasetTablePublication.table_id == table.id
    ).delete(synchronize_session=False)
    db.query(DataQualityCheck).filter(
        DataQualityCheck.table_id == table.id
    ).delete(synchronize_session=False)
    db.query(DatasetRecordSnapshot).filter(
        DatasetRecordSnapshot.table_id == table.id
    ).delete(synchronize_session=False)
    db.query(DatasetRecordRevision).filter(
        DatasetRecordRevision.table_id == table.id
    ).delete(synchronize_session=False)
    db.query(DatasetRecordDedupe).filter(
        DatasetRecordDedupe.table_id == table.id
    ).delete(synchronize_session=False)
    db.query(DatasetRecord).filter(DatasetRecord.table_id == table.id).delete(
        synchronize_session=False
    )
    if run_ids:
        from .models import DataAsset, StageRun

        db.query(DataAsset).filter(DataAsset.run_id.in_(run_ids)).delete(
            synchronize_session=False
        )
        db.query(StageRun).filter(StageRun.run_id.in_(run_ids)).delete(
            synchronize_session=False
        )
        db.query(AgentBatchRun).filter(AgentBatchRun.run_id.in_(run_ids)).delete(
            synchronize_session=False
        )
        db.query(IngestionRun).filter(IngestionRun.id.in_(run_ids)).delete(
            synchronize_session=False
        )
    physical_table = table.physical_table
    db.delete(table)
    db.flush()
    if physical_table:
        from .record_storage import drop_dedicated_table

        drop_dedicated_table(db.connection(), physical_table)
    return paths


def table_serializable(table: DatasetTable) -> dict[str, Any]:
    return {
        "id": table.id,
        "dataset_id": table.dataset_id,
        "display_name": table.display_name,
        "slug": table.slug,
        "is_default": table.is_default,
        "table_type": table.table_type,
        "schema_signature": table.schema_signature,
        "field_schema": list(table.field_schema or []),
        "physical_table": table.physical_table,
        "storage_mode": table.storage_mode,
        "partition_mode": table.partition_mode,
        "upsert_keys": list(table.upsert_keys or []),
        "record_count": table.record_count,
        "current_run_id": table.current_run_id,
        "current_version_number": table.current_version_number,
        "table_revision": table.table_revision,
        "lifecycle_status": table.lifecycle_status,
        "deleted_at": table.deleted_at,
        "source_metadata": table.source_metadata or {},
        "quality_status": table.quality_status,
        "publication_status": table.publication_status,
        "legacy_dataset_id": table.legacy_dataset_id,
        "created_at": table.created_at,
        "updated_at": table.updated_at,
    }


def stable_record_id_for_table(
    *,
    dataset_id: str,
    table: DatasetTable | None,
    fingerprint: str,
    record_key: str = "",
) -> str:
    identity = record_key or fingerprint
    if (
        table is not None
        and not table.is_default
        and not table.legacy_dataset_id
    ):
        scope = f"{dataset_id}:{table.id}:{identity}"
    else:
        scope = f"{dataset_id}:{identity}"
    return hashlib.sha256(scope.encode("utf-8")).hexdigest()[:32]


def shared_record_conditions(
    *,
    dataset_id: str,
    table: DatasetTable,
) -> list[Any]:
    """Match rows in the shared platform table, including legacy NULL table IDs."""
    if table.is_default or table.legacy_dataset_id:
        return [
            DatasetRecord.dataset_id == dataset_id,
            or_(
                DatasetRecord.table_id == table.id,
                DatasetRecord.table_id.is_(None),
            ),
        ]
    return [DatasetRecord.table_id == table.id]


def table_uses_physical_storage(
    db: Session,
    table: DatasetTable,
) -> bool:
    if not table.physical_table:
        return False
    if not table.is_default:
        return True
    dataset = db.get(Dataset, table.dataset_id)
    if dataset is None:
        return True
    return (
        dataset.storage_mode == "dedicated"
        and bool(dataset.physical_table)
    ) or dataset.physical_table == table.physical_table


class AmbiguousDatasetTableError(ValueError):
    def __init__(self, candidates: list[DatasetTable]) -> None:
        super().__init__("当前数据集包含多张字段结构一致的表，请选择目标表")
        self.candidates = candidates


def _table_matches_identity(table: DatasetTable, source_identity: str) -> bool:
    metadata = table.source_metadata or {}
    identity = str(metadata.get("source_identity") or "")
    return bool(identity and identity == source_identity)


def _merge_schema_types(previous: str, incoming: str) -> str | None:
    previous_type = normalize_field_type(previous)
    incoming_type = normalize_field_type(incoming)
    if previous_type == incoming_type:
        return previous_type
    if previous_type == "string":
        return "string"
    if incoming_type == "string":
        return None
    if previous_type in {"integer", "number"} and incoming_type in {
        "integer",
        "number",
    }:
        return (
            "number"
            if "number" in {previous_type, incoming_type}
            else "integer"
        )
    if previous_type in {"date", "datetime"} and incoming_type in {
        "date",
        "datetime",
    }:
        return (
            "datetime"
            if "datetime" in {previous_type, incoming_type}
            else "date"
        )
    return None


def merge_compatible_field_schema(
    previous_schema: list[dict[str, Any]] | None,
    incoming_schema: list[dict[str, Any]] | None,
    *,
    allow_additions: bool = True,
    allow_type_widening: bool = True,
) -> tuple[list[dict[str, Any]], bool, list[str]]:
    """Return the logical union schema when two contracts are compatible."""

    previous = normalize_field_schema(previous_schema, allow_reserved=True)
    incoming = normalize_field_schema(incoming_schema, allow_reserved=True)
    previous_by_name = {
        str(item["name"]): dict(item)
        for item in previous
    }
    previous_folded = {
        name.casefold(): name
        for name in previous_by_name
    }
    incoming_by_name = {
        str(item["name"]): dict(item)
        for item in incoming
    }
    incoming_folded = {
        name.casefold(): name
        for name in incoming_by_name
    }
    merged = [dict(item) for item in previous]
    changes: list[str] = []
    for index, field in enumerate(merged):
        incoming_name = incoming_folded.get(str(field["name"]).casefold())
        if incoming_name is None:
            continue
        incoming_field = incoming_by_name[incoming_name]
        resolved_type = _merge_schema_types(
            str(field.get("data_type") or "unknown"),
            str(incoming_field.get("data_type") or "unknown"),
        )
        if resolved_type is None:
            return previous, False, [
                f"字段 {field['name']} 类型冲突："
                f"{normalize_field_type(field.get('data_type'))} -> "
                f"{normalize_field_type(incoming_field.get('data_type'))}"
            ]
        if (
            resolved_type != normalize_field_type(field.get("data_type"))
            and not allow_type_widening
        ):
            return previous, False, [
                f"字段 {field['name']} 不允许扩展类型"
            ]
        if resolved_type != normalize_field_type(field.get("data_type")):
            merged[index]["data_type"] = resolved_type
            changes.append(
                f"字段 {field['name']} 类型由 "
                f"{normalize_field_type(field.get('data_type'))} "
                f"扩展为 {resolved_type}"
            )
    for field in incoming:
        name = str(field["name"])
        if name in previous_by_name or name.casefold() in previous_folded:
            continue
        if not allow_additions:
            return previous, False, [f"不接受新增字段：{name}"]
        appended = dict(field)
        appended["nullable"] = True
        appended["primary_key"] = False
        appended["position"] = len(merged) + 1
        merged.append(appended)
        changes.append(f"新增可空字段：{name}")
    return merged, True, changes


def _structured_evolution_strategy(
    inspection: dict[str, Any],
) -> str:
    profile = _inspection_structured_profile(inspection)
    strategy = str(
        profile.get("schema_evolution_strategy") or "union"
    ).strip().lower()
    return strategy if strategy in {"union", "strict", "new_table"} else "union"


def _structured_evolution_table(
    tables: list[DatasetTable],
    *,
    incoming_schema: list[dict[str, Any]],
) -> tuple[DatasetTable | None, list[dict[str, Any]], list[str]]:
    candidates = sorted(
        (
            table
            for table in tables
            if (table.source_metadata or {}).get("pipeline_family")
            == "structured"
            and table.lifecycle_status in {"active", ""}
        ),
        key=lambda item: (
            not item.is_default,
            item.created_at,
            item.id,
        ),
    )
    for table in candidates:
        merged, compatible, changes = merge_compatible_field_schema(
            list(table.field_schema or []),
            incoming_schema,
        )
        if compatible:
            return table, merged, changes
    return None, [], []


def _apply_structured_schema_evolution(
    *,
    table: DatasetTable,
    merged_schema: list[dict[str, Any]],
    changes: list[str],
    template_code: str,
    source_kind: str,
) -> None:
    metadata = dict(table.source_metadata or {})
    previous_signature = str(table.schema_signature or "")
    if changes or not previous_signature:
        next_signature = table_schema_signature(
            merged_schema,
            table_type=str(table.table_type or "tabular"),
            media_kind=str(metadata.get("media_kind") or ""),
        )
        history = list(metadata.get("schema_history") or [])
        history.append(
            {
                "schema_signature": previous_signature,
                "schema_version": str(metadata.get("schema_version") or ""),
                "changes": changes,
            }
        )
        metadata["schema_history"] = history[-50:]
        metadata["schema_version"] = next_signature
        metadata["schema_changes"] = changes
        table.field_schema = merged_schema
        table.schema_signature = next_signature
        table.table_revision = int(table.table_revision or 0) + 1
    metadata.update(
        {
            "pipeline_code": template_code,
            "pipeline_family": "structured",
            "source_kind": source_kind,
        }
    )
    table.source_metadata = metadata


def _adoptable_empty_default(
    tables: list[DatasetTable],
) -> DatasetTable | None:
    for table in tables:
        if (
            table.is_default
            and int(table.record_count or 0) == 0
            and not table.field_schema
        ):
            return table
    return None


def _pipeline_preferred_name(
    *,
    family: str,
    dataset: Dataset,
    filename: str,
    source_object: str,
    sheet_name: str,
    table_type: str,
) -> str:
    workbook_name = Path(filename or source_object or "workbook").stem
    if family in {"structured", "document", "media", "ocr"}:
        return dataset.name
    if sheet_name:
        return f"{workbook_name}_{sheet_name}"
    if filename:
        return Path(filename).stem
    return source_object or dataset.name or table_type


def _unified_pipeline_table(
    tables: list[DatasetTable],
    *,
    family: str,
    signature: str,
) -> DatasetTable | None:
    candidates = sorted(
        tables,
        key=lambda item: (
            not item.is_default,
            item.created_at,
            item.id,
        ),
    )
    if family in {"ocr", "media"}:
        return next(
            (
                table
                for table in candidates
                if table.table_type == family
                or (table.source_metadata or {}).get("pipeline_family") == family
            ),
            None,
        )
    if family == "document":
        return next(
            (
                table
                for table in candidates
                if table.table_type == "document"
                and (table.source_metadata or {}).get("pipeline_family") != "ocr"
            ),
            None,
        )
    if family == "structured":
        return next(
            (
                table
                for table in candidates
                if (table.source_metadata or {}).get("pipeline_family")
                == "structured"
                and table.schema_signature == signature
            ),
            None,
        )
    return None


def match_or_create_dataset_table(
    db: Session,
    *,
    dataset: Dataset,
    inspection: dict[str, Any],
    filename: str = "",
    template_code: str = "",
    source_object: str = "",
    source_id: str | None = None,
    sheet_name: str = "",
    explicit_table_id: str | None = None,
    ambiguous_policy: str = "error",
    force_new: bool = False,
    source_kind_override: str = "",
    reuse_existing_source: bool = False,
) -> tuple[DatasetTable, str, str]:
    """Resolve an existing table or create one from the inspected schema."""
    tables = tables_for_dataset(db, dataset.id)
    if not explicit_table_id:
        profile = _inspection_structured_profile(inspection)
        if (
            str(profile.get("table_match_strategy") or "").strip().lower()
            == "explicit"
            and str(profile.get("target_table_id") or "").strip()
        ):
            explicit_table_id = str(profile["target_table_id"]).strip()
    if explicit_table_id:
        explicit = next((item for item in tables if item.id == explicit_table_id), None)
        if explicit is None:
            raise ValueError("目标表不存在或不属于当前数据集")
        if explicit.record_count and explicit.schema_signature:
            file_type = str(inspection.get("file_type") or "")
            explicit_family = _pipeline_family(
                file_type=file_type,
                template_code=template_code,
            )
            explicit_table_type, explicit_media_kind, explicit_extraction = (
                _inspection_table_shape(
                    inspection,
                    template_code=template_code,
                    sheet_name=sheet_name,
                )
            )
            explicit_fields = _inspection_field_schema(
                inspection,
                dataset=dataset,
                table_type=explicit_table_type,
                media_kind=explicit_media_kind,
                extraction_schema=explicit_extraction,
            )
            explicit_profile = _inspection_structured_profile(inspection)
            if explicit_family == "structured" and explicit_profile:
                merged, compatible, changes = merge_compatible_field_schema(
                    list(explicit.field_schema or []),
                    explicit_fields,
                )
                if not compatible:
                    raise ValueError(
                        "固定目标表与结构化 Profile Schema 不兼容："
                        + "；".join(changes)
                    )
                _apply_structured_schema_evolution(
                    table=explicit,
                    merged_schema=merged,
                    changes=changes,
                    template_code=template_code,
                    source_kind=_source_kind(
                        file_type,
                        " ".join(str(sheet_name or "").split()),
                    ),
                )
            else:
                incoming_signature = _inspection_schema_identity(
                    inspection,
                    template_code=template_code,
                    sheet_name=sheet_name,
                    dataset=dataset,
                )
                if (
                    incoming_signature[0] != explicit.schema_signature
                    and not explicit.is_default
                ):
                    raise ValueError(
                        "目标表字段结构与文件不一致，不能自动合并到已有表"
                    )
        return explicit, "reuse", "用户指定目标表"

    file_type = str(inspection.get("file_type") or "")
    family = _pipeline_family(
        file_type=file_type,
        template_code=template_code,
    )
    table_type, media_kind, extraction_schema = _inspection_table_shape(
        inspection,
        template_code=template_code,
        sheet_name=sheet_name,
    )
    columns = [
        str(item)
        for item in (inspection.get("columns") or [])
        if str(item).strip()
    ]
    profile = _inspection_structured_profile(inspection)
    profile_primary_keys = [
        str(item).strip()
        for item in (profile.get("primary_key") or [])
        if str(item).strip()
    ]
    preferred_keys = list(dataset.upsert_keys or []) or profile_primary_keys
    table_upsert_keys = [
        str(item)
        for item in preferred_keys
        if str(item) in columns
    ]
    field_schema = _inspection_field_schema(
        inspection,
        dataset=dataset,
        table_type=table_type,
        media_kind=media_kind,
        extraction_schema=extraction_schema,
    )
    if not table_upsert_keys:
        table_upsert_keys = [
            str(item["name"])
            for item in field_schema
            if item.get("primary_key")
        ]
    signature = table_schema_signature(
        field_schema,
        table_type=table_type,
        media_kind=media_kind,
    )

    normalized_sheet = " ".join(str(sheet_name or "").split())
    source_kind = (
        str(source_kind_override or "").strip()
        or _source_kind(file_type, normalized_sheet)
    )
    source_identity = (
        f"{source_id or ''}\0{source_object or filename}\0{normalized_sheet}"
    )
    display_name = _pipeline_preferred_name(
        family=family,
        dataset=dataset,
        filename=filename,
        source_object=source_object,
        sheet_name=normalized_sheet,
        table_type=table_type,
    )
    pipeline_metadata = {
        "pipeline_code": template_code,
        "pipeline_family": family,
        "source_kind": source_kind,
        "source_identity": source_identity,
        "sheet_name": normalized_sheet,
        "media_kind": media_kind,
        "extraction_schema": extraction_schema,
        **(
            {
                "schema_version": signature,
                "schema_evolution_strategy": _structured_evolution_strategy(
                    inspection
                ),
            }
            if family == "structured"
            else {}
        ),
    }
    if force_new:
        table = create_dataset_table_record(
            db,
            dataset=dataset,
            display_name=display_name,
            table_type=table_type,
            field_schema=field_schema,
            schema_signature=signature,
            media_kind=media_kind,
            upsert_keys=table_upsert_keys,
            source_metadata={
                **pipeline_metadata,
                "cleaning_rules": resolve_cleaning_rules(
                    pipeline_defaults=(
                        {} if table_type == "tabular" else None
                    ),
                    table_metadata=None,
                ),
            },
        )
        return table, "create", "按文件新建表"

    # A failed pipeline may have created its target table before row cleaning
    # rejected the file. Re-uploading or retrying the same source must adopt
    # that empty table (and refresh its inferred schema) instead of creating
    # endless "name (2)", "name (3)" duplicates.
    empty_exact_source = next(
        (
            table
            for table in tables
            if _table_matches_identity(table, source_identity)
            and int(table.record_count or 0) == 0
        ),
        None,
    )
    if empty_exact_source is not None:
        empty_exact_source.table_type = table_type
        empty_exact_source.field_schema = field_schema
        empty_exact_source.schema_signature = signature
        empty_exact_source.upsert_keys = table_upsert_keys
        empty_exact_source.source_metadata = {
            **dict(empty_exact_source.source_metadata or {}),
            **pipeline_metadata,
        }
        return (
            empty_exact_source,
            "reuse",
            "复用同一来源的空表并刷新字段结构",
        )

    database_source = source_kind in {"database", "database_table", "api"}
    if database_source or reuse_existing_source:
        exact_identity = next(
            (
                table
                for table in tables
                if _table_matches_identity(table, source_identity)
                and table.schema_signature == signature
            ),
            None,
        )
        if exact_identity is not None:
            return exact_identity, "reuse", "复用同一来源且字段结构一致的表"

    structured_strategy = (
        _structured_evolution_strategy(inspection)
        if family == "structured"
        and _inspection_structured_profile(inspection)
        else ""
    )
    if (
        family == "structured"
        and structured_strategy
        and structured_strategy != "new_table"
    ):
        evolved, merged_schema, changes = _structured_evolution_table(
            tables,
            incoming_schema=field_schema,
        )
        if evolved is not None and not (
            structured_strategy == "strict" and changes
        ):
            _apply_structured_schema_evolution(
                table=evolved,
                merged_schema=merged_schema,
                changes=changes,
                template_code=template_code,
                source_kind=source_kind,
            )
            if not evolved.upsert_keys and table_upsert_keys:
                evolved.upsert_keys = [
                    key
                    for key in table_upsert_keys
                    if any(
                        str(item.get("name") or "").casefold()
                        == key.casefold()
                        for item in merged_schema
                    )
                ]
            reason = (
                "按兼容字段并集复用同一张表"
                if changes
                else "复用字段结构一致的结构化数据表"
            )
            return evolved, "reuse", reason

    if (
        reuse_existing_source
        and not database_source
        and family == "file"
        and not normalized_sheet
    ):
        schema_table = next(
            (
                table
                for table in sorted(
                    tables,
                    key=lambda item: (
                        not item.is_default,
                        item.created_at,
                        item.id,
                    ),
                )
                if table.schema_signature == signature
                and table.table_type in {"tabular", "mixed", ""}
                and str(
                    (table.source_metadata or {}).get("pipeline_family")
                    or ""
                )
                in {"", "file", "tabular"}
            ),
            None,
        )
        if schema_table is not None:
            schema_table.source_metadata = {
                **dict(schema_table.source_metadata or {}),
                "pipeline_code": template_code,
                "pipeline_family": family,
                "source_kind": source_kind,
                "schema_signature": signature,
            }
            return schema_table, "reuse", "复用字段结构一致的表格数据表"

    if family in {"structured", "document", "media", "ocr"}:
        unified = _unified_pipeline_table(
            tables,
            family=family,
            signature=signature,
        )
        if unified is not None and not (
            family == "structured" and structured_strategy == "new_table"
        ):
            metadata = dict(unified.source_metadata or {})
            metadata.update(
                {
                    "pipeline_code": template_code,
                    "pipeline_family": family,
                    "source_kind": source_kind,
                    "schema_signature": signature,
                }
            )
            unified.source_metadata = metadata
            return unified, "reuse", "复用对应管线的统一数据表"

    adoptable = (
        None
        if database_source
        and any(
            str((item.source_metadata or {}).get("source_identity") or "")
            for item in tables
        )
        else _adoptable_empty_default(tables)
    )
    if adoptable is not None and (
        adoptable.table_type in {table_type, "mixed"}
        or not adoptable.table_type
    ):
        adoptable.display_name = _unique_adopted_name(
            db,
            adoptable,
            display_name,
        )
        adoptable.slug = table_slug(adoptable.display_name)
        adoptable.table_type = table_type
        adoptable.schema_signature = signature
        adoptable.field_schema = field_schema
        # A legacy/default table keeps the dataset-level business key contract
        # so missing required columns still fail validation as before. New
        # schema-specific tables only inherit keys that actually exist.
        adoptable.upsert_keys = list(dataset.upsert_keys or [])
        adoptable.source_metadata = {
            **dict(adoptable.source_metadata or {}),
            **pipeline_metadata,
            "cleaning_rules": resolve_cleaning_rules(),
        }
        return adoptable, "reuse", "使用空的默认表"

    table = create_dataset_table_record(
        db,
        dataset=dataset,
        display_name=display_name,
        table_type=table_type,
        field_schema=field_schema,
        schema_signature=signature,
        media_kind=media_kind,
        upsert_keys=table_upsert_keys,
        source_metadata={
            **pipeline_metadata,
            "cleaning_rules": resolve_cleaning_rules(),
            "cleaning_rule_version": cleaning_rule_version(
                resolve_cleaning_rules()
            ),
        },
    )
    reason = (
        "按文件新建表"
        if family == "file"
        else "首次创建该管线的统一数据表"
    )
    return table, "create", reason


def preview_dataset_table_match(
    db: Session,
    *,
    dataset: Dataset,
    inspection: dict[str, Any],
    filename: str = "",
    template_code: str = "",
    source_object: str = "",
    source_id: str | None = None,
    sheet_name: str = "",
    explicit_table_id: str | None = None,
    source_kind_override: str = "",
    reuse_existing_source: bool = False,
) -> dict[str, Any]:
    """Describe the table that would be reused or created without mutating data."""
    tables = tables_for_dataset(db, dataset.id)
    if not explicit_table_id:
        profile = _inspection_structured_profile(inspection)
        if (
            str(profile.get("table_match_strategy") or "").strip().lower()
            == "explicit"
            and str(profile.get("target_table_id") or "").strip()
        ):
            explicit_table_id = str(profile["target_table_id"]).strip()
    if explicit_table_id:
        explicit = next((item for item in tables if item.id == explicit_table_id), None)
        if explicit is None:
            return {
                "table_id": "",
                "display_name": "",
                "table_action": "invalid",
                "reason": "目标表不存在或不属于当前数据集",
            }
        file_type = str(inspection.get("file_type") or "")
        explicit_family = _pipeline_family(
            file_type=file_type,
            template_code=template_code,
        )
        explicit_profile = _inspection_structured_profile(inspection)
        if (
            explicit_family == "structured"
            and explicit_profile
            and explicit.record_count
        ):
            table_type, media_kind, extraction_schema = _inspection_table_shape(
                inspection,
                template_code=template_code,
                sheet_name=sheet_name,
            )
            incoming_fields = _inspection_field_schema(
                inspection,
                dataset=dataset,
                table_type=table_type,
                media_kind=media_kind,
                extraction_schema=extraction_schema,
            )
            _merged, compatible, changes = merge_compatible_field_schema(
                list(explicit.field_schema or []),
                incoming_fields,
            )
            if not compatible:
                return {
                    "table_id": "",
                    "display_name": explicit.display_name,
                    "table_action": "invalid",
                    "reason": "固定目标表不兼容：" + "；".join(changes),
                }
        return {
            "table_id": explicit.id,
            "display_name": explicit.display_name,
            "table_action": "reuse",
            "reason": "用户指定目标表",
        }
    file_type = str(inspection.get("file_type") or "")
    family = _pipeline_family(
        file_type=file_type,
        template_code=template_code,
    )
    table_type, media_kind, extraction_schema = _inspection_table_shape(
        inspection,
        template_code=template_code,
        sheet_name=sheet_name,
    )
    fields = _inspection_field_schema(
        inspection,
        dataset=dataset,
        table_type=table_type,
        media_kind=media_kind,
        extraction_schema=extraction_schema,
    )
    signature = table_schema_signature(
        fields,
        table_type=table_type,
        media_kind=media_kind,
    )
    normalized_sheet = " ".join(str(sheet_name or "").split())
    source_kind = (
        str(source_kind_override or "").strip()
        or _source_kind(file_type, normalized_sheet)
    )
    source_identity = (
        f"{source_id or ''}\0{source_object or filename}\0{normalized_sheet}"
    )
    display_name = normalize_table_display_name(
        _pipeline_preferred_name(
            family=family,
            dataset=dataset,
            filename=filename,
            source_object=source_object,
            sheet_name=normalized_sheet,
            table_type=table_type,
        )
    )
    database_source = source_kind in {"database", "database_table", "api"}
    empty_exact_source = next(
        (
            table
            for table in tables
            if _table_matches_identity(table, source_identity)
            and int(table.record_count or 0) == 0
        ),
        None,
    )
    if empty_exact_source is not None:
        return {
            "table_id": empty_exact_source.id,
            "display_name": empty_exact_source.display_name,
            "table_action": "reuse",
            "reason": "复用同一来源的空表并刷新字段结构",
        }
    if database_source or reuse_existing_source:
        exact = next(
            (
                table
                for table in tables
                if _table_matches_identity(table, source_identity)
                and table.schema_signature == signature
            ),
            None,
        )
        if exact is not None:
            return {
                "table_id": exact.id,
                "display_name": exact.display_name,
                "table_action": "reuse",
                "reason": "复用同一来源且字段结构一致的表",
            }
    if (
        reuse_existing_source
        and not database_source
        and family == "file"
        and not normalized_sheet
    ):
        schema_table = next(
            (
                table
                for table in sorted(
                    tables,
                    key=lambda item: (
                        not item.is_default,
                        item.created_at,
                        item.id,
                    ),
                )
                if table.schema_signature == signature
                and table.table_type in {"tabular", "mixed", ""}
                and str(
                    (table.source_metadata or {}).get("pipeline_family")
                    or ""
                )
                in {"", "file", "tabular"}
            ),
            None,
        )
        if schema_table is not None:
            return {
                "table_id": schema_table.id,
                "display_name": schema_table.display_name,
                "table_action": "reuse",
                "reason": "复用字段结构一致的表格数据表",
            }
    if family in {"structured", "document", "media", "ocr"}:
        unified = None
        structured_force_new = False
        if family == "structured":
            profile_for_evolution = _inspection_structured_profile(
                inspection
            )
            strategy = (
                _structured_evolution_strategy(inspection)
                if profile_for_evolution
                else ""
            )
            structured_force_new = strategy == "new_table"
            if strategy and strategy != "new_table":
                evolved, _merged, changes = _structured_evolution_table(
                    tables,
                    incoming_schema=fields,
                )
                if evolved is not None and not (
                    strategy == "strict" and changes
                ):
                    unified = evolved
        if unified is None and not structured_force_new:
            unified = _unified_pipeline_table(
                tables,
                family=family,
                signature=signature,
            )
        if unified is not None:
            return {
                "table_id": unified.id,
                "display_name": unified.display_name,
                "table_action": "reuse",
                "reason": (
                    "按兼容字段并集复用同一张结构化数据表"
                    if family == "structured"
                    else "复用对应管线的统一数据表"
                ),
            }
    adoptable = (
        None
        if database_source
        and any(
            str((item.source_metadata or {}).get("source_identity") or "")
            for item in tables
        )
        else _adoptable_empty_default(tables)
    )
    if adoptable is not None and not database_source:
        return {
            "table_id": adoptable.id,
            "display_name": display_name,
            "table_action": "reuse",
            "reason": "使用空的默认表",
        }
    return {
        "table_id": "",
        "display_name": display_name,
        "table_action": "create",
        "reason": (
            "将按文件新建表"
            if family == "file"
            else "将创建该管线的统一数据表"
        ),
    }


def _unique_adopted_name(
    db: Session,
    table: DatasetTable,
    preferred: str,
) -> str:
    name, _ = _next_unique_name_and_slug(
        db,
        table.dataset_id,
        preferred,
        exclude_table_id=table.id,
    )
    return name


def _source_kind(file_type: str, sheet_name: str) -> str:
    if file_type == "excel" and sheet_name:
        return "excel_sheet"
    return file_type or "file"


_DOCUMENT_EXTRACTION_SCHEMA = {
    "record_type": "document",
    "documentId": "",
    "sourceFile": "",
    "fileSha256": "",
    "chunkIndex": "",
    "pageNumber": "",
    "sectionTitle": "",
    "sectionPath": "",
    "chunkType": "",
    "content": "",
    "context": "",
    "metadata": "",
    "filename": "",
    "file_type": "",
    "media_type": "",
    "size": "",
}

_OCR_EXTRACTION_SCHEMA = {
    "record_type": "ocr_page",
    "documentId": "",
    "sourceFile": "",
    "fileSha256": "",
    "pageNumber": "",
    "pageIndex": "",
    "text": "",
    "confidence": "",
    "blocks": "",
    "warnings": "",
    "metadata": "",
    "source_file": "",
    "recognized_text": "",
}

_MEDIA_EXTRACTION_SCHEMA = {
    "record_type": "media",
    "mediaId": "",
    "sourceFile": "",
    "fileSha256": "",
    "fileType": "",
    "mediaType": "",
    "size": "",
    "metadata": "",
    "thumbnailPath": "",
    "previewPath": "",
    "sourceUri": "",
    "filename": "",
    "media_type": "",
}


def _pipeline_family(
    *,
    file_type: str,
    template_code: str,
) -> str:
    if template_code == "ocr_standard":
        return "ocr"
    if template_code == "structured_standard":
        return "structured"
    if template_code == "media_standard" or file_type in {"image", "video"}:
        return "media"
    if template_code == "document_standard" or file_type in {
        "document",
        "pdf",
        "txt",
    }:
        return "document"
    return "file"


def _inspection_table_shape(
    inspection: dict[str, Any],
    *,
    template_code: str,
    sheet_name: str,
) -> tuple[str, str, dict[str, Any]]:
    file_type = str(inspection.get("file_type") or "")
    media_type = str(inspection.get("media_type") or "")
    family = _pipeline_family(
        file_type=file_type,
        template_code=template_code,
    )
    if template_code == "ocr_standard":
        return (
            "ocr",
            "ocr_page",
            dict(_OCR_EXTRACTION_SCHEMA),
        )
    if family == "media":
        return (
            "media",
            "media_asset",
            dict(_MEDIA_EXTRACTION_SCHEMA),
        )
    if family == "document":
        return (
            "document",
            "document_chunk",
            dict(_DOCUMENT_EXTRACTION_SCHEMA),
        )
    if family == "structured":
        return (
            "tabular",
            "",
            {
                "record_type": "row",
                "file_type": file_type,
                "format": str(
                    (inspection.get("metadata") or {}).get("format") or ""
                ),
            },
        )
    return (
        "tabular",
        "",
        {
            "record_type": "row",
            "file_type": file_type,
            "excel_sheet": bool(sheet_name),
        },
    )


def _inspection_structured_profile(
    inspection: dict[str, Any],
) -> dict[str, Any]:
    parse_plan = inspection.get("parse_plan")
    if not isinstance(parse_plan, dict):
        return {}
    raw = parse_plan.get("structured_profile")
    if not isinstance(raw, dict):
        return {}
    config = raw.get("config")
    return dict(config) if isinstance(config, dict) else dict(raw)


def _inspection_field_schema(
    inspection: dict[str, Any],
    *,
    dataset: Dataset,
    table_type: str,
    media_kind: str,
    extraction_schema: dict[str, Any],
) -> list[dict[str, Any]]:
    metadata = (
        inspection.get("metadata")
        if isinstance(inspection.get("metadata"), dict)
        else {}
    )
    profile = _inspection_structured_profile(inspection)
    primary_keys = list(dataset.upsert_keys or [])
    profile_primary_keys = [
        str(item).strip()
        for item in (profile.get("primary_key") or [])
        if str(item).strip()
    ]
    if not primary_keys and profile_primary_keys:
        primary_keys = profile_primary_keys
    field_hint = metadata.get("field_schema")
    if not isinstance(field_hint, list):
        field_hint = profile.get("fixed_schema")
    type_rules = profile.get("type_rules")
    if not isinstance(type_rules, dict):
        type_rules = {}
    identifiers = profile.get("identifier_fields")
    if not isinstance(identifiers, (list, tuple)):
        identifiers = []
    return infer_table_field_schema(
        [
            str(item)
            for item in (inspection.get("columns") or [])
            if str(item).strip()
        ],
        [
            row
            for row in (inspection.get("rows") or [])
            if isinstance(row, dict)
        ],
        primary_keys=primary_keys,
        media_kind=media_kind,
        extraction_schema=extraction_schema,
        field_schema_hint=(
            field_hint if isinstance(field_hint, list) else None
        ),
        identifier_fields=list(identifiers),
        type_overrides={
            str(key): str(value)
            for key, value in type_rules.items()
        },
    )


def _inspection_schema_identity(
    inspection: dict[str, Any],
    *,
    template_code: str,
    sheet_name: str,
    dataset: Dataset,
) -> tuple[str, list[dict[str, Any]]]:
    table_type, media_kind, extraction_schema = _inspection_table_shape(
        inspection,
        template_code=template_code,
        sheet_name=sheet_name,
    )
    fields = _inspection_field_schema(
        inspection,
        dataset=dataset,
        table_type=table_type,
        media_kind=media_kind,
        extraction_schema=extraction_schema,
    )
    return (
        table_schema_signature(
            fields,
            table_type=table_type,
            media_kind=media_kind,
        ),
        fields,
    )
