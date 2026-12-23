from __future__ import annotations

import hashlib
import re
import unicodedata
from pathlib import Path


MAX_DATASET_NAME_LENGTH = 120
MAX_DATASET_SLUG_LENGTH = 120
MAX_PHYSICAL_TABLE_LENGTH = 64


def normalize_resource_name(value: str) -> str:
    """Normalize a user-visible resource name for uniqueness checks."""
    normalized = unicodedata.normalize("NFKC", str(value or ""))
    return " ".join(normalized.split()).casefold()


def normalize_dataset_name(value: str) -> str:
    """Normalize a dataset name for data-space uniqueness checks."""
    return normalize_resource_name(value)


def data_type_group_for_file(file_type: str) -> str:
    """Map a concrete input type to the shared ingestion group."""
    normalized = str(file_type or "").strip().lower()
    if normalized in {
        "tabular_group",
        "document_group",
        "media_group",
    }:
        return normalized
    if normalized in {"csv", "excel", "structured"}:
        return "tabular_group"
    if normalized in {"txt", "pdf", "document"}:
        return "document_group"
    if normalized in {"image", "video"}:
        return "media_group"
    return "unknown"


def data_type_for_group(group: str) -> str:
    return {
        "tabular_group": "tabular",
        "document_group": "document",
        "media_group": "media",
    }.get(str(group or "").strip(), "mixed")


def data_type_group_for_dataset(data_type: str) -> str:
    normalized = str(data_type or "").strip().lower()
    if normalized in {"tabular", "table", "structured", "csv", "excel"}:
        return "tabular_group"
    if normalized in {"document", "docx", "pdf", "text"}:
        return "document_group"
    if normalized in {"media", "image", "video"}:
        return "media_group"
    return "mixed_group"


def dataset_slug(name: str, *, fallback: str = "dataset") -> str:
    """Return a stable ASCII-only logical identifier for a dataset."""
    normalized = normalize_dataset_name(name)
    raw = unicodedata.normalize("NFKD", normalized)
    ascii_text = raw.encode("ascii", "ignore").decode("ascii").lower()
    token = re.sub(r"[^a-z0-9]+", "-", ascii_text).strip("-")
    if not token:
        digest = hashlib.sha256(
            (normalized or fallback).encode("utf-8")
        ).hexdigest()[:10]
        token = f"{fallback}-{digest}"
    elif normalized != token:
        suffix = "-" + hashlib.sha256(
            normalized.encode("utf-8")
        ).hexdigest()[:8]
        token = (
            f"{token[: MAX_DATASET_SLUG_LENGTH - len(suffix)].rstrip('-')}"
            f"{suffix}"
        )
    return token[:MAX_DATASET_SLUG_LENGTH].rstrip("-")


def _ascii_table_fragment(value: str, fallback: str, limit: int) -> str:
    raw = unicodedata.normalize("NFKD", str(value or ""))
    ascii_text = raw.encode("ascii", "ignore").decode("ascii").lower()
    token = re.sub(r"[^a-z0-9]+", "_", ascii_text).strip("_")
    if not token:
        token = fallback
    return token[:limit].strip("_") or fallback


def dataset_storage_values(name: str) -> dict[str, str]:
    """Return deterministic logical and physical identifiers for a dataset."""
    normalized = normalize_dataset_name(name)
    slug = dataset_slug(name)
    digest = hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:10]
    fragment = _ascii_table_fragment(normalized, "dataset", 36)
    physical_table = (
        f"di_records_{fragment}_{digest}"
    )[:MAX_PHYSICAL_TABLE_LENGTH].rstrip("_")
    return {
        "slug": slug,
        "target_table": slug.replace("-", "_")[:MAX_DATASET_SLUG_LENGTH],
        "physical_table": physical_table,
    }


def excel_sheet_dataset_values(
    *,
    base_dataset_id: str,
    base_dataset_name: str,
    workbook_name: str,
    workbook_identity: str,
    sheet_name: str,
) -> dict[str, str]:
    """Build deterministic display, slug and physical table names for one sheet."""
    workbook_stem = Path(workbook_name).stem or workbook_name or "workbook"
    display_prefix = str(base_dataset_name or workbook_stem).strip()
    sheet_label = str(sheet_name or "sheet").strip()
    suffix = f" / {sheet_label}"
    display_prefix = display_prefix[: max(1, MAX_DATASET_NAME_LENGTH - len(suffix))]
    display_name = f"{display_prefix}{suffix}"[:MAX_DATASET_NAME_LENGTH].strip()
    identity = (
        f"{base_dataset_id}\0{workbook_identity}\0{sheet_name}"
    ).encode("utf-8")
    digest = hashlib.sha256(identity).hexdigest()[:8]
    workbook_token = _ascii_table_fragment(workbook_stem, "workbook", 24)
    sheet_token = _ascii_table_fragment(sheet_name, "sheet", 24)
    slug = (
        f"excel-{workbook_token}-{sheet_token}-{digest}".lower()
    )[:MAX_DATASET_SLUG_LENGTH].rstrip("-")
    physical_fragment = f"{workbook_token}_{sheet_token}"[:42].strip("_")
    physical_table = (
        f"di_excel_{physical_fragment}_{digest}"
    )[:MAX_PHYSICAL_TABLE_LENGTH].rstrip("_")
    return {
        "display_name": display_name,
        "slug": slug,
        "target_table": slug.replace("-", "_"),
        "physical_table": physical_table,
    }
