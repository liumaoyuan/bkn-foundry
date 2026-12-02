from __future__ import annotations

import hashlib
import re
import unicodedata
from pathlib import Path


MAX_DATASET_NAME_LENGTH = 120
MAX_DATASET_SLUG_LENGTH = 120
MAX_PHYSICAL_TABLE_LENGTH = 64


def dataset_slug(name: str, *, fallback: str = "dataset") -> str:
    """Return a stable ASCII-only logical identifier for a dataset."""
    raw = unicodedata.normalize("NFKD", str(name or ""))
    ascii_text = raw.encode("ascii", "ignore").decode("ascii").lower()
    token = re.sub(r"[^a-z0-9]+", "-", ascii_text).strip("-")
    if not token:
        digest = hashlib.sha256(str(name or fallback).encode("utf-8")).hexdigest()[:10]
        token = f"{fallback}-{digest}"
    return token[:MAX_DATASET_SLUG_LENGTH].rstrip("-")


def _ascii_table_fragment(value: str, fallback: str, limit: int) -> str:
    raw = unicodedata.normalize("NFKD", str(value or ""))
    ascii_text = raw.encode("ascii", "ignore").decode("ascii").lower()
    token = re.sub(r"[^a-z0-9]+", "_", ascii_text).strip("_")
    if not token:
        token = fallback
    return token[:limit].strip("_") or fallback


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
