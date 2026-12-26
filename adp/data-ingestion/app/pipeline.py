from __future__ import annotations

import hashlib
import io
import json
import logging
import math
import re
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Callable

from sqlalchemy import func, select

from .config import (
    DOCUMENT_CHUNK_MAX_CHARS,
    INGESTION_INSERT_BATCH_SIZE,
    MAX_DOCUMENT_TEXT_CHARS,
    TEXT_PREVIEW_MAX_CHARS,
    MAX_TABULAR_ROWS,
    STRUCTURED_SEGMENT_BYTES,
    STRUCTURED_SEGMENT_ROWS,
    STORAGE_DIR,
)
from .database import session_for_space
from .document_extraction import extract_document_content
from .errors import IngestionCancelled
from .file_inspector import (
    READ_ONLY_EXCEL_THRESHOLD_BYTES,
    decode_text,
    inspect_file,
    inspect_file_path,
    read_csv_rows,
)
from .ingestion_service import (
    activate_dataset_version,
    refresh_ingestion_batch_status,
)
from .cleaning import (
    clean_extracted_text,
    clean_records,
    infer_cleaning_rules,
    resolve_cleaning_rules,
)
from .tabular_plan import SheetParsePlan, parse_tabular_rows
from .models import (
    DataAsset,
    BulkBatchItem,
    Dataset,
    DatasetRecord,
    DatasetRecordRevision,
    DatasetTable,
    IngestionRun,
    StageRun,
)
from .record_storage import (
    business_record_key,
    count_dedicated_records,
    iter_dedicated_payloads,
    insert_dedicated_records,
    lock_dataset_for_write,
    persist_shared_records,
    prepare_dataset_storage,
    scope_record_key,
    upsert_dedicated_records,
)
from .dataset_table_service import (
    ensure_default_dataset_table,
    infer_table_field_schema,
    merge_compatible_field_schema,
    recalculate_dataset_record_count,
    shared_record_conditions,
    table_schema_signature,
    table_uses_physical_storage,
    tables_for_dataset,
)
from .record_contract import field_schema_diff
from .structured_ingestion import parse_structured_file, structured_format
from .structured_profile import StructuredParseProfileSpec
from .structured_segments import (
    StructuredCleaningOutput,
    StructuredSegmentBundle,
    clean_structured_segments,
    cleanup_structured_work_dir,
    iter_cleaned_segment_pairs,
    sample_segment_rows,
    stage_structured_file,
)
from .table_record_service import (
    create_version_snapshot,
    delete_stale_source_records,
    write_table_records,
)
from .seed import TEMPLATES
from .storage import storage
from .media_inspection import image_previews, video_browser_preview, video_cover_frame
from .publication_context import PublicationContext
from .runtime_metrics import (
    increment,
    observe_ms,
    observe_throughput,
    timed_metric,
)


logger = logging.getLogger(__name__)
STAGE_BY_TEMPLATE = {item["code"]: item["steps"] for item in TEMPLATES}
CLEANING_REFERENCE_ROW_LIMIT = 10_000


def _raise_if_cancelled(db, run: IngestionRun) -> None:
    db.expire(run, ["status", "cancel_requested"])
    db.refresh(run, ["status", "cancel_requested"])
    if run.cancel_requested or run.status == "cancelled":
        raise IngestionCancelled("入库任务已取消")


def utc_now() -> datetime:
    return datetime.now(UTC)


def sha256_bytes(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _normalized_reference_name(value: str) -> str:
    text = str(value or "").strip().casefold()
    return re.sub(r"[^0-9a-z\u4e00-\u9fff]+", "_", text).strip("_")


def _canonical_reference_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float) and math.isfinite(value) and value.is_integer():
        return str(int(value))
    if value is None:
        return ""
    return str(value).strip().casefold()


def _table_reference_payloads(
    db,
    table: DatasetTable,
    *,
    limit: int = CLEANING_REFERENCE_ROW_LIMIT,
) -> list[dict[str, Any]]:
    if table.record_count <= 0 or limit <= 0:
        return []
    if table_uses_physical_storage(db, table) and table.physical_table:
        try:
            payloads: list[dict[str, Any]] = []
            table_filter = (
                ""
                if table.is_default or table.legacy_dataset_id
                else table.id
            )
            for payload in iter_dedicated_payloads(
                db.get_bind(),
                table.physical_table,
                table_id=table_filter,
            ):
                if len(payloads) >= limit:
                    break
                if isinstance(payload, dict):
                    payloads.append(payload)
            return payloads
        except Exception:
            logger.warning(
                "Unable to load physical cleaning references for table %s",
                table.id,
                exc_info=True,
            )
            return []
    rows = db.scalars(
        select(DatasetRecord)
        .where(
            *shared_record_conditions(
                dataset_id=table.dataset_id,
                table=table,
            ),
            DatasetRecord.is_deleted.is_(False),
        )
        .limit(limit)
    ).all()
    return [
        dict(row.payload or {})
        for row in rows
        if isinstance(row.payload, dict)
    ]


def _prepare_cleaning_rules(
    db,
    *,
    dataset: Dataset | None,
    target_table: DatasetTable | None,
    rows: list[dict[str, Any]],
    base_config: dict[str, Any],
) -> tuple[
    dict[str, Any],
    dict[str, set[str]],
    dict[str, Any],
    list[dict[str, Any]],
]:
    table_id = target_table.id if target_table is not None else ""
    dataset_id = (
        target_table.dataset_id
        if target_table is not None
        else dataset.id
        if dataset is not None
        else ""
    )
    payload_cache: dict[str, list[dict[str, Any]]] = {}

    def payloads_for(table: DatasetTable) -> list[dict[str, Any]]:
        if table.id not in payload_cache:
            payload_cache[table.id] = _table_reference_payloads(db, table)
        return payload_cache[table.id]

    target_reference_rows = (
        payloads_for(target_table)
        if target_table is not None
        else []
    )
    primary_keys = [
        str(item).strip()
        for item in (
            target_table.upsert_keys
            if target_table is not None
            else dataset.upsert_keys
            if dataset is not None
            else []
        )
        if str(item).strip()
    ]
    config = infer_cleaning_rules(
        rows,
        config=base_config,
        field_schema=(
            list(target_table.field_schema or [])
            if target_table is not None
            else []
        ),
        primary_key_fields=primary_keys,
        reference_rows=target_reference_rows,
    )
    explicit_foreign_keys = {
        str(field): dict(rule)
        for field, rule in (config.get("foreign_keys") or {}).items()
        if isinstance(rule, dict)
    }
    foreign_keys = dict(explicit_foreign_keys)
    reference_values: dict[str, set[str]] = {}
    tables = (
        tables_for_dataset(db, dataset_id, create_default=False)
        if dataset_id
        else []
    )
    table_names = {
        table.id: {
            _normalized_reference_name(table.display_name),
            _normalized_reference_name(table.slug),
        }
        for table in tables
    }
    unique_single_fields = {
        str(fields[0])
        for fields in (config.get("unique_keys") or [])
        if isinstance(fields, (list, tuple)) and len(fields) == 1
    }
    target_columns = {
        str(key).strip().casefold()
        for row in rows
        if isinstance(row, dict)
        for key in row
        if str(key).strip() and not str(key).startswith("__")
    }
    semantic_candidates: list[tuple[int, DatasetTable]] = []
    for field in unique_single_fields:
        match = re.fullmatch(r"(.+)_(?:id|no|code)", field.casefold())
        if match is None:
            continue
        stem = match.group(1).rstrip("s")
        reference_table = next(
            (
                table
                for table in tables
                if table.id != table_id
                and (
                    target_table is None
                    or not target_table.schema_signature
                    or table.schema_signature
                    != target_table.schema_signature
                )
                and any(
                    name.rstrip("s") == stem
                    for name in table_names.get(table.id, set())
                )
            ),
            None,
        )
        if reference_table is None:
            continue
        available_columns = {
            str(item.get("name") or "").casefold()
            for item in (reference_table.field_schema or [])
            if isinstance(item, dict)
        }
        if field.casefold() not in available_columns:
            continue
        overlap = len(target_columns & available_columns)
        if (
            overlap < 3
            or overlap / max(1, len(target_columns)) < 0.6
        ):
            continue
        semantic_candidates.append((overlap, reference_table))
    semantic_reference_table: DatasetTable | None = None
    semantic_reference_rows: list[dict[str, Any]] = []
    if semantic_candidates:
        semantic_candidates.sort(
            key=lambda item: (
                -item[0],
                item[1].display_name,
                item[1].id,
            )
        )
        semantic_reference_table = semantic_candidates[0][1]
        semantic_reference_rows = payloads_for(semantic_reference_table)
    if semantic_reference_rows:
        config = infer_cleaning_rules(
            rows,
            config=base_config,
            field_schema=(
                list(target_table.field_schema or [])
                if target_table is not None
                else []
            ),
            primary_key_fields=primary_keys,
            reference_rows=[
                *target_reference_rows,
                *semantic_reference_rows,
            ],
        )
    unresolved: list[str] = []

    def resolve_foreign_key(field: str, rule: dict[str, Any]) -> None:
        table_name = _normalized_reference_name(
            str(rule.get("table") or "")
        )
        reference_table = next(
            (
                table
                for table in tables
                if table.id != table_id
                and (
                    table_name in table_names.get(table.id, set())
                    or table_name.rstrip("s")
                    in {
                        name.rstrip("s")
                        for name in table_names.get(table.id, set())
                    }
                )
            ),
            None,
        )
        if reference_table is None:
            unresolved.append(field)
            return
        reference_column = str(rule.get("column") or field).strip()
        available_columns = {
            str(item.get("name") or "").casefold()
            for item in (reference_table.field_schema or [])
            if isinstance(item, dict)
        }
        if reference_column.casefold() not in available_columns:
            candidates = [
                reference_column,
                field,
                f"{table_name}_id",
                "id",
            ]
            reference_column = next(
                (
                    candidate
                    for candidate in candidates
                    if candidate.casefold() in available_columns
                ),
                "",
            )
        if not reference_column:
            unresolved.append(field)
            return
        values = {
            _canonical_reference_value(payload.get(reference_column))
            for payload in payloads_for(reference_table)
            if payload.get(reference_column) not in (None, "")
        }
        if not values:
            unresolved.append(field)
            return
        foreign_keys[field] = {
            "table": reference_table.display_name,
            "column": reference_column,
        }
        reference_values[field] = values

    for field, rule in explicit_foreign_keys.items():
        resolve_foreign_key(field, rule)

    auto_inference_rows = max(
        1,
        int(base_config.get("min_inference_rows") or 3),
    )
    if len(rows) >= auto_inference_rows:
        for field in {
            str(key)
            for row in rows
            if isinstance(row, dict)
            for key in row
        }:
            if (
                field in foreign_keys
                or field in unique_single_fields
                or field.startswith("__")
            ):
                continue
            match = re.fullmatch(r"(.+)_(?:id|no|code)", field.casefold())
            if match is None:
                continue
            stem = match.group(1).rstrip("s")
            reference_table = next(
                (
                    table
                    for table in tables
                    if table.id != table_id
                    and (
                        target_table is None
                        or not target_table.schema_signature
                        or table.schema_signature
                        != target_table.schema_signature
                    )
                    and any(
                        name.rstrip("s") == stem
                        for name in table_names.get(table.id, set())
                    )
                ),
                None,
            )
            if reference_table is None:
                continue
            resolve_foreign_key(
                field,
                {"table": reference_table.display_name, "column": field},
            )

    config["foreign_keys"] = foreign_keys
    summary = {
        "primary_key_fields": primary_keys,
        "reference_table_ids": sorted(payload_cache),
        "reference_row_counts": {
            key: len(value) for key, value in payload_cache.items()
        },
        "enum_reference_fields": sorted(
            (config.get("enum_values") or {}).keys()
        ),
        "foreign_key_fields": sorted(reference_values),
        "unresolved_foreign_keys": sorted(set(unresolved)),
        "unique_reference_row_count": len(target_reference_rows),
        "semantic_reference_table_ids": (
            [semantic_reference_table.id]
            if semantic_reference_rows and semantic_reference_table is not None
            else []
        ),
    }
    return config, reference_values, summary, target_reference_rows


def payload_fingerprint(
    data_type: str,
    payload: dict[str, Any],
    *,
    source_object: str = "",
) -> str:
    # Record dedupe is content based. File names and source objects must not
    # change the identity of the same normalized record.
    del source_object
    canonical = json.dumps(
        {
            "data_type": data_type,
            "payload": payload,
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_document_payload(
    *,
    filename: str,
    file_type: str,
    media_type: str,
    size: int,
    metadata: dict[str, Any],
    recognized_text: str,
    artifact_path: str,
    sha256: str = "",
) -> dict[str, Any]:
    saved_text = recognized_text[:MAX_DOCUMENT_TEXT_CHARS]
    return {
        "filename": filename,
        "file_type": file_type,
        "media_type": media_type,
        "size": size,
        "sha256": sha256,
        "metadata": metadata,
        "extraction_status": metadata.get("extraction_status", "success"),
        "warnings": list(metadata.get("warnings") or []),
        "recognized_text": saved_text,
        "text_length": len(recognized_text),
        "text_truncated": len(recognized_text) > MAX_DOCUMENT_TEXT_CHARS,
        "text_preview": recognized_text[:TEXT_PREVIEW_MAX_CHARS],
        "artifact_path": artifact_path,
    }


def _document_chunks(
    text: str,
    *,
    max_chars: int = DOCUMENT_CHUNK_MAX_CHARS,
) -> list[dict[str, Any]]:
    """Keep short documents intact and split only genuinely long documents."""
    normalized = str(text or "").replace("\r\n", "\n").replace("\r", "\n")
    stripped = normalized.strip()
    if not stripped:
        return [
            {
                "chunk_type": "empty",
                "content": "",
                "page_number": None,
                "section_title": "",
                "section_path": "",
            }
        ]

    page_pattern = re.compile(
        r"^(?:---\s*page\s+(\d+)\s*---|#{1,6}\s*第\s*(\d+)\s*页\s*)$",
        re.IGNORECASE,
    )
    heading_pattern = re.compile(r"^(#{1,6})\s+(.+?)\s*$")

    def split_prefix(value: str, limit: int) -> tuple[str, str]:
        if len(value) <= limit:
            return value, ""
        window = value[:limit]
        minimum = max(1, limit // 2)
        for marker in ("\n\n", "\n", "。", "！", "？", "；", ". ", "! ", "? ", "; "):
            position = window.rfind(marker)
            if position >= minimum:
                boundary = position + len(marker)
                return value[:boundary], value[boundary:]
        return value[:limit], value[limit:]

    def page_number_from(paragraph: str) -> int | None:
        match = page_pattern.match(paragraph.strip())
        if not match:
            return None
        return int(match.group(1) or match.group(2))

    first_page: int | None = None
    first_heading = ""
    for paragraph in re.split(r"\n\s*\n", stripped):
        page_number = page_number_from(paragraph)
        if first_page is None and page_number is not None:
            first_page = page_number
        heading = heading_pattern.match(paragraph.strip())
        if not first_heading and heading:
            first_heading = heading.group(2).strip()

    if len(stripped) <= max_chars:
        return [
            {
                "chunk_type": "text",
                "content": stripped,
                "page_number": first_page,
                "section_title": first_heading,
                "section_path": first_heading,
            }
        ]

    chunks: list[dict[str, Any]] = []
    section_stack: list[tuple[int, str]] = []
    active_page: int | None = None
    current: list[str] = []
    current_length = 0
    current_has_body = False
    current_page: int | None = None
    current_title = ""
    current_path = ""
    current_body_types: set[str] = set()

    def flush() -> None:
        nonlocal current, current_length, current_has_body
        nonlocal current_page, current_title, current_path, current_body_types
        content = "\n\n".join(current).strip()
        if content:
            if current_body_types == {"table"}:
                chunk_type = "table"
            elif len(current_body_types) > 1:
                chunk_type = "mixed"
            elif current_body_types:
                chunk_type = next(iter(current_body_types))
            else:
                chunk_type = "heading"
            chunks.append(
                {
                    "chunk_type": chunk_type,
                    "content": content,
                    "page_number": current_page,
                    "section_title": current_title,
                    "section_path": current_path,
                }
            )
        current = []
        current_length = 0
        current_has_body = False
        current_page = None
        current_title = ""
        current_path = ""
        current_body_types = set()

    def start_chunk() -> None:
        nonlocal current_page, current_title, current_path
        if current:
            return
        current_page = active_page
        current_title = section_stack[-1][1] if section_stack else ""
        current_path = " / ".join(item[1] for item in section_stack)

    for raw_paragraph in re.split(r"\n\s*\n", stripped):
        paragraph = raw_paragraph.strip()
        if not paragraph:
            continue

        page_number = page_number_from(paragraph)
        if page_number is not None:
            active_page = page_number

        heading = heading_pattern.match(paragraph)
        if heading:
            level = len(heading.group(1))
            title = heading.group(2).strip()
            while section_stack and section_stack[-1][0] >= level:
                section_stack.pop()
            section_stack.append((level, title))
            kind = "heading"
        else:
            is_table = "\n" in paragraph and (
                "|" in paragraph
                and re.search(r"^\s*\|?\s*:?-{3,}", paragraph, re.MULTILINE)
            )
            kind = "table" if is_table else "text"

        separator = 2 if current else 0
        if current and current_length + separator + len(paragraph) > max_chars:
            if not current_has_body and kind != "heading":
                room = max_chars - current_length - separator
                if room > 0:
                    piece, paragraph = split_prefix(paragraph, room)
                    current.append(piece)
                    current_length += separator + len(piece)
                    current_has_body = True
                    current_body_types.add(kind)
                    flush()
                    if not paragraph:
                        continue
                else:
                    flush()
            else:
                flush()

        start_chunk()
        while paragraph:
            separator = 2 if current else 0
            room = max_chars - current_length - separator
            if room <= 0:
                flush()
                start_chunk()
                continue
            piece, paragraph = split_prefix(paragraph, room)
            current.append(piece)
            current_length += separator + len(piece)
            if kind != "heading":
                current_has_body = True
                current_body_types.add(kind)
            if paragraph:
                flush()
                start_chunk()
    flush()
    return chunks or [
        {
            "chunk_type": "text",
            "content": stripped[:max_chars],
            "page_number": first_page,
            "section_title": first_heading,
            "section_path": first_heading,
        }
    ]


def build_document_payloads(
    *,
    filename: str,
    file_type: str,
    media_type: str,
    size: int,
    metadata: dict[str, Any],
    recognized_text: str,
    artifact_path: str,
    sha256: str = "",
    document_id: str = "",
) -> list[dict[str, Any]]:
    chunks = _document_chunks(recognized_text)
    resolved_document_id = document_id or sha256 or hashlib.sha256(
        f"{filename}\0{file_type}".encode("utf-8")
    ).hexdigest()
    payloads: list[dict[str, Any]] = []
    for index, chunk in enumerate(chunks):
        legacy = build_document_payload(
            filename=filename,
            file_type=file_type,
            media_type=media_type,
            size=size,
            metadata=metadata,
            recognized_text=str(chunk.get("content") or ""),
            artifact_path=artifact_path,
            sha256=sha256,
        )
        payloads.append(
            {
                **legacy,
                "record_type": "document_chunk",
                "documentId": resolved_document_id,
                "sourceFile": filename,
                "fileSha256": sha256,
                "chunkIndex": index,
                "pageNumber": chunk.get("page_number"),
                "sectionTitle": str(chunk.get("section_title") or ""),
                "sectionPath": str(chunk.get("section_path") or ""),
                "chunkType": str(chunk.get("chunk_type") or "text"),
                "content": str(chunk.get("content") or ""),
                "context": {
                    "chunkIndex": index,
                    "chunkCount": len(chunks),
                    "previousChunk": index - 1 if index > 0 else None,
                    "nextChunk": index + 1 if index + 1 < len(chunks) else None,
                },
                "metadata": metadata,
            }
        )
    return payloads


def build_media_payload(
    *,
    filename: str,
    file_type: str,
    media_type: str,
    size: int,
    metadata: dict[str, Any],
    artifact_path: str,
    sha256: str,
    thumbnail_path: str,
    preview_path: str,
    source_uri: str,
    media_id: str = "",
) -> dict[str, Any]:
    legacy = build_document_payload(
        filename=filename,
        file_type=file_type,
        media_type=media_type,
        size=size,
        metadata=metadata,
        recognized_text="",
        artifact_path=artifact_path,
        sha256=sha256,
    )
    return {
        **legacy,
        "record_type": "media",
        "mediaId": media_id or sha256,
        "sourceFile": filename,
        "fileSha256": sha256,
        "fileType": file_type,
        "mediaType": media_type,
        "size": size,
        "metadata": metadata,
        "thumbnailPath": thumbnail_path,
        "previewPath": preview_path,
        "sourceUri": source_uri,
    }


def record_source_locator(
    run: IngestionRun,
    dataset: Dataset | None,
    payload: dict[str, Any],
    index: int,
) -> dict[str, Any]:
    context = run.source_context or {}
    source_object = run.source_object or run.original_name
    if str(context.get("kind") or "") == "database":
        primary_key_fields = list(
            context.get("primary_key_fields")
            or (dataset.upsert_keys if dataset is not None else [])
            or []
        )
        primary_key = {
            field: payload[field]
            for field in primary_key_fields
            if field in payload and payload[field] not in (None, "")
        }
        return {
            "kind": "database",
            "table": source_object,
            "primary_key": primary_key,
            "row_number": index + 1,
        }
    if run.source_path:
        locator = {
            "kind": "file",
            "file": run.original_name,
            "row_number": index + 1,
            "source_uri": run.source_path,
        }
        source_context = run.source_context or {}
        if source_context.get("data_start_row") is not None:
            try:
                locator["row_number"] = int(source_context["data_start_row"]) + index
            except (TypeError, ValueError):
                pass
        if source_context.get("sheet_name") is not None:
            locator["sheet_name"] = source_context["sheet_name"]
        if source_context.get("sheet_index") is not None:
            locator["sheet_index"] = source_context["sheet_index"]
        if source_context.get("header_row") is not None:
            locator["header_row"] = source_context["header_row"]
        if source_context.get("sheet_title"):
            locator["sheet_title"] = source_context["sheet_title"]
        if source_context.get("preamble_text"):
            locator["preamble_text"] = source_context["preamble_text"]
        if payload.get("__sheet_name") is not None:
            locator["sheet_name"] = payload["__sheet_name"]
        if payload.get("__sheet_index") is not None:
            locator["sheet_index"] = payload["__sheet_index"]
        if payload.get("page_number") is not None:
            locator["page_number"] = payload["page_number"]
        if payload.get("page_count") is not None:
            locator["page_count"] = payload["page_count"]
        return locator
    return {"kind": "record", "row_number": index + 1}


def _save_raw_rows_snapshot(
    rows: list[dict[str, Any]],
    *,
    run_id: str,
    space_id: str,
) -> tuple[str, str]:
    """Write database/API raw rows incrementally instead of one giant string."""
    with tempfile.SpooledTemporaryFile(
        max_size=8 * 1024 * 1024,
        mode="w+b",
    ) as staged:
        digest = hashlib.sha256()
        writer = io.TextIOWrapper(staged, encoding="utf-8", newline="")
        for index, row in enumerate(rows):
            if index:
                writer.write("\n")
            encoded = json.dumps(
                row,
                ensure_ascii=False,
                default=str,
                separators=(",", ":"),
            )
            writer.write(encoded)
            if index:
                digest.update(b"\n")
            digest.update(encoded.encode("utf-8"))
        writer.flush()
        writer.detach()
        staged.seek(0)
        path = storage.save_stream(
            "raw-snapshots",
            run_id,
            "raw.jsonl",
            staged,
            space_id=space_id,
        )
    return path, digest.hexdigest()


def _inspection_for_selected_sheet(
    inspection: dict[str, Any],
    source_context: dict[str, Any],
) -> dict[str, Any]:
    """Use the selected worksheet's warnings instead of workbook-wide notices."""
    if inspection.get("file_type") != "excel":
        return inspection
    sheets = inspection.get("sheets")
    if not isinstance(sheets, list) or not sheets:
        return inspection
    requested = str(source_context.get("sheet_name") or "").strip()
    if not requested:
        requested_names = source_context.get("sheet_names")
        if isinstance(requested_names, list) and len(requested_names) == 1:
            requested = str(requested_names[0] or "").strip()
    if not requested:
        return inspection
    selected = next(
        (
            sheet
            for sheet in sheets
            if isinstance(sheet, dict)
            and str(sheet.get("name") or "").strip() == requested
        ),
        None,
    )
    if selected is None:
        return inspection
    selected_metadata = (
        dict(selected.get("metadata") or {})
        if isinstance(selected.get("metadata"), dict)
        else {}
    )
    inspection_metadata = (
        dict(inspection.get("metadata") or {})
        if isinstance(inspection.get("metadata"), dict)
        else {}
    )
    return {
        **inspection,
        "columns": list(selected.get("columns") or []),
        "rows": list(selected.get("rows") or []),
        "metadata": {**inspection_metadata, **selected_metadata},
        "warnings": list(selected.get("warnings") or []),
        "sheet_name": str(selected.get("name") or requested),
        "header_mode": selected.get("header_mode"),
        "header_row": selected.get("header_row"),
        "data_start_row": selected.get("data_start_row"),
        "sheet_title": selected.get("sheet_title") or "",
        "preamble_text": list(selected.get("preamble_text") or []),
        "header_candidates": list(selected.get("header_candidates") or []),
        "recommended_header_row": selected.get(
            "recommended_header_row"
        ),
        "header_confidence": selected.get("header_confidence"),
        "requires_header_confirmation": bool(
            selected.get("requires_header_confirmation")
        ),
        "parse_plan": selected.get("parse_plan"),
    }


def set_stage(
    db,
    stage: StageRun,
    *,
    status: str,
    input_count: int | None = None,
    output_count: int | None = None,
    changed_count: int | None = None,
    warning_count: int | None = None,
    rejected_count: int | None = None,
    rule_version: str | None = None,
    summary: dict[str, Any] | None = None,
    logs: list[str] | None = None,
    error_message: str | None = None,
    commit: bool = True,
) -> None:
    now = utc_now()
    stage.status = status
    if status == "running":
        stage.started_at = stage.started_at or now
    elif status in {"success", "warning", "failed", "skipped", "cancelled"}:
        stage.started_at = stage.started_at or now
    if input_count is not None:
        stage.input_count = input_count
    if output_count is not None:
        stage.output_count = output_count
    if changed_count is not None:
        stage.changed_count = changed_count
    if warning_count is not None:
        stage.warning_count = warning_count
    if rejected_count is not None:
        stage.rejected_count = rejected_count
    if rule_version is not None:
        stage.rule_version = rule_version
    if error_message is not None:
        stage.error_message = error_message
    elif status == "failed" and isinstance(summary, dict):
        stage.error_message = str(summary.get("error") or "")
    if summary is not None:
        stage.summary = summary
    if logs is not None:
        stage.logs = logs
    if status in {"success", "warning", "failed", "skipped", "cancelled"}:
        stage.finished_at = now
        if stage.started_at:
            stage.duration_ms = max(
                0,
                int((now - stage.started_at).total_seconds() * 1000),
            )
            observe_ms(
                f"ingestion_stage_{stage.stage_key}_ms",
                stage.duration_ms,
            )
            increment("ingestion_stage_completed")
            logger.info(
                "ingestion stage run_id=%s space_id=%s stage=%s status=%s duration_ms=%s",
                stage.run_id,
                getattr(stage, "space_id", ""),
                stage.stage_key,
                status,
                stage.duration_ms,
            )
    if commit:
        db.commit()


def parse_plan_map(
    source_context: dict[str, Any],
) -> dict[str, SheetParsePlan]:
    raw = source_context.get("sheet_plans")
    if isinstance(raw, dict):
        entries = raw.items()
    elif isinstance(raw, list):
        entries = (
            (str(item.get("sheet_name") or ""), item)
            for item in raw
            if isinstance(item, dict)
        )
    else:
        entries = ()
    return {
        str(name).strip(): SheetParsePlan.from_value(
            value if isinstance(value, dict) else None,
            sheet_name=str(name),
        )
        for name, value in entries
    }


def parse_plan_from_context(
    source_context: dict[str, Any],
) -> SheetParsePlan | None:
    raw = source_context.get("parse_plan")
    if isinstance(raw, dict):
        return SheetParsePlan.from_value(
            raw,
            sheet_name=str(raw.get("sheet_name") or ""),
        )
    plans = parse_plan_map(source_context)
    if len(plans) == 1:
        return next(iter(plans.values()))
    return None


def extract_rows(
    file_type: str,
    content: bytes,
    *,
    source_context: dict[str, Any] | None = None,
    include_sheet_markers: bool = True,
    cancel_check: Callable[[], None] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any], str]:
    source_context = source_context or {}
    sheet_names = {
        str(item) for item in source_context.get("sheet_names", []) if str(item).strip()
    }
    if not sheet_names and source_context.get("sheet_name"):
        sheet_names = {str(source_context["sheet_name"])}
    plan_map = parse_plan_map(source_context)
    if file_type == "csv":
        plan_value = parse_plan_from_context(source_context)
        columns, rows = read_csv_rows(content, plan=plan_value)
        return rows, {"row_count": len(rows), "column_count": len(columns)}, ""

    if file_type == "excel":
        from openpyxl import load_workbook

        workbook = load_workbook(
            io.BytesIO(content),
            read_only=len(content) >= READ_ONLY_EXCEL_THRESHOLD_BYTES,
            data_only=True,
        )
        rows: list[dict[str, Any]] = []
        sheet_summaries: list[dict[str, Any]] = []
        for sheet_index, sheet in enumerate(workbook.worksheets):
            if cancel_check is not None:
                cancel_check()
            if sheet_names and sheet.title not in sheet_names:
                continue
            physical_rows = []
            for row_number, values in enumerate(
                sheet.iter_rows(values_only=True),
                start=1,
            ):
                if any(value is not None and str(value).strip() for value in values):
                    physical_rows.append((row_number, list(values)))
                    if len(physical_rows) > MAX_TABULAR_ROWS:
                        raise ValueError(
                            f"表格数据超过 {MAX_TABULAR_ROWS} 行限制，请拆分文件后分批入库"
                        )
            parsed = parse_tabular_rows(
                physical_rows,
                plan_map.get(sheet.title),
                sheet_name=sheet.title,
                merged_ranges=(
                    [
                        {
                            "min_row": item.min_row,
                            "max_row": item.max_row,
                            "min_col": item.min_col,
                            "max_col": item.max_col,
                        }
                        for item in sheet.merged_cells.ranges
                    ]
                    if hasattr(sheet, "merged_cells")
                    else []
                ),
            )
            columns = parsed["columns"]
            for row in parsed["rows"]:
                if include_sheet_markers:
                    row["__sheet_name"] = sheet.title
                    row["__sheet_index"] = sheet_index
                rows.append(row)
            sheet_row_count = len(parsed["rows"])
            sheet_summaries.append(
                {
                    "name": sheet.title,
                    "index": sheet_index,
                    "state": sheet.sheet_state,
                    "row_count": sheet_row_count,
                    "column_count": len(columns),
                    "header_mode": parsed["header_mode"],
                    "header_row": parsed["header_row"],
                    "data_start_row": parsed["data_start_row"],
                    "sheet_title": parsed["sheet_title"],
                    "preamble_text": parsed["preamble_text"],
                    "parse_plan": parsed["parse_plan"],
                }
            )
        metadata = {
            "sheet_count": len(sheet_summaries),
            "sheets": sheet_summaries,
            "row_count": len(rows),
        }
        workbook.close()
        return rows, metadata, ""

    if file_type == "structured":
        rows, metadata = parse_structured_file(
            str(source_context.get("filename") or ""),
            content,
            source_context=source_context,
            cancel_check=cancel_check,
        )
        return rows, metadata, ""

    if file_type == "txt":
        text = decode_text(content)
        return (
            [],
            {
                "character_count": len(text),
                "line_count": len(text.splitlines()),
                "excerpt": text[:1200],
            },
            text,
        )

    if file_type in {"pdf", "document"}:
        extracted = extract_document_content(
            file_type,
            content,
            cancel_check=cancel_check,
        )
        return [], extracted.metadata, extracted.text

    if file_type == "image":
        from PIL import Image

        image = Image.open(io.BytesIO(content))
        return (
            [],
            {
                "format": image.format,
                "width": image.width,
                "height": image.height,
                "mode": image.mode,
            },
            "",
        )

    if file_type == "video":
        return [], {"description": "视频原始文件已接收"}, ""

    return [], {}, ""


def _media_derivatives(
    run: IngestionRun,
    content: bytes,
    metadata: dict[str, Any],
    *,
    space_id: str,
) -> dict[str, str]:
    result = {
        "thumbnail_path": "",
        "preview_path": "",
    }
    if run.file_type == "image":
        try:
            thumbnail, medium = image_previews(content)
            result["thumbnail_path"] = storage.save_bytes(
                "artifacts",
                run.id,
                "thumbnail.jpg",
                thumbnail,
                space_id=space_id,
            )
            result["preview_path"] = storage.save_bytes(
                "artifacts",
                run.id,
                "preview.jpg",
                medium,
                space_id=space_id,
            )
            metadata["thumbnail_status"] = "success"
            metadata["preview_status"] = "success"
        except Exception as error:
            metadata["thumbnail_status"] = "failed"
            metadata["preview_status"] = "failed"
            metadata.setdefault("warnings", []).append(
                f"图片缩略图生成失败：{type(error).__name__}: {error}"
            )
        return result
    if run.file_type != "video":
        return result
    if metadata.get("decode_status") != "success":
        metadata["thumbnail_status"] = "not_created"
        return result
    try:
        cover = video_cover_frame(content)
        result["thumbnail_path"] = storage.save_bytes(
            "artifacts",
            run.id,
            "cover.jpg",
            cover,
            space_id=space_id,
        )
        metadata["thumbnail_status"] = "success"
    except Exception as error:
        metadata["thumbnail_status"] = "failed"
        metadata.setdefault("warnings", []).append(
            f"视频封面帧生成失败：{type(error).__name__}: {error}"
        )
    if metadata.get("browser_preview_supported"):
        result["preview_path"] = run.source_path
        metadata["preview_status"] = "native"
        metadata["transcode_status"] = "not_needed"
    else:
        try:
            compatible = video_browser_preview(content)
            result["preview_path"] = storage.save_bytes(
                "artifacts",
                run.id,
                "browser-preview.mp4",
                compatible,
                space_id=space_id,
            )
            metadata["preview_status"] = "transcoded"
            metadata["transcode_status"] = "success"
        except Exception as error:
            metadata["preview_status"] = "unsupported"
            metadata["transcode_status"] = "failed"
            metadata.setdefault("warnings", []).append(
                f"浏览器兼容预览生成失败，原视频已保留：{type(error).__name__}: {error}"
            )
    return result


def _persist_table_payloads(
    db,
    *,
    run: IngestionRun,
    dataset: Dataset | None,
    target_table: DatasetTable | None,
    payload_batches,
    source_context: dict[str, Any],
    stages: dict[str, StageRun],
    upsert_keys: list[str],
    space_id: str,
) -> tuple[int, int, int, list[dict[str, Any]], set[str]]:
    """Persist prepared records with table-level dedupe, revisions, and progress."""
    from .task_executors import db_write_slot
    from .table_record_service import write_table_records

    if target_table is None:
        raise ValueError("目标表不存在，无法写入")
    fingerprint_scope = str(source_context.get("dedupe_scope") or "")
    dedupe_stage = stages.get("dedupe")
    persist_stage = stages.get("persist")
    if dedupe_stage:
        set_stage(
            db,
            dedupe_stage,
            status="running",
            input_count=0,
            summary={"phase": "deduplicating"},
        )
    if persist_stage:
        set_stage(
            db,
            persist_stage,
            status="running",
            input_count=0,
            summary={"phase": "writing", "processed": 0},
        )
    inserted = 0
    updated = 0
    duplicates = 0
    processed = 0
    outcomes: list[dict[str, Any]] = []
    snapshot_fingerprints: set[str] = set()
    physical_storage = table_uses_physical_storage(db, target_table)

    for start_index, payloads in payload_batches:
        _raise_if_cancelled(db, run)
        if upsert_keys:
            for item in payloads:
                record_key = business_record_key(
                    upsert_keys,
                    item["payload"],
                )
                if not record_key:
                    raise ValueError(
                        "配置的业务主键字段在数据中不存在或为空："
                        + ", ".join(upsert_keys)
                    )
                if fingerprint_scope:
                    record_key = scope_record_key(
                        record_key,
                        fingerprint_scope,
                    )
                item["record_key"] = record_key

        now = utc_now()
        records: list[dict[str, Any]] = []
        for offset, item in enumerate(payloads):
            absolute_index = start_index + offset
            record_id = f"{run.id[:20]}{absolute_index:012x}"[:32]
            source_locator = record_source_locator(
                run,
                dataset,
                item["payload"],
                absolute_index,
            )
            raw_locator = {
                "raw_artifact_path": (
                    run.raw_snapshot_path
                    or run.source_path
                    or ""
                ),
                "raw_row_index": absolute_index,
                "raw_row_number": absolute_index + 1,
                "raw_payload": item.get("raw_payload", item["payload"]),
            }
            records.append(
                {
                    "id": record_id,
                    "run_id": run.id,
                    "fingerprint": item["fingerprint"],
                    "record_key": item.get("record_key", ""),
                    "data_type": item["data_type"],
                    "asset_path": (
                        run.source_path
                        if item["data_type"]
                        in {"document", "image", "video", "ocr_page"}
                        else ""
                    ),
                    "source_id": run.source_id,
                    "source_object": (
                        run.source_object or run.original_name
                    ),
                    "source_locator": source_locator,
                    "raw_locator": raw_locator,
                    "row_index": absolute_index,
                    "payload": item["payload"],
                    "created_at": now,
                }
            )

        batch_inserted = 0
        batch_updated = 0
        batch_duplicates = 0
        if physical_storage:
            with db_write_slot():
                result = write_table_records(
                    db,
                    table=target_table,
                    run=run,
                    records=records,
                    upsert_keys=upsert_keys,
                )
            batch_inserted = result.inserted
            batch_updated = result.updated
            batch_duplicates = result.duplicates
            outcomes.extend(result.outcomes)
        else:
            with db_write_slot():
                (
                    batch_inserted,
                    batch_updated,
                    batch_duplicates,
                ) = persist_shared_records(
                    db,
                    run.dataset_id,
                    [
                        {
                            **record,
                            "table_id": target_table.id,
                        }
                        for record in records
                    ],
                    table_id=target_table.id,
                )
            for index, record in enumerate(records):
                if index < batch_inserted:
                    result_name = "inserted"
                elif index < batch_inserted + batch_updated:
                    result_name = "updated"
                else:
                    result_name = "duplicate"
                outcomes.append(
                    {
                        "fingerprint": record["fingerprint"],
                        "record_key": record["record_key"],
                        "record_id": record["id"],
                        "dedupe_result": result_name,
                        "after_payload": record["payload"],
                    }
                )

        inserted += batch_inserted
        updated += batch_updated
        duplicates += batch_duplicates
        processed += len(payloads)
        snapshot_fingerprints.update(
            str(item["fingerprint"]) for item in payloads
        )
        run.inserted_count = inserted
        run.updated_count = updated
        run.duplicate_count = duplicates
        run.fetched_count = processed
        stage_summary = {
            "phase": "writing",
            "total": processed,
            "processed": processed,
            "batch_size": INGESTION_INSERT_BATCH_SIZE,
            "inserted": inserted,
            "updated": updated,
            "duplicates": duplicates,
        }
        if dedupe_stage:
            with db_write_slot():
                set_stage(
                    db,
                    dedupe_stage,
                    status="running",
                    input_count=processed,
                    output_count=inserted + updated,
                    changed_count=inserted + updated,
                    summary=stage_summary,
                    logs=[
                        f"已识别新增 {inserted}、更新 {updated}、重复 {duplicates} 条。"
                    ],
                )
        if persist_stage:
            with db_write_slot():
                set_stage(
                    db,
                    persist_stage,
                    status="running",
                    input_count=processed,
                    output_count=inserted + updated,
                    changed_count=inserted + updated,
                    summary=stage_summary,
                    logs=[
                        f"已处理 {processed} 条记录。",
                    ],
                )
        if not dedupe_stage and not persist_stage:
            with db_write_slot():
                db.commit()
        # Progress commits release the row lock; reacquire before the next
        # batch so all table writes keep the dataset-first lock order.
        lock_dataset_for_write(db, run.dataset_id)

    if dedupe_stage:
        set_stage(
            db,
            dedupe_stage,
            status="success",
            input_count=processed,
            output_count=inserted + updated,
            changed_count=inserted + updated,
            summary={
                "inserted": inserted,
                "updated": updated,
                "duplicates": duplicates,
                "unique_fingerprints": len(snapshot_fingerprints),
            },
            logs=[
                f"新增 {inserted} 条，更新 {updated} 条，跳过重复 {duplicates} 条。"
            ],
            commit=False,
        )
    if persist_stage:
        set_stage(
            db,
            persist_stage,
            status="success",
            input_count=processed,
            output_count=inserted + updated,
            changed_count=inserted + updated,
            summary={
                "total": processed,
                "processed": processed,
                "batch_size": INGESTION_INSERT_BATCH_SIZE,
                "inserted": inserted,
                "updated": updated,
                "duplicates": duplicates,
                "target_table": target_table.display_name,
                "table_id": target_table.id,
            },
            logs=[
                f"新增 {inserted} 条记录。",
                f"更新 {updated} 条记录。",
                f"跳过重复记录 {duplicates} 条。",
            ],
            commit=False,
        )
    return (
        inserted,
        updated,
        duplicates,
        outcomes,
        snapshot_fingerprints,
    )


def _table_current_count(
    db,
    *,
    dataset: Dataset | None,
    table: DatasetTable,
) -> int:
    from .dataset_table_service import shared_record_conditions

    if table_uses_physical_storage(db, table):
        return count_dedicated_records(db.connection(), table.physical_table)
    return int(
        db.scalar(
            select(func.count(DatasetRecord.id)).where(
                *shared_record_conditions(
                    dataset_id=table.dataset_id,
                    table=table,
                ),
                DatasetRecord.is_deleted.is_(False),
            )
        )
        or 0
    )


def _finalize_versioned_run(
    db,
    *,
    run: IngestionRun,
    dataset: Dataset | None,
    target_table: DatasetTable,
    inserted: int,
    updated: int,
    duplicates: int,
    outcomes: list[dict[str, Any]],
    stages: dict[str, StageRun],
    content_changed: bool,
) -> int:
    total_records = _table_current_count(
        db,
        dataset=dataset,
        table=target_table,
    )
    target_table.record_count = total_records
    if dataset is not None:
        recalculate_dataset_record_count(
            db,
            dataset,
            create_default=False,
        )
        dataset.last_ingested_at = utc_now()
    run.inserted_count = inserted
    run.updated_count = updated
    run.duplicate_count = duplicates
    run.error_count = 0
    run.status = "success"
    run.finished_at = utc_now()
    if content_changed:
        activate_dataset_version(db, run, content_changed=True)
        if not bool(
            (run.source_context or {}).get("defer_version_snapshot")
        ):
            create_version_snapshot(
                db,
                table=target_table,
                run=run,
                outcomes=outcomes,
            )
    else:
        activate_dataset_version(db, run, content_changed=False)
    refresh_ingestion_batch_status(db, run.batch_id)
    verify_stage = stages.get("verify")
    if verify_stage:
        set_stage(
            db,
            verify_stage,
            status="success",
            input_count=inserted + updated + duplicates,
            output_count=total_records,
            changed_count=inserted + updated,
            summary={
                "table_total": total_records,
                "dataset_total": dataset.record_count if dataset else total_records,
                "batch_inserted": inserted,
                "batch_updated": updated,
                "batch_duplicates": duplicates,
                "content_changed": content_changed,
                "version_number": run.version_number,
            },
            logs=["数据库数量核验通过，数据集目录已更新。"],
        )
    db.commit()
    db.refresh(run)
    return total_records


def _run_ocr_pipeline(
    db,
    *,
    run: IngestionRun,
    content: bytes,
    source_context: dict[str, Any],
    stages: dict[str, StageRun],
    target_table: DatasetTable,
    space_id: str,
) -> None:
    from .ocr_ingestion import ocr_content
    from .task_executors import pause_db_slots

    if run.file_type not in {"image", "pdf"}:
        raise ValueError("OCR 识别入库仅支持图片和 PDF")
    if run.file_type == "image" and not str(
        run.media_type or ""
    ).startswith("image/"):
        raise ValueError("当前文件不是有效图片")
    if run.file_type == "pdf" and run.media_type != "application/pdf":
        raise ValueError("当前文件不是有效 PDF")

    active = stages.get("ocr")
    if active:
        set_stage(
            db,
            active,
            status="running",
            input_count=1,
            summary={"phase": "ocr"},
        )
    with pause_db_slots():
        pages, metadata = ocr_content(
            filename=run.original_name,
            file_type=run.file_type,
            content=content,
            media_type=run.media_type,
            sha256=run.fingerprint,
            source_uri=run.source_path,
            force_all_pages=bool(source_context.get("ocr_all_pages")),
        )
    failed_pages = [
        page["page_number"]
        for page in pages
        if page.get("ocr_status") == "failed"
    ]
    warning_pages = [
        page["page_number"]
        for page in pages
        if page.get("ocr_status") != "success"
    ]
    if not pages or len(failed_pages) == len(pages):
        if active:
            set_stage(
                db,
                active,
                status="failed",
                input_count=1,
                output_count=0,
                rejected_count=len(failed_pages),
                summary={"ocr": metadata.get("ocr") or {}, "failed_pages": failed_pages},
                logs=["OCR 识别失败，未产生可用页面。"],
                error_message="OCR 识别失败，未产生可用页面",
            )
        raise ValueError("OCR 识别失败，未产生可用页面")
    if active:
        set_stage(
            db,
            active,
            status="warning" if warning_pages else "success",
            input_count=1,
            output_count=len(pages),
            warning_count=len(warning_pages),
            summary={
                "page_count": len(pages),
                "warning_pages": warning_pages,
                "failed_pages": failed_pages,
                "ocr": metadata.get("ocr") or {},
            },
            logs=[
                f"OCR 处理 {len(pages)} 页，告警/失败页 {len(warning_pages)} 页。"
            ],
        )

    raw_text = "\n\n".join(
        f"--- page {page['page_number']} ---\n"
        f"{page.get('recognized_text') or page.get('ocr_raw_text') or ''}"
        for page in pages
    )
    raw_artifact = storage.save_text(
        "artifacts",
        run.id,
        "ocr-raw.txt",
        raw_text,
        space_id=space_id,
    )
    run.artifact_path = raw_artifact
    run.raw_snapshot_path = run.source_path
    run.raw_snapshot_sha256 = run.fingerprint
    run.raw_row_count = len(pages)
    run.raw_snapshot_status = "complete"
    db.commit()

    for key, output_count in (
        ("ocr_raw_save", len(pages)),
        ("text_clean", len(pages)),
        ("layout_clean", len(pages)),
    ):
        stage = stages.get(key)
        if stage:
            set_stage(
                db,
                stage,
                status="success",
                input_count=len(pages),
                output_count=output_count,
                summary={
                    "page_count": len(pages),
                    "artifact_path": raw_artifact,
                },
                logs=["OCR 原始结果和页面边界已保留。"],
            )
    confidence_stage = stages.get("confidence_validate")
    if confidence_stage:
        set_stage(
            db,
            confidence_stage,
            status="warning" if warning_pages else "success",
            input_count=len(pages),
            output_count=len(pages) - len(failed_pages),
            warning_count=len(warning_pages),
            rejected_count=len(failed_pages),
            summary={
                "warning_pages": warning_pages,
                "failed_pages": failed_pages,
                "empty_text_pages": [
                    page["page_number"]
                    for page in pages
                    if not str(page.get("recognized_text") or "").strip()
                ],
            },
            logs=["空文本、失败页和低置信度页面已标记告警。"],
        )

    extraction_status = (
        "warning"
        if warning_pages or metadata.get("extraction_status") == "warning"
        else "success"
    )
    run.extraction_status = extraction_status
    run.quality_metadata = {
        **dict(run.quality_metadata or {}),
        "extraction_status": extraction_status,
        "ocr": metadata.get("ocr") or {},
        "warnings": list(metadata.get("warnings") or []),
        "warning_pages": warning_pages,
        "failed_pages": failed_pages,
    }
    db.commit()

    replacement_context = (
        run.source_context
        if isinstance(run.source_context, dict)
        else {}
    )
    replacement_record_identities = [
        str(item)
        for item in (
            replacement_context.get("replace_record_identities") or []
        )
        if str(item).strip()
    ]
    document_id = str(
        replacement_context.get("replace_document_id")
        or run.fingerprint
    )
    for page in pages:
        page["source_uri"] = run.source_path
        page["run_id"] = run.id
        page["table_id"] = target_table.id
        page.update(
            {
                "documentId": document_id,
                "sourceFile": run.original_name,
                "fileSha256": run.fingerprint,
                "pageIndex": max(0, int(page.get("page_number") or 1) - 1),
                "text": str(
                    page.get("recognized_text")
                    or page.get("text_preview")
                    or ""
                ),
                "confidence": page.get("ocr_confidence"),
                "warnings": list(
                    page.get("ocr_warnings")
                    or page.get("warnings")
                    or []
                ),
                "metadata": {
                    "media_type": page.get("media_type") or "",
                    "page_count": page.get("page_count") or 0,
                    "width": page.get("width") or 0,
                    "height": page.get("height") or 0,
                },
            }
        )
    payloads = []
    for page_index, page in enumerate(pages):
        fallback_record_key = (
            f"{document_id}:{max(0, int(page.get('page_number') or 1) - 1)}"
            if replacement_context.get("replace_document_id")
            else ""
        )
        record_key = (
            replacement_record_identities[page_index]
            if page_index < len(replacement_record_identities)
            else fallback_record_key
        )
        payloads.append(
            {
                "data_type": "ocr_page",
                "fingerprint": payload_fingerprint(
                    "ocr_page",
                    {
                        key: value
                        for key, value in page.items()
                        if key not in {"run_id", "table_id", "source_uri"}
                    },
                    source_object=run.fingerprint,
                ),
                "record_key": record_key,
                "payload": page,
            }
        )
    inserted, updated, duplicates, outcomes, snapshot_fingerprints = _persist_table_payloads(
        db,
        run=run,
        dataset=db.get(Dataset, run.dataset_id),
        target_table=target_table,
        payload_batches=[(0, payloads)],
        source_context=source_context,
        stages=stages,
        upsert_keys=[],
        space_id=space_id,
    )
    deleted_count = 0
    if (
        source_context.get("replace_source_object")
        or source_context.get("replace_table_current")
    ):
        deleted_records = delete_stale_source_records(
            db,
            table=target_table,
            source_id=(
                run.source_id
                if source_context.get("replace_source_object")
                else None
            ),
            source_object=(
                run.source_object or run.original_name
                if source_context.get("replace_source_object")
                else ""
            ),
            keep_fingerprints=set(snapshot_fingerprints or set()),
        )
        deleted_count = len(deleted_records)
        for record in deleted_records:
            outcomes.append(
                {
                    "fingerprint": record.get("fingerprint", ""),
                    "record_key": record.get("record_key", ""),
                    "record_id": record.get("id", ""),
                    "dedupe_result": "deleted",
                    "change_type": "deleted",
                    "before": record,
                    "after": {},
                }
            )
            db.add(
                DatasetRecordRevision(
                    dataset_id=target_table.dataset_id,
                    table_id=target_table.id,
                    record_id=str(record.get("id") or ""),
                    run_id=run.id,
                    revision_number=target_table.table_revision + 1,
                    change_type="deleted",
                    before_fingerprint=str(record.get("fingerprint") or ""),
                    after_fingerprint="",
                    before_payload=record.get("payload") or {},
                    after_payload={},
                    before_source_locator=record.get("source_locator") or {},
                    after_source_locator={},
                )
            )
    run.deleted_count = deleted_count
    _finalize_versioned_run(
        db,
        run=run,
        dataset=db.get(Dataset, run.dataset_id),
        target_table=target_table,
        inserted=inserted,
        updated=updated,
        duplicates=duplicates,
        outcomes=outcomes,
        stages=stages,
        content_changed=bool(inserted or updated or deleted_count),
    )
    observe_throughput("ingestion_files", 1)
    observe_throughput("ingestion_rows", inserted)


def _run_report_graph_pipeline(
    db,
    run: IngestionRun,
    content: bytes,
    stages: dict[str, StageRun],
    *,
    space_id: str,
) -> None:
    from .report_graph.schemas import ReportIngestOptions
    from .report_graph.rules import resolve_rule_profile
    from .report_graph.security import Viewer
    from .report_graph.service import create_report_run, process_extraction_run

    context = run.source_context or {}
    rule_selection = resolve_rule_profile(db, space_id=space_id)

    def parse_time(name: str) -> datetime | None:
        value = context.get(name)
        if not isinstance(value, str) or not value.strip():
            return None
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)

    created = create_report_run(
        db,
        space_id=space_id,
        filename=run.original_name,
        content=content,
        options=ReportIngestOptions(
            title=str(context.get("title") or Path(run.original_name).stem),
            report_type=str(context.get("report_type") or "report"),
            issuer=str(context.get("issuer") or ""),
            receiver=str(context.get("receiver") or ""),
            issued_at=parse_time("issued_at"),
            received_at=parse_time("received_at"),
            classification=str(context.get("classification") or "internal"),
            security_scope=str(context.get("security_scope") or "default"),
            timezone=str(context.get("timezone") or "Asia/Shanghai"),
            extraction_mode="rules",
            model_version="rules-report-extractor-v7",
            rule_profile_id=rule_selection.rule_profile_id,
            rule_source=rule_selection.source,
            rule_mode=rule_selection.rule_mode,
            rule_version=rule_selection.version,
            rule_checksum=rule_selection.checksum,
            rule_format=rule_selection.rule_format,
            rule_adapter=str(rule_selection.metadata.get("adapter") or ""),
            rule_application_mode=str(
                rule_selection.metadata.get("application_mode") or ""
            ),
            rule_fallback_reason=(
                "此管线执行路径没有调用平台模型，已回退到内置规则；"
                "用户自然语言规则未交给模型执行。"
                if rule_selection.source == "user"
                else ""
            ),
            prompt_version=str(
                context.get("prompt_version") or "report-graph-prompt-v1"
            ),
            lexicon_version=str(
                context.get("lexicon_version") or "report-graph-lexicon-v1"
            ),
            ontology_version=str(
                context.get("ontology_version") or "report-graph-ontology-v1"
            ),
        ),
        viewer=Viewer(
            subject=str(context.get("owner_subject") or "system:data-ingestion"),
            is_admin=bool(context.get("owner_is_admin", False)),
        ),
        source_uri=run.source_path,
    )
    from .task_executors import pause_db_slots

    with pause_db_slots():
        result = process_extraction_run(
            db,
            run_id=created.run.id,
            space_id=space_id,
            timezone=str(context.get("timezone") or "Asia/Shanghai"),
        )
    for key, stage in stages.items():
        status = result.run.stage_status.get(key, {})
        if not status:
            status = {
                "status": (
                    "success" if result.run.status.startswith("success") else "failed"
                ),
                "error": result.run.error_message,
            }
        stage.status = str(status.get("status") or "success")
        stage.started_at = stage.started_at or result.run.started_at
        stage.finished_at = result.run.finished_at
        if stage.started_at and stage.finished_at:
            stage.duration_ms = max(
                0,
                int((stage.finished_at - stage.started_at).total_seconds() * 1000),
            )
        stage.summary = {key: value for key, value in status.items() if key != "status"}
    if not result.run.status.startswith("success"):
        raise ValueError(result.run.error_message or "报文图谱抽取失败")
    counts = result.counts or {}
    run.fetched_count = 1
    run.inserted_count = int(counts.get("assertions", 0))
    run.updated_count = 0
    run.duplicate_count = 0
    run.error_count = 0
    run.status = "success"
    run.finished_at = utc_now()
    from .report_graph.models import ReportVersion

    report_version = db.get(ReportVersion, result.run.report_version_id)
    if report_version is not None:
        run.version_number = int(report_version.version_number or 0)
    dataset = db.get(Dataset, run.dataset_id)
    if dataset is not None:
        dataset.record_count += run.inserted_count
        dataset.last_ingested_at = utc_now()
    activate_dataset_version(db, run)
    refresh_ingestion_batch_status(db, run.batch_id)
    asset_exists = db.scalar(
        select(DataAsset.id).where(
            DataAsset.run_id == run.id,
            DataAsset.sha256 == run.fingerprint,
        )
    )
    if not asset_exists:
        db.add(
            DataAsset(
                run_id=run.id,
                original_name=run.original_name,
                stored_path=run.source_path,
                media_type=run.media_type,
                size=run.file_size,
                sha256=run.fingerprint,
                kind="source",
            )
        )
    from .task_executors import db_write_slot

    with db_write_slot():
        db.commit()
    observe_throughput("ingestion_files", 1)
    observe_throughput("ingestion_rows", run.inserted_count)


def preview_replacement_pipeline(
    db,
    *,
    dataset: Dataset | None,
    target_table: DatasetTable,
    filename: str,
    content: bytes,
    template_code: str,
    source_context: dict[str, Any] | None = None,
    inspection_override: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Parse and clean a replacement file without changing the current version."""

    context = {
        **dict(source_context or {}),
        "kind": "version_management",
        "filename": filename,
        "preview_only": True,
    }
    inspection = (
        dict(inspection_override)
        if isinstance(inspection_override, dict)
        else inspect_file(
            filename,
            content,
            structured_profile=(
                (context.get("structured_profile") or {}).get("config")
                if isinstance(context.get("structured_profile"), dict)
                else None
            ),
        )
    )
    file_type = str(inspection.get("file_type") or "")
    warnings = [
        str(item)
        for item in (
            inspection.get("warnings")
            or (inspection.get("metadata") or {}).get("warnings")
            or []
        )
        if str(item).strip()
    ]
    base = {
        "ok": True,
        "file_type": file_type,
        "template_code": template_code,
        "warnings": warnings,
        "total_records": 0,
        "passed_records": 0,
        "changed_fields": 0,
        "duplicate_rows": 0,
        "rejected_count": 0,
        "rejected_preview": [],
        "change_samples": [],
        "cleaning_rule_version": "",
        "field_diff": {
            "added": [],
            "removed": [],
            "type_changed": [],
            "changed": False,
        },
    }
    if file_type in {"image", "video"} and template_code != "ocr_standard":
        validation_status = str(
            (inspection.get("metadata") or {}).get("validation_status") or "valid"
        ).lower()
        passed = 0 if validation_status == "failed" else 1
        return {
            **base,
            "total_records": 1,
            "passed_records": passed,
            "rejected_count": 0 if passed else 1,
            "rejected_preview": (
                [{"row": 1, "message": "媒体文件解码或类型校验失败"}]
                if not passed
                else []
            ),
        }

    fingerprint = sha256_bytes(content)
    if template_code == "ocr_standard":
        from .ocr_ingestion import ocr_content

        pages, metadata = ocr_content(
            filename=filename,
            file_type=file_type,
            content=content,
            media_type=str(inspection.get("media_type") or ""),
            sha256=fingerprint,
            source_uri=f"preview://{filename}",
            force_all_pages=bool(context.get("ocr_all_pages")),
        )
        rejected = [
            {
                "row": int(page.get("page_number") or index),
                "message": "OCR 页面识别失败",
            }
            for index, page in enumerate(pages, start=1)
            if page.get("ocr_status") == "failed"
        ]
        return {
            **base,
            "file_type": file_type,
            "total_records": len(pages),
            "passed_records": max(0, len(pages) - len(rejected)),
            "rejected_count": len(rejected),
            "rejected_preview": rejected[:200],
            "warnings": [
                *warnings,
                *[
                    str(item)
                    for item in (metadata.get("warnings") or [])
                    if str(item).strip()
                ],
            ],
            "ocr": metadata.get("ocr") or {},
        }

    rows, metadata, extracted_text = extract_rows(
        file_type,
        content,
        source_context=context,
        include_sheet_markers=False,
    )
    if file_type in {"csv", "excel", "structured"}:
        base_config = resolve_cleaning_rules(
            table_metadata=dict(target_table.source_metadata or {}),
            run_context=context,
        )
        (
            cleaning_config,
            reference_values,
            _reference_summary,
            reference_rows,
        ) = _prepare_cleaning_rules(
            db,
            dataset=dataset,
            target_table=target_table,
            rows=rows,
            base_config=base_config,
        )
        cleaning_result = clean_records(
            rows,
            config=cleaning_config,
            raw_rows=rows,
            reference_values=reference_values,
            reference_rows=reference_rows,
        )
        columns = [
            str(item)
            for item in (inspection.get("columns") or [])
            if str(item).strip()
        ]
        for row in cleaning_result.rows:
            for key in row:
                name = str(key)
                if name and not name.startswith("__") and name not in columns:
                    columns.append(name)
        inferred_schema = infer_table_field_schema(
            columns,
            cleaning_result.rows,
            primary_keys=list(target_table.upsert_keys or []),
            media_kind=str((target_table.source_metadata or {}).get("media_kind") or ""),
            extraction_schema=(
                (target_table.source_metadata or {}).get("extraction_schema")
                if isinstance(
                    (target_table.source_metadata or {}).get("extraction_schema"),
                    dict,
                )
                else None
            ),
        )
        dedupe_upsert_keys = [
            str(item)
            for item in (target_table.upsert_keys or [])
            if str(item).strip()
        ]
        seen_fingerprints: set[str] = set()
        seen_record_keys: set[str] = set()
        additional_duplicates = 0
        accepted_records = 0
        for row in cleaning_result.rows:
            fingerprint = payload_fingerprint("row", row)
            record_key = (
                business_record_key(dedupe_upsert_keys, row)
                if dedupe_upsert_keys
                else ""
            )
            if fingerprint in seen_fingerprints or (
                record_key and record_key in seen_record_keys
            ):
                additional_duplicates += 1
                continue
            seen_fingerprints.add(fingerprint)
            if record_key:
                seen_record_keys.add(record_key)
            accepted_records += 1
        return {
            **base,
            "warnings": [
                *warnings,
                *[
                    str(item)
                    for item in (metadata.get("warnings") or [])
                    if str(item).strip()
                ],
            ],
            "total_records": int(cleaning_result.stats.get("input_rows") or 0),
            "passed_records": accepted_records,
            "changed_fields": int(
                cleaning_result.stats.get("changed_fields") or 0
            ),
            "duplicate_rows": int(
                cleaning_result.stats.get("duplicate_rows") or 0
            )
            + additional_duplicates,
            "rejected_count": int(
                cleaning_result.stats.get("rejected_count") or 0
            ),
            "rejected_preview": cleaning_result.rejected_rows[:200],
            "change_samples": cleaning_result.change_samples[:100],
            "cleaning_rule_version": cleaning_result.rule_version,
            "field_diff": field_schema_diff(
                list(target_table.field_schema or []),
                inferred_schema,
            ),
        }

    if file_type in {"document", "pdf", "txt"}:
        normalized_text, text_stats = clean_extracted_text(extracted_text)
        rejected = int(metadata.get("rejected_count") or 0)
        total = len(rows) if rows else 1
        passed = (
            len(rows)
            if rows
            else (1 if normalized_text.strip() else 0)
        )
        return {
            **base,
            "warnings": [
                *warnings,
                *[
                    str(item)
                    for item in (metadata.get("warnings") or [])
                    if str(item).strip()
                ],
            ],
            "total_records": total,
            "passed_records": passed,
            "rejected_count": rejected,
            "rejected_preview": list(metadata.get("rejected_rows") or [])[:200],
            "text_cleaning": text_stats,
        }

    return {
        **base,
        "ok": False,
        "warnings": [*warnings, f"暂不支持预览文件类型：{file_type or 'unknown'}"],
    }


def run_pipeline(
    run_id: str,
    space_id: str,
    *,
    publish_context: PublicationContext | None = None,
    auto_publish: bool = True,
) -> set[str] | None:
    from .task_executors import db_work_slot, ingestion_total_slot

    with ingestion_total_slot(), db_work_slot():
        result = _run_pipeline(run_id, space_id)
    if auto_publish:
        try:
            from .auto_publish import auto_publish_completed_run

            auto_publish_completed_run(
                run_id,
                space_id,
                publish_context=publish_context,
            )
        except Exception:
            # Ingestion has already committed successfully. Publication failures
            # must not turn the ingestion run into a failed task.
            logger.exception(
                "Automatic publication dispatch failed for run %s",
                run_id,
            )
    return result


def _local_storage_path(uri: str) -> Path | None:
    raw = str(uri or "").removeprefix("file://").strip()
    if not raw or raw.startswith("s3://"):
        return None
    path = Path(raw)
    if not path.is_absolute():
        path = STORAGE_DIR / path
    return path.resolve()


def _structured_profile_from_context(
    source_context: dict[str, Any],
) -> StructuredParseProfileSpec:
    raw = source_context.get("structured_profile")
    if not isinstance(raw, dict) or not raw:
        return StructuredParseProfileSpec(namespace_strategy="local")
    config = raw.get("config") if isinstance(raw, dict) else None
    if not isinstance(config, dict):
        config = raw if isinstance(raw, dict) else {}
    return StructuredParseProfileSpec.from_value(config)


def _structured_work_parent() -> Path:
    parent = (STORAGE_DIR / "structured-work").resolve()
    parent.mkdir(parents=True, exist_ok=True)
    return parent


def _materialize_structured_source(
    run: IngestionRun,
    *,
    space_id: str,
) -> tuple[Path, str]:
    local_path = _local_storage_path(run.source_path)
    digest = hashlib.sha256()
    if local_path is not None and local_path.is_file():
        with local_path.open("rb") as handle:
            while chunk := handle.read(1024 * 1024):
                digest.update(chunk)
        return local_path, digest.hexdigest()
    parent = _structured_work_parent()
    materialized_dir = (parent / run.id).resolve()
    if not materialized_dir.is_relative_to(parent):
        raise ValueError("结构化任务工作目录越界")
    materialized_dir.mkdir(parents=True, exist_ok=True)
    target = materialized_dir / f"source{Path(run.original_name).suffix.lower()}"
    with target.open("wb") as handle:
        for chunk in storage.iter_chunks(run.source_path):
            digest.update(chunk)
            handle.write(chunk)
    return target, digest.hexdigest()


def _run_pipeline(
    run_id: str,
    space_id: str,
) -> set[str] | None:
    from .task_executors import db_write_slot, pause_db_slots

    db = session_for_space(space_id)
    active_stage: StageRun | None = None
    persistence_guard = None
    snapshot_fingerprints: set[str] | None = None
    committed_count = 0
    pre_run_records: list[dict[str, Any]] | None = None
    physical_write_target_id = ""
    physical_write_touched = False
    structured_source_path: Path | None = None
    structured_work_dir: Path | None = None
    structured_bundle: StructuredSegmentBundle | None = None
    structured_cleaned_segments: tuple[Path, ...] = ()
    structured_profile: StructuredParseProfileSpec | None = None
    try:
        run = db.get(IngestionRun, run_id)
        if run is None:
            return None
        _raise_if_cancelled(db, run)
        run.status = "running"
        run.started_at = utc_now()
        db.commit()

        stages = {stage.stage_key: stage for stage in run.stages}
        file_type = run.file_type
        source_context = dict(run.source_context or {})
        structured_source_path: Path | None = None
        structured_work_dir: Path | None = None
        structured_bundle: StructuredSegmentBundle | None = None
        structured_cleaned_segments: tuple[Path, ...] = ()
        structured_profile: StructuredParseProfileSpec | None = None
        structured_mode = bool(
            run.template_code == "structured_standard"
            and file_type == "structured"
        )

        def activate_stage(stage: StageRun | None) -> None:
            nonlocal active_stage
            active_stage = stage

        active_stage = stages.get("receive")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="running",
                input_count=1,
                summary={"filename": run.original_name, "phase": "reading"},
            )
        if structured_mode:
            structured_profile = _structured_profile_from_context(
                source_context
            ).for_format(
                structured_format(run.original_name)
            )
            with pause_db_slots():
                structured_source_path, fingerprint = (
                    _materialize_structured_source(
                        run,
                        space_id=space_id,
                    )
                )
            content = b""
        else:
            with pause_db_slots():
                content = storage.read_bytes(run.source_path)
            fingerprint = sha256_bytes(content)
        _raise_if_cancelled(db, run)
        selected_sheet_names = {
            str(item)
            for item in source_context.get("sheet_names", [])
            if str(item).strip()
        }
        if not selected_sheet_names and source_context.get("sheet_name"):
            selected_sheet_names = {str(source_context["sheet_name"])}

        active_stage = stages.get("fingerprint")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="running",
                input_count=1,
                summary={"phase": "hashing"},
            )
        run.fingerprint = fingerprint
        db.commit()

        if run.template_code == "report_graph_standard":
            _run_report_graph_pipeline(
                db,
                run,
                content,
                stages,
                space_id=space_id,
            )
            return None

        active_stage = stages.get("receive")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="success",
                input_count=1,
                output_count=1,
                summary={
                    "filename": run.original_name,
                    "size": run.file_size if structured_mode else len(content),
                    "media_type": run.media_type,
                    "stored_path": run.source_path,
                },
                logs=["原始文件已进入持久化存储区。"],
            )

        active_stage = stages.get("fingerprint")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="success",
                input_count=1,
                output_count=1,
                summary={"sha256": run.fingerprint},
                logs=["使用 SHA-256 生成内容指纹，用于去重和追溯。"],
            )

        dataset_row = db.get(Dataset, run.dataset_id)
        target_table = (
            db.get(DatasetTable, run.table_id)
            if run.table_id
            else None
        )
        if target_table is None and dataset_row is not None:
            target_table = ensure_default_dataset_table(db, dataset_row)
            run.table_id = target_table.id
            db.flush()

        active_stage = stages.get("validate")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="running",
                input_count=1,
                summary={"phase": "validating"},
            )
        if structured_mode:
            # The structured pipeline validates and accumulates the full schema
            # in one streaming pass when it builds normalized segments.
            inspection = {
                "file_type": "structured",
                "media_type": run.media_type,
                "preview_type": "table",
                "columns": [],
                "rows": [],
                "metadata": {"validation_status": "valid"},
                "warnings": [],
                "parse_plan": dict(source_context.get("parse_plan") or {}),
            }
        else:
            with pause_db_slots():
                inspection = inspect_file(
                    run.original_name,
                    content,
                    sheet_plans=source_context.get("sheet_plans"),
                    cancel_check=lambda: _raise_if_cancelled(db, run),
                    structured_profile=(
                        (source_context.get("structured_profile") or {}).get(
                            "config"
                        )
                        if isinstance(
                            source_context.get("structured_profile"),
                            dict,
                        )
                        else None
                    ),
                )
        inspection = _inspection_for_selected_sheet(
            inspection,
            source_context,
        )
        if file_type == "unknown":
            raise ValueError("暂不支持该文件类型，请先扩展解析器。")
        raw_validation_status = (
            str(inspection["metadata"].get("validation_status") or "valid")
            .strip()
            .lower()
        )
        if raw_validation_status == "failed":
            validation_logs = list(
                inspection["warnings"]
                or inspection["metadata"].get("warnings")
                or ["媒体文件无法解码或内容与文件类型不符。"]
            )
            if active_stage:
                set_stage(
                    db,
                    active_stage,
                    status="failed",
                    input_count=1,
                    summary={
                        "file_type": inspection["file_type"],
                        "preview_type": inspection["preview_type"],
                        "metadata": inspection["metadata"],
                        "warnings": validation_logs,
                    },
                    logs=validation_logs,
                )
            raise ValueError("媒体文件校验失败：" + "；".join(validation_logs))
        if inspection["warnings"]:
            validation_status = "warning"
            validation_logs = inspection["warnings"]
        else:
            validation_status = "success"
            validation_logs = ["文件格式与内容校验通过。"]
        if active_stage:
            set_stage(
                db,
                active_stage,
                status=validation_status,
                input_count=1,
                output_count=1,
                summary={
                    "file_type": inspection["file_type"],
                    "preview_type": inspection["preview_type"],
                    "metadata": inspection["metadata"],
                    "warnings": inspection["warnings"],
                },
                logs=validation_logs,
            )

        if run.template_code == "ocr_standard":
            if target_table is None:
                raise ValueError("OCR 入库缺少目标表")
            _run_ocr_pipeline(
                db,
                run=run,
                content=content,
                source_context=source_context,
                stages=stages,
                target_table=target_table,
                space_id=space_id,
            )
            return None

        active_stage = stages.get("extract")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="running",
                input_count=1,
                summary={"phase": "extracting"},
            )
        if structured_mode and structured_source_path is not None:
            work_parent = _structured_work_parent()
            requested_work_dir = str(
                source_context.get("structured_work_dir") or ""
            ).strip()
            structured_work_dir = (
                Path(requested_work_dir).expanduser().resolve()
                if requested_work_dir
                else (work_parent / run.id / "segments").resolve()
            )
            with pause_db_slots():
                structured_bundle = stage_structured_file(
                    run.original_name,
                    structured_source_path,
                    profile=structured_profile or {},
                    source_context=source_context,
                    work_dir=structured_work_dir,
                    allowed_parent=work_parent,
                    segment_rows=STRUCTURED_SEGMENT_ROWS,
                    segment_bytes=STRUCTURED_SEGMENT_BYTES,
                    cancel_check=lambda: _raise_if_cancelled(db, run),
                )
            rows = []
            metadata = dict(structured_bundle.metadata)
            extracted_text = ""
        else:
            with pause_db_slots():
                rows, metadata, extracted_text = extract_rows(
                    file_type,
                    content,
                    source_context={
                        **source_context,
                        "filename": run.original_name,
                    },
                    include_sheet_markers=not selected_sheet_names,
                    cancel_check=lambda: _raise_if_cancelled(db, run),
                )
        if file_type in {"image", "video"}:
            inspection_metadata = (
                inspection.get("metadata")
                if isinstance(inspection.get("metadata"), dict)
                else {}
            )
            metadata = {**inspection_metadata, **metadata}
        extraction_status = str(
            metadata.get("extraction_status")
            or inspection.get("metadata", {}).get("extraction_status")
            or ("warning" if inspection.get("warnings") else "success")
        )
        if extraction_status == "failed":
            raise ValueError(
                "; ".join(
                    str(item)
                    for item in (
                        metadata.get("warnings")
                        or inspection.get("warnings")
                        or ["文档或媒体解析失败"]
                    )
                )
            )
        extracted_count = (
            structured_bundle.row_count
            if structured_bundle is not None
            else
            len(rows)
            if rows
            else (
                1
                if extracted_text.strip()
                or file_type in {"pdf", "document", "image", "video"}
                else 0
            )
        )
        run.fetched_count = extracted_count
        source_kind = str(source_context.get("kind") or "file")
        if source_kind in {"database", "api"} and rows:
            (
                run.raw_snapshot_path,
                run.raw_snapshot_sha256,
            ) = _save_raw_rows_snapshot(
                rows,
                run_id=run.id,
                space_id=space_id,
            )
            run.raw_row_count = len(rows)
            run.raw_snapshot_status = "complete"
        elif run.source_path:
            run.raw_snapshot_path = run.source_path
            run.raw_snapshot_sha256 = run.fingerprint
            run.raw_row_count = extracted_count
            run.raw_snapshot_status = "complete"
        else:
            run.raw_snapshot_status = "unavailable"
        artifact_path = ""
        if extracted_text:
            artifact_path = storage.save_text(
                "artifacts",
                run.id,
                "extracted.txt",
                extracted_text,
                space_id=space_id,
            )
            run.artifact_path = artifact_path
            db.commit()
        if active_stage:
            extracted_table_count = int(metadata.get("table_count") or 0)
            extraction_logs = [f"识别到 {extracted_count} 条可入库单元。"]
            if file_type in {"pdf", "document"}:
                extraction_logs.append(
                    f"已提取 {extracted_table_count} 个表格并转换为 Markdown。"
                    if extracted_table_count
                    else "未检测到可识别的表格，已保留文档正文。"
                )
            if extracted_text:
                extraction_logs.append("正文和表格已写入中间产物。")
            set_stage(
                db,
                active_stage,
                status=(
                    "warning"
                    if int(metadata.get("rejected_count") or 0) > 0
                    else "success"
                ),
                input_count=1,
                output_count=extracted_count,
                warning_count=int(metadata.get("rejected_count") or 0),
                rejected_count=int(metadata.get("rejected_count") or 0),
                summary={
                    "metadata": metadata,
                    "preview": (
                        sample_segment_rows(
                            structured_bundle.segments,
                            limit=5,
                        )
                        if structured_bundle is not None
                        else rows[:5]
                        if rows
                        else extracted_text[:800]
                    ),
                    "artifact_path": artifact_path,
                },
                logs=extraction_logs,
            )
        if run.template_code == "structured_standard":
            structured_schema = list(metadata.get("field_schema") or [])
            structured_schema_version = str(
                metadata.get("schema_version") or ""
            )
            run.schema_snapshot = {
                "field_schema": structured_schema,
                "schema_version": structured_schema_version,
                "source": "full_scan",
                "profile_id": run.structured_profile_id,
                "profile_version": run.structured_profile_version,
                "format": str(metadata.get("format") or ""),
                "record_path": str(metadata.get("record_path") or ""),
            }
            if target_table is not None and structured_schema:
                merged_schema, schema_compatible, schema_changes = (
                    merge_compatible_field_schema(
                        list(target_table.field_schema or []),
                        structured_schema,
                    )
                )
                if not schema_compatible:
                    raise ValueError(
                        "结构化数据 Schema 与目标表不兼容："
                        + "；".join(schema_changes)
                    )
                table_metadata = dict(target_table.source_metadata or {})
                next_signature = table_schema_signature(
                    merged_schema,
                    table_type=str(target_table.table_type or "tabular"),
                    media_kind=str(table_metadata.get("media_kind") or ""),
                )
                if (
                    merged_schema != list(target_table.field_schema or [])
                    or not target_table.schema_signature
                ):
                    target_table.field_schema = merged_schema
                    target_table.schema_signature = next_signature
                    target_table.table_revision = int(
                        target_table.table_revision or 0
                    ) + 1
                table_metadata.update(
                    {
                        "pipeline_code": run.template_code,
                        "pipeline_family": "structured",
                        "schema_version": next_signature,
                        "schema_changes": schema_changes,
                    }
                )
                target_table.source_metadata = table_metadata
                run.schema_snapshot = {
                    **run.schema_snapshot,
                    "field_schema": merged_schema,
                    "schema_version": next_signature,
                    "table_id": target_table.id,
                }
            db.flush()
            for key, log in (
                ("record_path", "已完成记录路径或 XML 节点定位。"),
                ("field_map", "已完成字段映射配置。"),
                ("nested_clean", "已完成嵌套字段和数组处理。"),
            ):
                stage = stages.get(key)
                if stage:
                    set_stage(
                        db,
                        stage,
                        status="success",
                        input_count=extracted_count,
                        output_count=extracted_count,
                        summary={
                            "record_path": metadata.get("record_path") or "",
                            "format": metadata.get("format") or "",
                            "nested_fields": list(
                                metadata.get("nested_fields") or []
                            )[:100],
                        },
                        logs=[log],
                    )

        with pause_db_slots():
            derivative_paths = _media_derivatives(
                run,
                content,
                metadata,
                space_id=space_id,
            )
        run.extraction_status = extraction_status
        run.quality_metadata = {
            "extraction_status": extraction_status,
            "warnings": list(
                metadata.get("warnings") or inspection.get("warnings") or []
            ),
            "metadata": metadata,
        }
        db.commit()

        extracted_row_count = (
            structured_bundle.row_count
            if structured_bundle is not None
            else len(rows)
        )
        cleaning_result = None
        cleaned_raw_rows: list[dict[str, Any]] = []
        cleaning_rejected_artifact = ""
        if file_type in {"csv", "excel", "structured"}:
            base_cleaning_config = resolve_cleaning_rules(
                table_metadata=(
                    target_table.source_metadata
                    if target_table is not None
                    else {}
                ),
                run_context=source_context,
            )
            (
                cleaning_config,
                cleaning_reference_values,
                cleaning_reference_summary,
                cleaning_reference_rows,
            ) = _prepare_cleaning_rules(
                db,
                dataset=dataset_row,
                target_table=target_table,
                rows=(
                    sample_segment_rows(
                        structured_bundle.segments,
                        limit=2_000,
                    )
                    if structured_bundle is not None
                    else rows
                ),
                base_config=base_cleaning_config,
            )
            with pause_db_slots():
                if structured_bundle is not None:
                    cleaning_output: StructuredCleaningOutput = (
                        clean_structured_segments(
                            structured_bundle,
                            config=cleaning_config,
                            reference_values=cleaning_reference_values,
                            reference_rows=cleaning_reference_rows,
                            cancel_check=lambda: _raise_if_cancelled(db, run),
                        )
                    )
                    cleaning_result = cleaning_output.result
                    structured_cleaned_segments = cleaning_output.segments
                else:
                    cleaning_result = clean_records(
                        rows,
                        config=cleaning_config,
                        raw_rows=rows,
                        reference_values=cleaning_reference_values,
                        reference_rows=cleaning_reference_rows,
                    )
            normalized_rows = cleaning_result.rows
            cleaned_raw_rows = cleaning_result.raw_rows
            normalized_text = ""
            if cleaning_result.rejected_rows:
                cleaning_rejected_artifact = storage.save_text(
                    "artifacts",
                    run.id,
                    "cleaning-rejected.jsonl",
                    "\n".join(
                        json.dumps(item, ensure_ascii=False, default=str)
                        for item in cleaning_result.rejected_rows
                    ),
                    space_id=space_id,
                )
            stage_keys = (
                ["normalize", "empty_clean", "text_clean", "type_convert", "row_validate"]
                if run.template_code == "tabular_standard"
                else [
                    "field_normalize",
                    "text_clean",
                    "type_convert",
                    "row_validate",
                ]
            )
            for index, key in enumerate(stage_keys):
                stage = stages.get(key)
                if stage is None:
                    continue
                stage_status = "success"
                if key == "row_validate" and cleaning_result.rejected_rows:
                    stage_status = "warning"
                stage_summary = {
                    "cleaning": cleaning_result.stats,
                    "rule_version": cleaning_result.rule_version,
                    "preview": normalized_rows[:5],
                }
                if key == "row_validate":
                    stage_summary["rejected_preview"] = (
                        cleaning_result.rejected_rows[:20]
                    )
                    stage_summary["rejected_artifact_path"] = (
                        cleaning_rejected_artifact
                    )
                set_stage(
                    db,
                    stage,
                    status=stage_status,
                    input_count=extracted_row_count,
                    output_count=int(
                        cleaning_result.stats.get("output_rows") or 0
                    ),
                    changed_count=(
                        int(cleaning_result.stats["changed_fields"])
                        if not index
                        else 0
                    ),
                    warning_count=int(
                        cleaning_result.stats["warning_count"]
                    ),
                    rejected_count=int(
                        cleaning_result.stats["rejected_count"]
                    ),
                    rule_version=cleaning_result.rule_version,
                    summary=stage_summary,
                    logs=[
                        f"规则版本 {cleaning_result.rule_version}："
                        f"成功 {len(normalized_rows)} 行，"
                        f"拒绝 {int(cleaning_result.stats['rejected_count'])} 行。"
                    ],
                    error_message=(
                        "所有记录均未通过行级校验"
                        if key == "row_validate"
                        and extracted_row_count > 0
                        and int(
                            cleaning_result.stats.get("output_rows") or 0
                        )
                        == 0
                        and int(
                            cleaning_result.stats.get("rejected_count") or 0
                        )
                        > 0
                        else ""
                    ),
                )
            if (
                extracted_row_count > 0
                and int(cleaning_result.stats.get("output_rows") or 0) == 0
                and int(cleaning_result.stats["rejected_count"]) > 0
            ):
                raise ValueError("所有记录均未通过清洗与行级校验")
            if cleaning_result.stats["rejected_count"]:
                run.extraction_status = "warning"
            run.quality_metadata = {
                **dict(run.quality_metadata or {}),
                "cleaning": {
                    **cleaning_result.stats,
                    "config": cleaning_result.config,
                    "reference_profile": cleaning_reference_summary,
                    "change_samples": cleaning_result.change_samples,
                    "rejected_preview": cleaning_result.rejected_rows[:200],
                    "rejected_artifact_path": cleaning_rejected_artifact,
                },
            }
        elif file_type in {"document", "pdf", "txt"}:
            with pause_db_slots():
                normalized_text, text_stats = clean_extracted_text(
                    extracted_text
                )
            normalized_rows = []
            active_stage = stages.get("normalize")
            if active_stage:
                set_stage(
                    db,
                    active_stage,
                    status="success",
                    input_count=max(1, extracted_count),
                    output_count=1 if normalized_text else 0,
                    changed_count=int(text_stats["removed_characters"]),
                    summary={
                        "text_cleaning": text_stats,
                        "preview": normalized_text[:800],
                    },
                    logs=[
                        "已完成正文空白、空段落和表格 Markdown 规整。"
                    ],
                )
            run.quality_metadata = {
                **dict(run.quality_metadata or {}),
                "cleaning": {"text_cleaning": text_stats},
            }
        else:
            normalized_rows = []
            normalized_text = ""
            active_stage = stages.get("normalize")
            if active_stage:
                set_stage(
                    db,
                    active_stage,
                    status="success",
                    input_count=max(1, extracted_count),
                    output_count=1,
                    summary={
                        "content_cleaning": False,
                        "note": "媒体管线仅校验资产和整理元数据，不执行内容清洗。",
                    },
                    logs=["媒体资产已完成元数据整理，原文件字节保持不变。"],
                )

        active_stage = stages.get("persist")
        _raise_if_cancelled(db, run)
        inserted = 0
        updated = 0
        duplicates = 0
        fingerprint_scope = str((run.source_context or {}).get("dedupe_scope") or "")
        replacement_context = (
            run.source_context
            if isinstance(run.source_context, dict)
            else {}
        )
        replacement_record_identities = [
            str(item)
            for item in (
                replacement_context.get("replace_record_identities") or []
            )
            if str(item).strip()
        ]
        document_payloads: list[dict[str, Any]] = []
        media_payload_items: list[dict[str, Any]] = []
        if not normalized_rows and file_type in {"document", "pdf", "txt"}:
            document_payloads = build_document_payloads(
                filename=run.original_name,
                file_type=file_type,
                media_type=run.media_type,
                size=run.file_size,
                metadata=metadata,
                recognized_text=normalized_text,
                artifact_path=artifact_path,
                sha256=run.fingerprint,
                document_id=str(
                    replacement_context.get("replace_document_id") or ""
                ),
            )
        elif not normalized_rows and file_type in {"image", "video"}:
            media_payload_items = [
                build_media_payload(
                    filename=run.original_name,
                    file_type=file_type,
                    media_type=run.media_type,
                    size=run.file_size,
                    metadata=metadata,
                    artifact_path=artifact_path,
                    sha256=run.fingerprint,
                    thumbnail_path=str(
                        derivative_paths.get("thumbnail_path") or ""
                    ),
                    preview_path=str(
                        derivative_paths.get("preview_path") or ""
                    ),
                    source_uri=run.source_path,
                    media_id=str(
                        replacement_context.get("replace_media_id") or ""
                    ),
                )
            ]
        document_payload = bool(document_payloads or media_payload_items)
        total_payload_count = (
            len(normalized_rows)
            if normalized_rows
            else int(cleaning_result.stats.get("output_rows") or 0)
            if structured_cleaned_segments and cleaning_result is not None
            else len(document_payloads) + len(media_payload_items)
        )
        structured_batch_item = (
            db.get(BulkBatchItem, run.bulk_item_id)
            if run.bulk_item_id
            else None
        )
        if structured_batch_item is not None and run.schema_snapshot:
            structured_batch_item.schema_snapshot = dict(run.schema_snapshot)
            if run.structured_profile_id:
                structured_batch_item.structured_profile_id = (
                    run.structured_profile_id
                )
                structured_batch_item.structured_profile_version = int(
                    run.structured_profile_version or 0
                )
        structured_start_segment = int(
            (structured_batch_item.checkpoint or {}).get(
                "structured_committed_segments"
            )
            or 0
        ) if structured_batch_item is not None else 0
        active_segment_index = 0

        def iter_payload_batches():
            nonlocal active_segment_index
            if structured_cleaned_segments:
                start_index = 0
                batch: list[dict[str, Any]] = []
                for segment_index, payload, raw_payload in iter_cleaned_segment_pairs(
                    structured_cleaned_segments,
                ):
                    if segment_index < structured_start_segment:
                        snapshot_fingerprints.add(
                            payload_fingerprint(
                                "row",
                                payload,
                                source_object=fingerprint_scope,
                            )
                        )
                        continue
                    active_segment_index = segment_index
                    batch.append(
                        {
                            "data_type": "row",
                            "fingerprint": payload_fingerprint(
                                "row",
                                payload,
                                source_object=fingerprint_scope,
                            ),
                            "payload": payload,
                            "raw_payload": raw_payload,
                        }
                    )
                    if len(batch) >= INGESTION_INSERT_BATCH_SIZE:
                        yield start_index, batch
                        start_index += len(batch)
                        batch = []
                if batch:
                    yield start_index, batch
                return
            if normalized_rows:
                for start_index in range(
                    0,
                    len(normalized_rows),
                    INGESTION_INSERT_BATCH_SIZE,
                ):
                    batch_rows = normalized_rows[
                        start_index : start_index + INGESTION_INSERT_BATCH_SIZE
                    ]
                    yield (
                        start_index,
                        [
                            {
                                "data_type": "row",
                                "fingerprint": payload_fingerprint(
                                    "row",
                                    row,
                                    source_object=fingerprint_scope,
                                ),
                                "payload": row,
                                "raw_payload": (
                                    cleaned_raw_rows[start_index + offset]
                                    if start_index + offset < len(cleaned_raw_rows)
                                    else row
                                ),
                            }
                            for offset, row in enumerate(batch_rows)
                        ],
                    )
                return
            if document_payloads:
                yield (
                    0,
                    [
                        {
                            "data_type": "document",
                            "fingerprint": payload_fingerprint(
                                "document",
                                payload,
                                source_object=fingerprint_scope,
                            ),
                            "record_key": (
                                replacement_record_identities[index]
                                if index
                                < len(replacement_record_identities)
                                else (
                                    f"{payload.get('documentId')}:"
                                    f"{payload.get('chunkIndex')}"
                                    if replacement_context.get(
                                        "replace_document_id"
                                    )
                                    else ""
                                )
                            ),
                            "payload": payload,
                        }
                        for index, payload in enumerate(document_payloads)
                    ],
                )
                return
            if media_payload_items:
                yield (
                    0,
                    [
                        {
                            "data_type": file_type,
                            "fingerprint": payload_fingerprint(
                                file_type,
                                payload,
                                source_object=fingerprint_scope,
                            ),
                            "record_key": (
                                str(
                                    replacement_context.get(
                                        "replace_fingerprint"
                                    )
                                    or ""
                                )
                                if replacement_context.get("replace_record_id")
                                else ""
                            ),
                            "payload": payload,
                        }
                        for payload in media_payload_items
                    ],
                )
                return

        snapshot_fingerprints = set()
        dedupe_stage = stages.get("dedupe")
        if dedupe_stage:
            set_stage(
                db,
                dedupe_stage,
                status="running",
                input_count=total_payload_count,
                summary={
                    "phase": "deduplicating",
                    "processed": 0,
                },
            )
        _raise_if_cancelled(db, run)
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="running",
                input_count=total_payload_count,
                summary={
                    "phase": "writing",
                    "total": total_payload_count,
                    "batch_size": INGESTION_INSERT_BATCH_SIZE,
                    "processed": 0,
                },
            )
        from .task_executors import dataset_write_guard

        persistence_guard = dataset_write_guard(run.dataset_id)
        persistence_guard.__enter__()
        with pause_db_slots(), timed_metric("ingestion_dataset_lock_wait_ms"):
            dataset = lock_dataset_for_write(db, run.dataset_id)
        target_table = (
            db.scalar(
                select(DatasetTable)
                .where(DatasetTable.id == run.table_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if run.table_id
            else None
        )
        if target_table is None and dataset is not None:
            target_table = ensure_default_dataset_table(db, dataset)
            run.table_id = target_table.id
        replace_whole_table = bool(
            source_context.get("replace_table_current")
        )
        replace_source_object = bool(
            source_context.get("replace_source_object")
        )
        if (
            replace_whole_table
            and target_table is not None
            and normalized_rows
            and file_type in {"csv", "excel", "structured"}
        ):
            replacement_columns: list[str] = []
            for row in normalized_rows:
                for key in row:
                    name = str(key)
                    if (
                        name
                        and not name.startswith("__")
                        and name not in replacement_columns
                    ):
                        replacement_columns.append(name)
            replacement_upsert_keys = [
                str(item)
                for item in (target_table.upsert_keys or [])
                if str(item) in replacement_columns
            ]
            metadata = dict(target_table.source_metadata or {})
            extraction_schema = (
                dict(metadata.get("extraction_schema") or {})
                if isinstance(metadata.get("extraction_schema"), dict)
                else {}
            )
            extraction_schema["file_type"] = file_type
            replacement_schema = infer_table_field_schema(
                replacement_columns,
                normalized_rows,
                primary_keys=replacement_upsert_keys,
                media_kind=str(metadata.get("media_kind") or ""),
                extraction_schema=extraction_schema,
            )
            target_table.field_schema = replacement_schema
            target_table.upsert_keys = replacement_upsert_keys
            target_table.schema_signature = table_schema_signature(
                replacement_schema,
                table_type=str(target_table.table_type or "tabular"),
                media_kind=str(metadata.get("media_kind") or ""),
            )
            metadata["pipeline_code"] = run.template_code
            metadata["extraction_schema"] = extraction_schema
            if cleaning_result is not None:
                metadata["cleaning_rules"] = dict(
                    cleaning_result.config
                )
                metadata["cleaning_rule_version"] = (
                    cleaning_result.rule_version
                )
            target_table.source_metadata = metadata
        upsert_keys = (
            list(target_table.upsert_keys or [])
            if target_table is not None
            else list(dataset.upsert_keys or [])
            if dataset is not None
            else []
        )
        source_kind = str(source_context.get("kind") or "")
        snapshot_sync = (
            str(source_context.get("source_kind") or "") == "auto_scan"
            or bool(source_context.get("replace_source_object"))
            or bool(source_context.get("replace_table_current"))
        )
        ordinary_only_new = (
            source_kind in {"file", "agent_batch", "bulk_upload"}
            and not snapshot_sync
        )
        if ordinary_only_new:
            # Manual file upload and Agent batch ingestion only append new,
            # content-deduplicated records. Updates happen in version
            # management or snapshot-based source synchronization.
            upsert_keys = []
        outcomes: list[dict[str, Any]] = []
        physical_storage = bool(
            target_table is not None
            and table_uses_physical_storage(db, target_table)
        )
        if physical_storage and target_table is not None:
            from .record_storage import ensure_record_table
            from .table_record_service import current_table_records

            dedicated_table = ensure_record_table(
                db.connection(),
                target_table.physical_table,
                at=run.started_at or utc_now(),
            )
            pre_run_records = current_table_records(db, target_table)
            physical_write_target_id = target_table.id
        else:
            dedicated_table = ""
        processed = 0
        for start_index, payloads in iter_payload_batches():
            _raise_if_cancelled(db, run)
            if upsert_keys:
                for item in payloads:
                    record_key = business_record_key(
                        upsert_keys,
                        item["payload"],
                    )
                    if not record_key:
                        raise ValueError(
                            "配置的业务主键字段在数据中不存在或为空："
                            + ", ".join(upsert_keys)
                        )
                    if fingerprint_scope:
                        record_key = scope_record_key(
                            record_key,
                            fingerprint_scope,
                        )
                    item["record_key"] = record_key
            batch_inserted = 0
            batch_updated = 0
            batch_duplicates = 0
            if dedicated_table and target_table is not None:
                now = utc_now()
                dedicated_records: list[dict[str, Any]] = []
                for offset, item in enumerate(payloads):
                    absolute_index = start_index + offset
                    source_locator = record_source_locator(
                        run,
                        dataset,
                        item["payload"],
                        absolute_index,
                    )
                    dedicated_records.append(
                        {
                            "id": f"{run.id[:20]}{absolute_index:012x}"[:32],
                            "table_id": target_table.id,
                            "run_id": run.id,
                            "fingerprint": item["fingerprint"],
                            "record_key": item.get("record_key", ""),
                            "data_type": item["data_type"],
                            "asset_path": (
                                run.source_path
                                if item["data_type"]
                                in {"document", "image", "video", "ocr_page"}
                                else ""
                            ),
                            "source_id": run.source_id,
                            "source_object": (
                                run.source_object or run.original_name
                            ),
                            "source_locator": source_locator,
                            "raw_locator": {
                                "raw_artifact_path": (
                                    run.raw_snapshot_path
                                    or run.source_path
                                    or ""
                                ),
                                "raw_row_index": absolute_index,
                                "raw_row_number": absolute_index + 1,
                                "raw_payload": item.get(
                                    "raw_payload",
                                    item["payload"],
                                ),
                            },
                            "row_index": absolute_index,
                            "payload": item["payload"],
                            "created_at": now,
                        }
                    )
                with db_write_slot():
                    write_result = write_table_records(
                        db,
                        table=target_table,
                        run=run,
                        records=dedicated_records,
                        upsert_keys=upsert_keys,
                    )
                physical_write_touched = True
                batch_inserted = write_result.inserted
                batch_updated = write_result.updated
                batch_duplicates = write_result.duplicates
                outcomes.extend(write_result.outcomes)
            else:
                with db_write_slot():
                    (
                        batch_inserted,
                        batch_updated,
                        batch_duplicates,
                    ) = persist_shared_records(
                        db,
                        run.dataset_id,
                        [
                            {
                                "table_id": (
                                    target_table.id if target_table else None
                                ),
                                "run_id": run.id,
                                "fingerprint": item["fingerprint"],
                                "record_key": item.get("record_key", ""),
                                "data_type": item["data_type"],
                                "payload": item["payload"],
                                "asset_path": (
                                    run.source_path
                                    if item["data_type"] in {"document", "image", "video"}
                                    else ""
                                ),
                                "source_id": run.source_id,
                                "source_object": run.source_object or run.original_name,
                                "source_locator": record_source_locator(
                                    run,
                                    dataset,
                                    item["payload"],
                                    start_index + offset,
                                ),
                                "raw_locator": {
                                    "raw_artifact_path": (
                                        run.raw_snapshot_path
                                        or run.source_path
                                        or ""
                                    ),
                                    "raw_row_index": start_index + offset,
                                    "raw_row_number": start_index + offset + 1,
                                    "raw_payload": item.get(
                                        "raw_payload",
                                        item["payload"],
                                    ),
                                },
                            }
                            for offset, item in enumerate(payloads)
                        ],
                        table_id=target_table.id if target_table else "",
                    )
                for index, record in enumerate(payloads):
                    if index < batch_inserted:
                        outcome_result = "inserted"
                    elif index < batch_inserted + batch_updated:
                        outcome_result = "updated"
                    else:
                        outcome_result = "duplicate"
                    outcomes.append(
                        {
                            "fingerprint": record["fingerprint"],
                            "record_key": record.get("record_key", ""),
                            "record_id": f"{run.id[:20]}{start_index + index:012x}"[:32],
                            "dedupe_result": outcome_result,
                            "after_payload": record["payload"],
                        }
                    )
            inserted += batch_inserted
            updated += batch_updated
            duplicates += batch_duplicates
            processed += len(payloads)
            committed_count = inserted
            snapshot_fingerprints.update(str(item["fingerprint"]) for item in payloads)
            run.inserted_count = inserted
            run.updated_count = updated
            run.duplicate_count = duplicates
            run.fetched_count = processed
            if (
                structured_batch_item is not None
                and structured_cleaned_segments
            ):
                committed_segments = max(
                    int(
                        (structured_batch_item.checkpoint or {}).get(
                            "structured_committed_segments"
                        )
                        or 0
                    ),
                    active_segment_index + 1,
                )
                structured_batch_item.checkpoint = {
                    **dict(structured_batch_item.checkpoint or {}),
                    "structured_committed_segments": committed_segments,
                    "structured_committed_rows": processed,
                    "structured_checkpoint_kind": (
                        "completed_normalized_segment_index"
                    ),
                }
            if active_stage:
                with db_write_slot():
                    set_stage(
                        db,
                        active_stage,
                        status="running",
                        input_count=total_payload_count,
                        output_count=inserted,
                        summary={
                            "phase": "writing",
                            "total": total_payload_count,
                            "processed": processed,
                            "percent": round(
                                processed / max(1, total_payload_count) * 100,
                                2,
                            ),
                            "batch_size": INGESTION_INSERT_BATCH_SIZE,
                            "inserted": inserted,
                            "updated": updated,
                            "duplicates": duplicates,
                        },
                        logs=[
                            f"已处理 {processed}/{total_payload_count} 条记录",
                        ],
                    )
                if dedupe_stage:
                    with db_write_slot():
                        set_stage(
                            db,
                            dedupe_stage,
                            status="running",
                            input_count=processed,
                            output_count=inserted + updated,
                            changed_count=inserted + updated,
                            summary={
                                "processed": processed,
                                "inserted": inserted,
                                "updated": updated,
                                "duplicates": duplicates,
                            },
                            logs=[
                                f"已识别新增 {inserted}、更新 {updated}、重复 {duplicates} 条。"
                            ],
                        )
            else:
                with db_write_slot():
                    db.commit()
        asset_exists = db.scalar(
            select(DataAsset.id).where(
                DataAsset.run_id == run.id,
                DataAsset.sha256 == run.fingerprint,
            )
        )
        if not asset_exists:
            db.add(
                DataAsset(
                    run_id=run.id,
                    original_name=run.original_name,
                    stored_path=run.source_path,
                    media_type=run.media_type,
                    size=run.file_size,
                    sha256=run.fingerprint,
                    kind="source",
                    thumbnail_path=derivative_paths["thumbnail_path"],
                    preview_path=derivative_paths["preview_path"],
                    asset_metadata={
                        "extraction_status": extraction_status,
                        "metadata": metadata,
                    },
                )
            )
        run.inserted_count = inserted
        run.updated_count = updated
        run.duplicate_count = duplicates
        run.fetched_count = processed
        db.commit()
        # Reacquire the dataset row lock after the mid-pipeline commit so the
        # verify/version transaction keeps the same lock order as uploads
        # (dataset -> ingestion_runs) and cannot deadlock with run creation.
        dataset = lock_dataset_for_write(db, run.dataset_id) or db.get(
            Dataset,
            run.dataset_id,
        )
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="success",
                input_count=total_payload_count,
                output_count=inserted,
                summary={
                    "total": total_payload_count,
                    "processed": processed,
                    "batch_size": INGESTION_INSERT_BATCH_SIZE,
                    "inserted": inserted,
                    "updated": updated,
                    "duplicates": duplicates,
                    "target_table": (
                        db.get(Dataset, run.dataset_id).target_table
                        if db.get(Dataset, run.dataset_id)
                        else ""
                    ),
                },
                logs=[
                    f"新增 {inserted} 条记录。",
                    f"更新 {updated} 条记录。",
                    f"跳过重复记录 {duplicates} 条。",
                ],
                commit=False,
            )
        if dedupe_stage:
            set_stage(
                db,
                dedupe_stage,
                status="success",
                input_count=total_payload_count,
                output_count=inserted + updated,
                changed_count=inserted + updated,
                summary={
                    "total": total_payload_count,
                    "processed": processed,
                    "inserted": inserted,
                    "updated": updated,
                    "duplicates": duplicates,
                    "unique_fingerprints": len(snapshot_fingerprints),
                },
                logs=[
                    f"新增 {inserted} 条，更新 {updated} 条，跳过重复 {duplicates} 条。"
                ],
                commit=False,
            )

        deleted_count = 0
        if (
            target_table is not None
            and (replace_whole_table or replace_source_object)
        ):
            deleted_records = delete_stale_source_records(
                db,
                table=target_table,
                source_id=run.source_id if replace_source_object else None,
                source_object=(
                    run.source_object or run.original_name
                    if replace_source_object
                    else ""
                ),
                keep_fingerprints=set(snapshot_fingerprints or set()),
            )
            deleted_count = len(deleted_records)
            for record in deleted_records:
                outcomes.append(
                    {
                        "fingerprint": record.get("fingerprint", ""),
                        "record_key": record.get("record_key", ""),
                        "record_id": record.get("id", ""),
                        "dedupe_result": "deleted",
                        "change_type": "deleted",
                        "before": record,
                        "after": {},
                    }
                )
                db.add(
                    DatasetRecordRevision(
                        dataset_id=target_table.dataset_id,
                        table_id=target_table.id,
                        record_id=str(record.get("id") or ""),
                        run_id=run.id,
                        revision_number=target_table.table_revision + 1,
                        change_type="deleted",
                        before_fingerprint=str(
                            record.get("fingerprint") or ""
                        ),
                        after_fingerprint="",
                        before_payload=record.get("payload") or {},
                        after_payload={},
                        before_source_locator=(
                            record.get("source_locator") or {}
                        ),
                        after_source_locator={},
                    )
                )
            run.quality_metadata = {
                **dict(run.quality_metadata or {}),
                "deleted_count": deleted_count,
            }
        run.deleted_count = deleted_count

        active_stage = stages.get("verify")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="running",
                input_count=total_payload_count,
                summary={"phase": "verifying"},
                commit=False,
            )
        dataset = db.get(Dataset, run.dataset_id)
        total_records = (
            _table_current_count(
                db,
                dataset=dataset,
                table=target_table,
            )
            if target_table is not None
            else int(
                db.scalar(
                    select(func.count(DatasetRecord.id)).where(
                        DatasetRecord.dataset_id == run.dataset_id
                    )
                )
                or 0
            )
        )
        if target_table is not None:
            target_table.record_count = total_records
        if dataset:
            table_total = recalculate_dataset_record_count(
                db,
                dataset,
                create_default=False,
            )
            dataset.record_count = table_total or total_records
            dataset.last_ingested_at = utc_now()
        content_changed = bool(inserted or updated or deleted_count)
        forced_version = bool(
            replace_whole_table
            or replace_source_object
            or source_context.get("force_version")
        )
        create_version = content_changed or forced_version
        run.status = "success"
        run.finished_at = utc_now()
        run.error_count = 0
        if target_table is not None and create_version:
            activate_dataset_version(db, run, content_changed=True)
            if not bool(source_context.get("defer_version_snapshot")):
                create_version_snapshot(
                    db,
                    table=target_table,
                    run=run,
                    outcomes=outcomes,
                )
        elif target_table is not None:
            activate_dataset_version(db, run, content_changed=False)
        refresh_ingestion_batch_status(db, run.batch_id)
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="success",
                input_count=total_payload_count,
                output_count=total_records,
                changed_count=inserted + updated,
                warning_count=(
                    int(cleaning_result.stats["warning_count"])
                    if cleaning_result is not None
                    else int((run.quality_metadata or {}).get("warning_count") or 0)
                ),
                rejected_count=(
                    int(cleaning_result.stats["rejected_count"])
                    if cleaning_result is not None
                    else int((run.quality_metadata or {}).get("rejected_count") or 0)
                ),
                rule_version=(
                    cleaning_result.rule_version
                    if cleaning_result is not None
                    else ""
                ),
                summary={
                    "dataset_total": total_records,
                    "batch_inserted": inserted,
                    "batch_updated": updated,
                    "batch_duplicates": duplicates,
                    "batch_deleted": deleted_count,
                    "content_changed": content_changed,
                    "forced_version": forced_version,
                    "version_number": run.version_number,
                    "table_id": target_table.id if target_table else "",
                    "table_name": (
                        target_table.display_name if target_table else ""
                    ),
                },
                logs=["数据库数量核验通过，数据集目录已更新。"],
                commit=False,
            )
        with db_write_slot():
            db.commit()
        persistence_guard.__exit__(None, None, None)
        persistence_guard = None
        if structured_work_dir is not None:
            cleanup_structured_work_dir(
                structured_work_dir.parent,
                allowed_parent=_structured_work_parent(),
            )
        observe_throughput("ingestion_files", 1)
        observe_throughput("ingestion_rows", inserted)
        return snapshot_fingerprints
    except IngestionCancelled:
        db.rollback()
        cancelled_committed_count = committed_count
        if physical_write_touched and physical_write_target_id:
            from .table_record_service import (
                restore_table_rows_without_version,
            )

            cancelled_table = db.get(DatasetTable, physical_write_target_id)
            if cancelled_table is not None:
                db.query(DatasetRecordRevision).filter(
                    DatasetRecordRevision.run_id == run_id
                ).delete(synchronize_session=False)
                restore_table_rows_without_version(
                    db,
                    table=cancelled_table,
                    records=pre_run_records or [],
                )
                cancelled_committed_count = 0
        run = db.get(IngestionRun, run_id)
        if run:
            run.status = "cancelled"
            run.cancel_requested = True
            run.finished_at = utc_now()
            if physical_write_touched:
                run.inserted_count = 0
                run.updated_count = 0
                run.duplicate_count = 0
            run.error_message = (
                f"入库任务已取消；已提交 {cancelled_committed_count} 条记录，可重试继续。"
            )
            refresh_ingestion_batch_status(db, run.batch_id)
            db.commit()
        if active_stage:
            stage = db.get(StageRun, active_stage.id)
            if stage:
                set_stage(
                    db,
                    stage,
                    status="cancelled",
                    summary={
                        "error": run.error_message,
                        "committed_records": cancelled_committed_count,
                    },
                    logs=["用户取消了正在执行或排队中的入库任务。"],
                )
        if structured_work_dir is not None:
            cleanup_structured_work_dir(
                structured_work_dir.parent,
                allowed_parent=_structured_work_parent(),
            )
    except Exception as error:
        logger.exception("Ingestion run failed: %s", run_id)
        db.rollback()
        rollback_committed_count = committed_count
        if physical_write_touched and physical_write_target_id:
            from .table_record_service import (
                restore_table_rows_without_version,
            )

            failed_table = db.get(DatasetTable, physical_write_target_id)
            if failed_table is not None:
                db.query(DatasetRecordRevision).filter(
                    DatasetRecordRevision.run_id == run_id
                ).delete(synchronize_session=False)
                restore_table_rows_without_version(
                    db,
                    table=failed_table,
                    records=pre_run_records or [],
                )
                parent_dataset = db.get(Dataset, failed_table.dataset_id)
                if parent_dataset is not None:
                    recalculate_dataset_record_count(
                        db,
                        parent_dataset,
                        create_default=False,
                    )
                rollback_committed_count = 0
        run = db.get(IngestionRun, run_id)
        if run:
            run.status = "failed"
            run.finished_at = utc_now()
            if physical_write_touched:
                run.inserted_count = 0
                run.updated_count = 0
                run.duplicate_count = 0
            run.error_message = (
                f"{type(error).__name__}: {error}；"
                f"已提交 {rollback_committed_count} 条记录，可重试继续；"
                "已提交记录会通过去重跳过。"
            )
            run.error_count = max(1, run.error_count)
            refresh_ingestion_batch_status(db, run.batch_id)
            db.commit()
        if active_stage:
            stage = db.get(StageRun, active_stage.id)
            if stage:
                set_stage(
                    db,
                    stage,
                    status="failed",
                    summary={
                        "error": f"{type(error).__name__}: {error}",
                        "committed_records": rollback_committed_count,
                        "requires_file_split": "行限制" in str(error),
                    },
                    error_message=f"{type(error).__name__}: {error}",
                    logs=[str(error)],
                )
    finally:
        if persistence_guard is not None:
            persistence_guard.__exit__(None, None, None)
        db.close()
    return None
