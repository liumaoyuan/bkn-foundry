# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import io
import logging
import time
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Callable

from .errors import IngestionCancelled
from .config import (
    MAX_DOCUMENT_FAILED_PAGES,
    MAX_DOCUMENT_PAGES,
    MAX_DOCUMENT_PROCESSING_SECONDS,
    PDF_OCR_MIN_TEXT_CHARS,
)
from .pdf_ocr import ocr_pdf_pages

logger = logging.getLogger(__name__)

MAX_TABLE_PREVIEWS = 10
MAX_TABLE_PREVIEW_ROWS = 6
PDF_LINE_TABLE_SETTINGS = {
    "vertical_strategy": "lines",
    "horizontal_strategy": "lines",
    "snap_tolerance": 3,
    "join_tolerance": 3,
    "intersection_tolerance": 3,
}
PDF_TEXT_TABLE_SETTINGS = {
    "vertical_strategy": "text",
    "horizontal_strategy": "text",
    "snap_tolerance": 3,
    "join_tolerance": 3,
    "intersection_tolerance": 3,
}


@dataclass(frozen=True)
class ExtractedDocument:
    text: str
    metadata: dict[str, Any]
    status: str = "success"
    warnings: tuple[str, ...] = ()


def _normalize_cell(value: Any) -> str:
    if value is None:
        return ""
    lines = [
        " ".join(line.split())
        for line in str(value).replace("\xa0", " ").splitlines()
    ]
    return "<br>".join(line for line in lines if line)


def _normalize_table_rows(raw_rows: Iterable[Iterable[Any]]) -> list[list[str]]:
    rows = []
    for raw_row in raw_rows:
        row = [_normalize_cell(value) for value in raw_row]
        if any(row):
            rows.append(row)
    if len(rows) < 2:
        return []
    column_count = max((len(row) for row in rows), default=0)
    if column_count < 2:
        return []
    return [row + [""] * (column_count - len(row)) for row in rows]


def table_to_markdown(rows: list[list[str]]) -> str:
    if not rows:
        return ""
    column_count = max((len(row) for row in rows), default=0)
    if column_count < 2:
        return ""
    header = rows[0] + [""] * (column_count - len(rows[0]))
    header = [
        (value or f"列 {index + 1}").replace("|", r"\|")
        for index, value in enumerate(header)
    ]
    body = [
        [value.replace("|", r"\|") for value in row]
        + [""] * (column_count - len(row))
        for row in rows[1:]
    ]
    lines = [
        f"| {' | '.join(header)} |",
        f"| {' | '.join('---' for _ in range(column_count))} |",
        *[f"| {' | '.join(row)} |" for row in body],
    ]
    return "\n".join(lines)


def _table_metadata(tables: list[dict[str, Any]]) -> dict[str, Any]:
    previews = [
        {
            **table,
            "rows": table["rows"][:MAX_TABLE_PREVIEW_ROWS],
        }
        for table in tables[:MAX_TABLE_PREVIEWS]
    ]
    return {
        "table_count": len(tables),
        "table_row_count": sum(table["row_count"] for table in tables),
        "tables": previews,
        "table_preview_truncated": (
            len(tables) > MAX_TABLE_PREVIEWS
            or any(
                table["row_count"] > MAX_TABLE_PREVIEW_ROWS
                for table in tables[:MAX_TABLE_PREVIEWS]
            )
        ),
    }


def _table_block(table: dict[str, Any]) -> str:
    location = (
        f"第 {table['page']} 页"
        if table.get("page") is not None
        else "正文内嵌"
    )
    return "\n\n".join(
        [
            f"## 表格 {table['index']}（{location}）",
            table_to_markdown(table["rows"]),
        ]
    )


def _extract_docx(
    content: bytes,
    *,
    cancel_check: Callable[[], None] | None = None,
) -> ExtractedDocument:
    from docx import Document
    from docx.table import Table
    from docx.text.paragraph import Paragraph

    document = Document(io.BytesIO(content))
    tables: list[dict[str, Any]] = []
    blocks: list[str] = []
    locations: list[dict[str, Any]] = []
    paragraph_count = 0
    heading_levels: list[int] = []
    section_stack: list[tuple[int, str]] = []
    section_count = 0

    for child in document.element.body.iterchildren():
        if cancel_check is not None:
            cancel_check()
        if child.tag.endswith("}p"):
            paragraph = Paragraph(child, document)
            value = " ".join(paragraph.text.split())
            if not value:
                continue
            paragraph_count += 1
            style_name = paragraph.style.name if paragraph.style is not None else ""
            heading_level = _heading_level(style_name)
            list_type = _docx_list_type(paragraph, style_name)
            if heading_level is not None:
                section_count += 1
                heading_levels.append(heading_level)
                section_stack = [
                    item for item in section_stack if item[0] < heading_level
                ]
                section_stack.append((heading_level, value))
                blocks.append(f"{'#' * heading_level} {value}")
            else:
                blocks.append(
                    f"- {value}"
                    if list_type == "bullet"
                    else f"1. {value}"
                    if list_type == "numbered"
                    else value
                )
            locations.append(
                {
                    "kind": "paragraph",
                    "paragraph_number": paragraph_count,
                    "heading_level": heading_level,
                    "section": _section_label(section_stack),
                    "list_type": list_type,
                    "text": value[:500],
                }
            )
            continue
        if not child.tag.endswith("}tbl"):
            continue

        table = Table(child, document)
        seen_cells: set[Any] = set()
        raw_rows: list[list[str]] = []
        for row in table.rows:
            values = []
            for cell in row.cells:
                marker = cell._tc
                if marker in seen_cells:
                    values.append("")
                    continue
                seen_cells.add(marker)
                values.append(cell.text)
            raw_rows.append(values)
        rows = _normalize_table_rows(raw_rows)
        if not rows:
            continue
        table = {
            "source": "docx",
            "index": len(tables) + 1,
            "row_count": len(rows),
            "column_count": len(rows[0]),
            "rows": rows,
            "paragraph_number": paragraph_count,
            "section": _section_label(section_stack),
        }
        tables.append(table)
        blocks.append(_table_block(table))
        locations.append(
            {
                "kind": "table",
                "table_number": table["index"],
                "paragraph_number": paragraph_count,
                "section": table["section"],
                "rows": len(rows),
            }
        )

    text = "\n\n".join(blocks).strip()
    status = "success" if text else "empty"
    warnings = [] if text else ["文档未提取到正文或表格内容。"]
    return ExtractedDocument(
        text=text,
        metadata={
            "paragraph_count": paragraph_count,
            "character_count": len(text),
            "section_count": section_count,
            "heading_levels": heading_levels[:200],
            "locations": locations[:500],
            "extraction_status": status,
            "warnings": warnings,
            **_table_metadata(tables),
        },
        status=status,
        warnings=tuple(warnings),
    )


def _heading_level(style_name: str) -> int | None:
    normalized = style_name.strip().casefold()
    if normalized == "title":
        return 1
    if normalized.startswith("heading"):
        suffix = normalized.removeprefix("heading").strip()
        if suffix.isdigit():
            return max(1, min(6, int(suffix)))
        if normalized.startswith("heading "):
            return 1
    return None


def _docx_list_type(paragraph: Any, style_name: str) -> str:
    normalized = style_name.strip().casefold()
    numbering = getattr(
        getattr(getattr(paragraph, "_p", None), "pPr", None),
        "numPr",
        None,
    )
    if numbering is not None:
        return "numbered"
    if "list bullet" in normalized or normalized.startswith("bullet"):
        return "bullet"
    if "list number" in normalized or normalized.startswith("number"):
        return "numbered"
    return ""


def _section_label(stack: list[tuple[int, str]]) -> str:
    return " / ".join(value for _, value in stack)


def _pdf_tables(
    content: bytes,
    *,
    page_limit: int,
    deadline: float,
    cancel_check: Callable[[], None] | None = None,
) -> tuple[list[dict[str, Any]], list[int], list[str]]:
    import pdfplumber

    tables: list[dict[str, Any]] = []
    failed_pages: list[int] = []
    warnings: list[str] = []
    with pdfplumber.open(io.BytesIO(content)) as pdf:
        for page_number, page in enumerate(pdf.pages[:page_limit], start=1):
            if cancel_check is not None:
                cancel_check()
            if time.monotonic() >= deadline:
                warnings.append("PDF 表格处理达到时间上限，剩余页未处理。")
                break
            try:
                raw_tables = page.extract_tables(PDF_LINE_TABLE_SETTINGS)
                if not raw_tables:
                    raw_tables = page.extract_tables(PDF_TEXT_TABLE_SETTINGS)
                for raw_table in raw_tables:
                    rows = _normalize_table_rows(raw_table)
                    if not rows:
                        continue
                    tables.append(
                        {
                            "source": "pdf",
                            "index": len(tables) + 1,
                            "page": page_number,
                            "row_count": len(rows),
                            "column_count": len(rows[0]),
                            "rows": rows,
                        }
                    )
            except Exception as error:
                failed_pages.append(page_number)
                warnings.append(
                    f"第 {page_number} 页表格识别失败：{type(error).__name__}: {error}"
                )
                logger.warning(
                    "PDF table extraction failed on page %s",
                    page_number,
                    exc_info=True,
                )
    return tables, failed_pages, warnings


def _extract_pdf(
    content: bytes,
    *,
    cancel_check: Callable[[], None] | None = None,
) -> ExtractedDocument:
    from pypdf import PdfReader

    started = time.monotonic()
    reader = PdfReader(io.BytesIO(content))
    if reader.is_encrypted:
        try:
            reader.decrypt("")
        except Exception:
            pass
        if reader.is_encrypted:
            return ExtractedDocument(
                text="",
                metadata={
                    "encrypted": True,
                    "extraction_status": "failed",
                    "warnings": ["PDF 已加密，需要先解除密码保护后再导入。"],
                },
                status="failed",
                warnings=("PDF 已加密，需要先解除密码保护后再导入。",),
            )
    page_count = len(reader.pages)
    page_limit = max(1, MAX_DOCUMENT_PAGES)
    selected_pages = min(page_count, page_limit)
    deadline = started + max(1.0, MAX_DOCUMENT_PROCESSING_SECONDS)
    warnings: list[str] = []
    failed_pages: list[int] = []
    try:
        tables, failed_pages, table_warnings = _pdf_tables(
            content,
            page_limit=selected_pages,
            deadline=deadline,
            cancel_check=cancel_check,
        )
        warnings.extend(table_warnings)
    except IngestionCancelled:
        raise
    except Exception as error:
        logger.exception("PDF table extraction failed; continuing with text")
        tables = []
        warnings.append(
            "PDF 表格结构识别失败，已保留文本层内容；"
            f"表格可能需要转为 DOCX 后重试（{type(error).__name__}: {error}）。"
        )
    tables_by_page: dict[int, list[dict[str, Any]]] = {}
    for table in tables:
        tables_by_page.setdefault(int(table["page"]), []).append(table)
    page_sections: dict[int, list[str]] = {}
    locations: list[dict[str, Any]] = []
    text_pages: set[int] = set()
    ocr_pending_pages: list[int] = []
    ocr_metadata: dict[str, Any] = {}
    for page_number, page in enumerate(reader.pages[:selected_pages], start=1):
        if cancel_check is not None:
            cancel_check()
        if time.monotonic() >= deadline:
            warnings.append("PDF 正文处理达到时间上限，剩余页未处理。")
            break
        try:
            page_text = (page.extract_text() or "").strip()
        except Exception as error:
            failed_pages.append(page_number)
            warnings.append(
                f"第 {page_number} 页正文提取失败：{type(error).__name__}: {error}"
            )
            page_text = ""
        native_character_count = len("".join(page_text.split()))
        if native_character_count:
            text_pages.add(page_number)
            locations.append(
                {
                    "kind": "page",
                    "page": page_number,
                    "character_count": len(page_text),
                }
            )
        if native_character_count < max(0, PDF_OCR_MIN_TEXT_CHARS):
            ocr_pending_pages.append(page_number)
        page_tables = tables_by_page.get(page_number, [])
        if page_text:
            page_sections.setdefault(page_number, []).append(
                f"## 第 {page_number} 页\n\n{page_text}"
            )
        page_sections.setdefault(page_number, []).extend(
            _table_block(table) for table in page_tables
        )
    if ocr_pending_pages:
        if cancel_check is not None:
            cancel_check()
        try:
            ocr_result = ocr_pdf_pages(
                content,
                ocr_pending_pages,
                deadline=deadline,
            )
            ocr_metadata = ocr_result.metadata
            warnings.extend(ocr_result.warnings)
            for page_number, ocr_text in sorted(ocr_result.text_by_page.items()):
                text_pages.add(page_number)
                failed_pages = [
                    page for page in failed_pages if page != page_number
                ]
                page_sections.setdefault(page_number, []).insert(
                    0,
                    f"## 第 {page_number} 页（OCR）\n\n{ocr_text}",
                )
                locations.append(
                    {
                        "kind": "ocr_page",
                        "page": page_number,
                        "character_count": len(ocr_text),
                    }
                )
            if not ocr_metadata.get("recognized_pages") and not ocr_result.warnings:
                warnings.append("PDF OCR 未识别出可用文本。")
        except Exception as error:
            logger.exception("PDF OCR fallback failed")
            warnings.append(
                "PDF 无文本层页面 OCR 失败："
                f"{type(error).__name__}: {error}"
            )
    page_blocks = [
        block
        for page_number in range(1, selected_pages + 1)
        for block in page_sections.get(page_number, [])
    ]
    text = "\n\n".join(page_blocks).strip()
    if page_count > selected_pages:
        warnings.append(
            f"PDF 共 {page_count} 页，仅处理前 {selected_pages} 页；"
            "可通过 MAX_DOCUMENT_PAGES 调整上限。"
        )
    unique_failed_pages = sorted(set(failed_pages))
    if len(unique_failed_pages) > max(0, MAX_DOCUMENT_FAILED_PAGES):
        status = "failed"
        warnings.append(
            f"失败页数 {len(unique_failed_pages)} 超过上限 "
            f"{MAX_DOCUMENT_FAILED_PAGES}，文档解析失败。"
        )
    elif not text:
        status = "ocr_required"
        warnings.append(
            "PDF 没有可提取的文本层，OCR 也未返回可用文字。"
        )
    elif warnings:
        status = "warning"
    else:
        status = "success"
    metadata = {
        "page_count": page_count,
        "processed_page_count": selected_pages,
        "text_page_count": len(text_pages),
        "pdf_ocr_min_text_chars": max(0, PDF_OCR_MIN_TEXT_CHARS),
        "remaining_page_count": max(0, page_count - selected_pages),
        "character_count": len(text),
        "encrypted": False,
        "extraction_status": status,
        "failed_pages": unique_failed_pages,
        "locations": locations,
        "warnings": warnings,
        "ocr_used": bool(ocr_metadata.get("recognized_pages")),
        "ocr": ocr_metadata,
        "processing_ms": int((time.monotonic() - started) * 1000),
        "timed_out": time.monotonic() >= deadline,
        **_table_metadata(tables),
    }
    return ExtractedDocument(
        text=text,
        metadata=metadata,
        status=status,
        warnings=tuple(warnings),
    )


def extract_document_content(
    file_type: str,
    content: bytes,
    *,
    cancel_check: Callable[[], None] | None = None,
) -> ExtractedDocument:
    started = time.monotonic()
    try:
        extracted = (
            _extract_pdf(content, cancel_check=cancel_check)
            if file_type == "pdf"
            else _extract_docx(content, cancel_check=cancel_check)
            if file_type == "document"
            else None
        )
    except Exception as error:
        warning = f"文档损坏或格式不兼容：{type(error).__name__}: {error}"
        logger.exception("Document extraction failed")
        return ExtractedDocument(
            text="",
            metadata={
                "extraction_status": "failed",
                "warnings": [warning],
                "processing_ms": int((time.monotonic() - started) * 1000),
            },
            status="failed",
            warnings=(warning,),
        )
    if extracted is None:
        raise ValueError(f"不支持的文档类型：{file_type}")
    extracted.metadata.setdefault(
        "processing_ms",
        int((time.monotonic() - started) * 1000),
    )
    return extracted
