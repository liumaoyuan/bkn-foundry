from __future__ import annotations

import io
import os
import re
import time
import zipfile
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Any
from xml.etree import ElementTree

from ..config import (
    MAX_DOCUMENT_PAGES,
    MAX_DOCUMENT_OCR_PAGES,
    MAX_DOCUMENT_PROCESSING_SECONDS,
    PDF_OCR_DPI,
    PDF_OCR_LANGUAGE,
    PDF_OCR_MIN_TEXT_CHARS,
    RAPID_OCR_ENABLED,
    RAPID_OCR_INTER_OP_THREADS,
    RAPID_OCR_INTRA_OP_THREADS,
    RAPID_OCR_MAX_SIDE_LEN,
    RAPID_OCR_TEXT_SCORE,
)
from ..document_extraction import _pdf_tables, table_to_markdown
from ..file_inspector import decode_text
from ..pdf_ocr import ocr_pdf_pages

if TYPE_CHECKING:
    from .adapter_rules import CompiledAdapterRule

REPORT_PARSER_VERSION = "report-parser-v13"
SUPPORTED_SUFFIXES = {
    ".txt",
    ".md",
    ".docx",
    ".pdf",
    ".csv",
    ".xlsx",
    ".xlsm",
    ".zip",
    ".jpg",
    ".jpeg",
    ".png",
    ".webp",
    ".bmp",
    ".tif",
    ".tiff",
}
MAX_PARAGRAPH_TITLE_CHARS = 120
MAX_REPORT_CHUNKS = max(
    1,
    min(10_000, int(os.getenv("REPORT_GRAPH_MAX_CHUNKS", "2000"))),
)


class ReportParseError(ValueError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


_OCR_LINE_NORMALIZATIONS = (
    (re.compile(r"(?m)^\s*BGT\s*[：:]\s*"), "参与方："),
    (re.compile(r"發人布單位"), "发布单位"),
    (re.compile(r"報文編號"), "报文编号"),
    (re.compile(r"報文標題"), "报文标题"),
    (re.compile(r"發布單位"), "发布单位"),
    (re.compile(r"接收單位"), "接收单位"),
    (re.compile(r"地點"), "地点"),
    (re.compile(r"時間"), "时间"),
)


def normalize_ocr_text(text: str) -> tuple[str, list[str]]:
    """Normalize recurring OCR label errors while retaining OCR warnings."""

    normalized = text
    changes: list[str] = []
    for pattern, replacement in _OCR_LINE_NORMALIZATIONS:
        updated, count = pattern.subn(replacement, normalized)
        if count:
            changes.append(f"{pattern.pattern} -> {replacement}")
            normalized = updated
    return normalized, changes


def _table_is_redundant(page_text: str, rows: list[list[str]]) -> bool:
    """Detect a false table that is just the page text split into columns."""

    page = re.sub(r"[\W_]+", "", page_text, flags=re.UNICODE).casefold()
    if len(page) < 80:
        return False
    cells = [
        re.sub(r"[\W_]+", "", cell, flags=re.UNICODE).casefold()
        for row in rows
        for cell in row
        if len(re.sub(r"[\W_]+", "", cell, flags=re.UNICODE)) >= 4
    ]
    if len(cells) < 4:
        return False
    contained = sum(1 for cell in cells if cell in page)
    return contained / len(cells) >= 0.8


@dataclass(frozen=True)
class TextBlock:
    start: int
    end: int
    page: int
    paragraph: int
    kind: str = "paragraph"


@dataclass(frozen=True)
class ParsedDocument:
    text: str
    media_type: str
    page_count: int
    blocks: list[TextBlock]
    metadata: dict[str, Any] = field(default_factory=dict)
    warnings: list[dict[str, Any]] = field(default_factory=list)
    deterministic_records: list[Any] = field(default_factory=list)


@dataclass(frozen=True)
class ReportChunkData:
    chunk_index: int
    page_start: int | None
    page_end: int | None
    paragraph_start: int | None
    paragraph_end: int | None
    char_start: int
    char_end: int
    text: str
    text_hash: str
    metadata: dict[str, Any]


def _append_block(
    parts: list[str],
    blocks: list[TextBlock],
    text: str,
    *,
    page: int,
    paragraph: int,
    kind: str = "paragraph",
) -> None:
    normalized = text.strip()
    if not normalized:
        return
    if parts:
        parts.append("\n\n")
    start = sum(len(item) for item in parts)
    parts.append(normalized)
    blocks.append(
        TextBlock(
            start=start,
            end=start + len(normalized),
            page=max(1, page),
            paragraph=max(1, paragraph),
            kind=kind,
        )
    )


def _text_line_kind(line: str) -> str:
    stripped = line.strip()
    if not stripped:
        return "blank"
    if re.match(r"^#{1,6}\s+", stripped):
        return "heading"
    if stripped.startswith("|") and stripped.endswith("|"):
        return "table"
    if re.match(r"^(?:[-*+]|\d+[.)])\s+", stripped):
        return "list"
    if stripped.startswith(">"):
        return "quote"
    if stripped.startswith("```") or stripped.startswith("~~~"):
        return "code_fence"
    return "paragraph"


def _parse_text(content: bytes, *, suffix: str = ".txt") -> ParsedDocument:
    text = decode_text(content)
    parts: list[str] = []
    blocks: list[TextBlock] = []
    paragraph = 0
    headings = 0
    list_items = 0
    table_blocks = 0
    current_kind = ""
    current_lines: list[str] = []
    in_code_fence = False

    def flush() -> None:
        nonlocal paragraph, headings, list_items, table_blocks
        if not current_lines:
            return
        paragraph += 1
        _append_block(
            parts,
            blocks,
            "\n".join(current_lines).replace("\x00", ""),
            page=1,
            paragraph=paragraph,
            kind=current_kind or "paragraph",
        )
        if current_kind == "heading":
            headings += 1
        elif current_kind == "list":
            list_items += len(current_lines)
        elif current_kind == "table":
            table_blocks += 1
        current_lines.clear()

    for line in text.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        if in_code_fence:
            current_lines.append(line)
            if line.strip().startswith(("```", "~~~")):
                flush()
                current_kind = ""
                in_code_fence = False
            continue
        kind = _text_line_kind(line)
        if kind == "blank":
            flush()
            current_kind = ""
            continue
        if kind == "code_fence":
            flush()
            current_kind = kind
            current_lines.append(line)
            in_code_fence = True
            continue
        if current_kind and (
            kind != current_kind
            or kind in {"heading", "list", "code_fence"}
        ):
            flush()
        current_kind = kind
        current_lines.append(line)
    flush()
    document_text = "".join(parts)
    return ParsedDocument(
        text=document_text,
        media_type=(
            "text/markdown" if suffix.casefold() == ".md" else "text/plain"
        ),
        page_count=1,
        blocks=blocks,
        metadata={
            "parser": "markdown-aware-text" if suffix.casefold() == ".md" else "plain-text",
            "paragraph_count": len(blocks),
            "heading_count": headings,
            "list_item_count": list_items,
            "table_block_count": table_blocks,
            "character_count": len(document_text),
        },
    )


def _parse_docx(content: bytes) -> ParsedDocument:
    try:
        from docx import Document
        from docx.oxml.ns import qn
        from docx.table import Table

        document = Document(io.BytesIO(content))
    except Exception as error:
        raise ReportParseError(
            "DOCX_PARSE_FAILED",
            f"DOCX 无法解析，文件可能已损坏或加密：{type(error).__name__}",
        ) from error

    parts: list[str] = []
    blocks: list[TextBlock] = []
    paragraph = 0
    table_count = 0
    source_regions: dict[str, int] = {}
    table_locations: list[dict[str, Any]] = []

    def paragraph_text(paragraph_element: Any, text_container: Any) -> str:
        values = [
            str(node.text or "")
            for node in paragraph_element.iter(qn("w:t"))
            if str(node.text or "").strip()
        ]
        if values:
            return " ".join("".join(values).split())
        return " ".join(text_container.text.split())

    def append_value(
        value: str,
        *,
        kind: str,
        region: str,
    ) -> None:
        nonlocal paragraph
        normalized = " ".join(str(value or "").split())
        if not normalized:
            return
        paragraph += 1
        _append_block(
            parts,
            blocks,
            normalized,
            page=1,
            paragraph=paragraph,
            kind=kind,
        )
        source_regions[region] = source_regions.get(region, 0) + 1

    def append_table(table: Any, *, region: str) -> None:
        nonlocal paragraph, table_count
        paragraph += 1
        seen_cells: set[Any] = set()
        rows: list[list[str]] = []
        cell_coordinates: list[list[int]] = []
        for row_index, row in enumerate(table.rows):
            values: list[str] = []
            for column_index, cell in enumerate(row.cells):
                marker = cell._tc
                if marker in seen_cells:
                    values.append("")
                    continue
                seen_cells.add(marker)
                value = " ".join(cell.text.split())
                values.append(value)
                if value:
                    cell_coordinates.append([row_index, column_index])
            if any(values):
                rows.append(values)
        if len(rows) < 2:
            return
        table_count += 1
        _append_block(
            parts,
            blocks,
            table_to_markdown(rows),
            page=1,
            paragraph=paragraph,
            kind="table",
        )
        source_regions[region] = source_regions.get(region, 0) + 1
        table_locations.append(
            {
                "paragraph": paragraph,
                "region": region,
                "rows": len(rows),
                "columns": max((len(row) for row in rows), default=0),
                "non_empty_cells": cell_coordinates,
            }
        )

    for child in document.element.body.iterchildren():
        if child.tag.endswith("}p"):
            text_nodes = list(child.iter(qn("w:t")))
            value = " ".join(
                "".join(str(node.text or "") for node in text_nodes).split()
            )
            append_value(value, kind="paragraph", region="body")
            continue
        if not child.tag.endswith("}tbl"):
            continue
        append_table(Table(child, document), region="body")

    seen_parts: set[str] = set()
    for section in document.sections:
        for region, container in (
            ("header", section.header),
            ("footer", section.footer),
        ):
            partname = str(getattr(container.part, "partname", ""))
            if partname and partname in seen_parts:
                continue
            if partname:
                seen_parts.add(partname)
            for item in container.paragraphs:
                append_value(
                    paragraph_text(item._p, item),
                    kind=region,
                    region=region,
                )
            for table in container.tables:
                append_table(table, region=region)

    try:
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            for archive_name, region in (
                ("word/footnotes.xml", "footnote"),
                ("word/endnotes.xml", "endnote"),
            ):
                if archive_name not in archive.namelist():
                    continue
                root = ElementTree.fromstring(archive.read(archive_name))
                namespace = (
                    root.tag.partition("}")[0].lstrip("{")
                    if root.tag.startswith("{")
                    else ""
                )
                note_name = "endnote" if region == "endnote" else "footnote"
                note_tag = (
                    f"{{{namespace}}}{note_name}" if namespace else note_name
                )
                type_attr = f"{{{namespace}}}type" if namespace else "type"
                for note in root.iter(note_tag):
                    if "separator" in str(note.attrib.get(type_attr) or "").casefold():
                        continue
                    note_values: list[str] = []
                    for child in note:
                        if not child.tag.endswith("}p"):
                            continue
                        value = " ".join(
                            "".join(
                                str(node.text or "")
                                for node in child.iter(
                                    f"{{{namespace}}}t" if namespace else "t"
                                )
                            ).split()
                        )
                        if value:
                            note_values.append(value)
                    append_value(
                        " ".join(note_values),
                        kind=region,
                        region=region,
                    )
    except Exception as error:  # noqa: BLE001
        note_warnings = [
            {
                "code": "docx_note_region_warning",
                "message": (
                    "DOCX 脚注或尾注区域读取失败，正文内容仍已保留："
                    f"{type(error).__name__}"
                ),
            }
        ]
    else:
        note_warnings = []
    text = "".join(parts)
    warnings = list(note_warnings)
    if not text:
        warnings.append(
            {
                "code": "document_empty",
                "message": "DOCX 未提取到正文、表格、页眉页脚或注释。",
            }
        )
    return ParsedDocument(
        text=text,
        media_type=(
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
        ),
        page_count=1,
        blocks=blocks,
        metadata={
            "parser": "python-docx+ooxml",
            "paragraph_count": paragraph,
            "table_count": table_count,
            "table_locations": table_locations,
            "source_regions": source_regions,
            "character_count": len(text),
        },
        warnings=warnings,
    )


def _parse_pdf(content: bytes) -> ParsedDocument:
    try:
        from pypdf import PdfReader

        reader = PdfReader(io.BytesIO(content))
        if reader.is_encrypted:
            try:
                if reader.decrypt("") == 0:
                    raise ReportParseError(
                        "PDF_ENCRYPTED",
                        "PDF 已加密，无法读取正文。",
                    )
            except ReportParseError:
                raise
            except Exception as error:
                raise ReportParseError(
                    "PDF_ENCRYPTED",
                    "PDF 已加密，无法读取正文。",
                ) from error
        pages = list(reader.pages)
    except ReportParseError:
        raise
    except Exception as error:
        raise ReportParseError(
            "PDF_PARSE_FAILED",
            f"PDF 无法解析，文件可能已损坏：{type(error).__name__}",
        ) from error

    parts: list[str] = []
    blocks: list[TextBlock] = []
    paragraph = 0
    pages_with_content: set[int] = set()
    ocr_pending_pages: list[int] = []
    ocr_metadata: dict[str, Any] = {}
    tables_by_page: dict[int, list[dict[str, Any]]] = {}
    appended_table_count = 0
    skipped_redundant_tables = 0
    page_diagnostics: list[dict[str, Any]] = []
    table_diagnostics: list[dict[str, Any]] = []
    table_warning = ""
    warnings: list[dict[str, Any]] = []
    processing_deadline = time.monotonic() + max(
        1.0,
        MAX_DOCUMENT_PROCESSING_SECONDS,
    )
    try:
        extracted_tables, _failed_pages, table_warnings = _pdf_tables(
            content,
            page_limit=min(len(pages), max(1, MAX_DOCUMENT_PAGES)),
            deadline=processing_deadline,
        )
        for table in extracted_tables:
            tables_by_page.setdefault(int(table["page"]), []).append(table)
        table_warning = "；".join(
            str(item) for item in table_warnings if str(item).strip()
        )
    except Exception as error:
        table_warning = (
            f"PDF 表格结构识别失败，已保留文本层内容：{type(error).__name__}"
        )
    page_limit = min(len(pages), max(1, MAX_DOCUMENT_PAGES))
    processed_pages = pages[:page_limit]
    for page_number, page in enumerate(processed_pages, start=1):
        try:
            page_text = (page.extract_text() or "").replace("\x00", "")
        except Exception:
            page_text = ""
        native_character_count = len(re.sub(r"\s+", "", page_text))
        if native_character_count:
            pages_with_content.add(page_number)
        if native_character_count < max(0, PDF_OCR_MIN_TEXT_CHARS):
            ocr_pending_pages.append(page_number)
        page_diagnostics.append(
            {
                "page": page_number,
                "native_text_chars": native_character_count,
                "native_text_used": bool(native_character_count),
                "ocr_requested": (
                    native_character_count < max(0, PDF_OCR_MIN_TEXT_CHARS)
                ),
                "table_count": len(tables_by_page.get(page_number, [])),
                "ocr_status": "pending"
                if native_character_count < max(0, PDF_OCR_MIN_TEXT_CHARS)
                else "not_needed",
            }
        )
        for raw in re.split(
            r"\n\s*\n|\n(?=\s*(?:第[一二三四五六七八九十0-9]+[章节部分]))", page_text
        ):
            paragraph += 1
            _append_block(
                parts,
                blocks,
                raw,
                page=page_number,
                paragraph=paragraph,
            )
        for table in tables_by_page.get(page_number, []):
            if _table_is_redundant(page_text, table["rows"]):
                skipped_redundant_tables += 1
                table_diagnostics.append(
                    {
                        "page": page_number,
                        "status": "skipped",
                        "reason": "疑似整页正文被拆分为表格",
                        "rows": len(table["rows"]),
                    }
                )
                continue
            paragraph += 1
            _append_block(
                parts,
                blocks,
                table_to_markdown(table["rows"]),
                page=page_number,
                paragraph=paragraph,
                kind="table",
            )
            appended_table_count += 1
            table_diagnostics.append(
                {
                    "page": page_number,
                    "status": "appended",
                    "reason": "",
                    "rows": len(table["rows"]),
                }
            )
    if ocr_pending_pages:
        try:
            ocr_result = ocr_pdf_pages(
                content,
                ocr_pending_pages,
                deadline=processing_deadline,
            )
            ocr_metadata = ocr_result.metadata
            ocr_warnings = list(ocr_result.warnings)
            ocr_line_evidence: dict[str, list[dict[str, Any]]] = {}
            ocr_line_truncated_pages: list[int] = []
            for page_number, lines in sorted(
                (ocr_result.lines_by_page or {}).items()
            ):
                selected_lines = lines[:500]
                ocr_line_evidence[str(page_number)] = [
                    {
                        "text": str(line.get("text") or ""),
                        "x": line.get("x"),
                        "y": line.get("y"),
                        "width": line.get("width"),
                        "height": line.get("height"),
                        "score": line.get("score"),
                        "source": line.get("source"),
                    }
                    for line in selected_lines
                ]
                if len(lines) > len(selected_lines):
                    ocr_line_truncated_pages.append(page_number)
            ocr_metadata["line_evidence"] = ocr_line_evidence
            ocr_metadata["line_evidence_truncated_pages"] = (
                ocr_line_truncated_pages
            )
            for page_number, ocr_text in sorted(ocr_result.text_by_page.items()):
                normalized_ocr_text, normalization_changes = normalize_ocr_text(
                    ocr_text
                )
                if normalization_changes:
                    normalizations = list(ocr_metadata.get("normalizations") or [])
                    normalizations.extend(normalization_changes)
                    ocr_metadata["normalizations"] = normalizations
                pages_with_content.add(page_number)
                paragraph += 1
                _append_block(
                    parts,
                    blocks,
                    normalized_ocr_text,
                    page=page_number,
                    paragraph=paragraph,
                    kind="ocr",
                )
            if text_by_page := ocr_result.text_by_page:
                warnings.append(
                    {
                        "code": "pdf_ocr_review_required",
                        "message": (
                            f"PDF 有 {len(text_by_page)} 页使用 OCR，"
                            "识别文字可能存在误差，相关实体、关系和事件必须人工复核。"
                        ),
                    }
                )
            if not ocr_metadata.get("recognized_pages") and not ocr_warnings:
                ocr_warnings.append("PDF OCR 未识别出可用文本。")
            for diagnostic in page_diagnostics:
                if diagnostic["ocr_requested"]:
                    diagnostic["ocr_status"] = (
                        "recognized"
                        if diagnostic["page"] in ocr_metadata.get(
                            "recognized_pages", []
                        )
                        else "no_text"
                    )
        # OCR failures are reported as warnings and do not hide table/text data.
        except Exception as error:  # noqa: BLE001
            ocr_warnings = [
                (f"PDF 无文本层页面 OCR 失败：{type(error).__name__}: {error}")
            ]
            for diagnostic in page_diagnostics:
                if diagnostic["ocr_requested"]:
                    diagnostic["ocr_status"] = "failed"
        warnings.extend({"code": "pdf_ocr", "message": item} for item in ocr_warnings)
    text = "".join(parts)
    if not pages_with_content:
        warnings.append(
            {
                "code": "ocr_required",
                "message": (
                    "PDF 文本层字符过少或为空，OCR 也未返回可用文字。"
                ),
            }
        )
    if table_warning:
        warnings.append({"code": "pdf_table_warning", "message": table_warning})
    if skipped_redundant_tables:
        warnings.append(
            {
                "code": "pdf_table_redundant",
                "message": (
                    "PDF 表格识别疑似把整页正文拆成表格，"
                    f"已跳过 {skipped_redundant_tables} 个重复表格表示。"
                ),
            }
        )
    if len(pages) > page_limit:
        warnings.append(
            {
                "code": "pdf_page_limit",
                "message": (
                    f"PDF 共 {len(pages)} 页，正文仅处理前 {page_limit} 页；"
                    "可通过 MAX_DOCUMENT_PAGES 调整上限。"
                ),
            }
        )
    remaining_ocr_pages = max(
        0,
        len(ocr_pending_pages)
        - len(ocr_metadata.get("processed_pages", [])),
    )
    if remaining_ocr_pages:
        warnings.append(
            {
                "code": "pdf_ocr_incomplete",
                "message": (
                    f"PDF OCR 仍有 {remaining_ocr_pages} 个低文本页未处理，"
                    "当前结果是部分结果。"
                ),
            }
        )
    ocr_engines = sorted(
        {
            str(engine)
            for engine in ocr_metadata.get("engines", [])
            if str(engine).strip()
        }
    )
    return ParsedDocument(
        text=text,
        media_type="application/pdf",
        page_count=len(pages),
        blocks=blocks,
        metadata={
            "parser": (
                "pypdf+" + "+".join(ocr_engines) + "-ocr"
                if ocr_metadata.get("recognized_pages")
                else "pypdf"
            ),
            "page_count": len(pages),
            "processed_page_count": page_limit,
            "pages_with_text": len(pages_with_content),
            "pdf_ocr_min_text_chars": max(0, PDF_OCR_MIN_TEXT_CHARS),
            "page_diagnostics": page_diagnostics,
            "remaining_page_count": max(0, len(pages) - page_limit),
            "remaining_ocr_page_count": remaining_ocr_pages,
            "table_count": appended_table_count,
            "skipped_redundant_tables": skipped_redundant_tables,
            "table_diagnostics": table_diagnostics,
            "character_count": len(text),
            "ocr_required": not pages_with_content,
            "ocr_used": bool(ocr_metadata.get("recognized_pages")),
            "ocr": ocr_metadata,
        },
        warnings=warnings,
    )


def parse_report_file(
    filename: str,
    content: bytes,
    *,
    adapter_rule: CompiledAdapterRule | None = None,
) -> ParsedDocument:
    if not content:
        raise ReportParseError("EMPTY_FILE", "报文文件为空。")
    suffix = Path(filename).suffix.lower()
    if suffix not in SUPPORTED_SUFFIXES:
        raise ReportParseError(
            "UNSUPPORTED_REPORT_TYPE",
            "仅支持 TXT、MD、DOCX、PDF、CSV、Excel、ZIP 和带标注图片。",
        )
    if suffix in {
        ".csv",
        ".xlsx",
        ".xlsm",
        ".zip",
        ".jpg",
        ".jpeg",
        ".png",
        ".webp",
        ".bmp",
        ".tif",
        ".tiff",
    }:
        try:
            from .deterministic import (
                IMAGE_SUFFIXES,
                parse_annotated_image,
                parse_homogeneous_report_zip,
                parse_shooting_bulletin_csv,
                parse_shooting_bulletin_xlsx,
            )
            from .spreadsheet_adapter import (
                parse_spreadsheet_table_csv,
                parse_spreadsheet_table_xlsx,
            )

            if suffix == ".csv":
                if adapter_rule is not None and adapter_rule.adapter == "spreadsheet_table":
                    deterministic = parse_spreadsheet_table_csv(
                        filename,
                        content,
                        adapter_rule=adapter_rule,
                    )
                elif adapter_rule is not None and adapter_rule.adapter != "shooting_bulletin":
                    raise ReportParseError(
                        "RULE_ADAPTER_MISMATCH",
                        "所选适配器规则不适用于当前 CSV 文件。",
                    )
                else:
                    deterministic = parse_shooting_bulletin_csv(
                        filename,
                        content,
                        adapter_rule=adapter_rule,
                    )
            elif suffix in {".xlsx", ".xlsm"}:
                if adapter_rule is not None and adapter_rule.adapter == "spreadsheet_table":
                    deterministic = parse_spreadsheet_table_xlsx(
                        filename,
                        content,
                        adapter_rule=adapter_rule,
                    )
                elif adapter_rule is not None and adapter_rule.adapter != "shooting_bulletin":
                    raise ReportParseError(
                        "RULE_ADAPTER_MISMATCH",
                        "所选适配器规则不适用于当前 Excel 文件。",
                    )
                else:
                    deterministic = parse_shooting_bulletin_xlsx(
                        filename,
                        content,
                        adapter_rule=adapter_rule,
                    )
            elif suffix == ".zip":
                deterministic = parse_homogeneous_report_zip(
                    filename,
                    content,
                    adapter_rule=adapter_rule,
                )
            elif suffix in IMAGE_SUFFIXES:
                if adapter_rule is not None and adapter_rule.adapter != "annotated_image":
                    raise ReportParseError(
                        "RULE_ADAPTER_MISMATCH",
                        "所选适配器规则不适用于带标注图片报文。",
                    )
                deterministic = parse_annotated_image(
                    filename,
                    content,
                    adapter_rule=adapter_rule,
                )
            else:
                raise ReportParseError(
                    "UNSUPPORTED_REPORT_TYPE",
                    "不支持的确定性输入类型。",
                )
            return ParsedDocument(
                text=deterministic.text,
                media_type=deterministic.media_type,
                page_count=deterministic.page_count,
                blocks=deterministic.blocks,
                metadata=deterministic.metadata,
                warnings=deterministic.warnings,
                deterministic_records=deterministic.records,
            )
        except ReportParseError:
            raise
        except Exception as error:
            raise ReportParseError(
                "DETERMINISTIC_PARSE_FAILED",
                f"确定性解析失败：{type(error).__name__}: {error}",
            ) from error
    if adapter_rule is not None:
        raise ReportParseError(
            "RULE_ADAPTER_MISMATCH",
            "适配器规则只适用于射击公告 CSV/Excel 或带标注图片报文。",
        )
    if suffix == ".pdf" or content.startswith(b"%PDF"):
        parsed = _parse_pdf(content)
    elif suffix == ".docx":
        parsed = _parse_docx(content)
    else:
        parsed = _parse_text(content, suffix=suffix)
    if parsed.page_count <= 0:
        raise ReportParseError("PAGE_COUNT_INVALID", "报文页数无效。")
    return parsed


def report_parser_cache_key(
    *,
    filename: str,
    file_fingerprint: str,
    parser_version: str,
    adapter_rule_checksum: str = "",
) -> tuple[str, ...]:
    """Include every parser/OCR setting that changes the resulting text."""

    return (
        "document",
        filename,
        file_fingerprint,
        parser_version,
        str(max(1, MAX_DOCUMENT_PAGES)),
        str(max(1, MAX_DOCUMENT_OCR_PAGES)),
        str(max(1, PDF_OCR_DPI)),
        PDF_OCR_LANGUAGE,
        str(max(0, PDF_OCR_MIN_TEXT_CHARS)),
        "rapidocr=1" if RAPID_OCR_ENABLED else "rapidocr=0",
        f"{max(0.0, min(1.0, RAPID_OCR_TEXT_SCORE)):.3f}",
        str(max(640, RAPID_OCR_MAX_SIDE_LEN)),
        str(max(1, RAPID_OCR_INTRA_OP_THREADS)),
        str(max(1, RAPID_OCR_INTER_OP_THREADS)),
        f"{max(1.0, MAX_DOCUMENT_PROCESSING_SECONDS):.3f}",
        adapter_rule_checksum,
    )


def _overlap_page(
    blocks: list[TextBlock],
    text: str,
    start: int,
    end: int,
) -> tuple[int | None, int | None]:
    pages = [block.page for block in blocks if block.end > start and block.start < end]
    if not pages:
        return None, None
    return min(pages), max(pages)


def _candidate_title(text: str) -> str:
    first = next(
        (line.strip("# ").strip() for line in text.splitlines() if line.strip()), ""
    )
    return first[:MAX_PARAGRAPH_TITLE_CHARS]


def segment_document(
    parsed: ParsedDocument,
    *,
    max_chars: int = 1800,
    overlap_chars: int = 180,
    max_chunks: int = MAX_REPORT_CHUNKS,
) -> list[ReportChunkData]:
    if max_chars < 200:
        raise ValueError("max_chars must be at least 200")
    overlap_chars = min(max(0, overlap_chars), max_chars // 2)
    text = parsed.text
    if not text.strip():
        return []

    chunks: list[ReportChunkData] = []
    max_chunks = max(1, min(10_000, max_chunks))
    blocks = parsed.blocks
    index = 0
    cursor = blocks[0].start if blocks else 0
    while cursor < len(text) and index < max_chunks:
        hard_end = min(len(text), cursor + max_chars)
        if hard_end < len(text):
            best = max(
                text.rfind("\n\n", cursor + max_chars // 2, hard_end),
                text.rfind("。", cursor + max_chars // 2, hard_end),
                text.rfind("；", cursor + max_chars // 2, hard_end),
            )
            if best >= cursor:
                hard_end = best + 1
        raw = text[cursor:hard_end]
        if raw.strip():
            local_start = len(raw) - len(raw.lstrip())
            local_end = len(raw.rstrip())
            start = cursor + local_start
            end = cursor + local_end
            selected_blocks = [
                block for block in blocks if block.end > start and block.start < end
            ]
            page_start, page_end = _overlap_page(blocks, text, start, end)
            paragraph_start = min(
                (block.paragraph for block in selected_blocks),
                default=None,
            )
            paragraph_end = max(
                (block.paragraph for block in selected_blocks),
                default=None,
            )
            chunk_text = text[start:end]
            chunks.append(
                ReportChunkData(
                    chunk_index=index,
                    page_start=page_start,
                    page_end=page_end,
                    paragraph_start=paragraph_start,
                    paragraph_end=paragraph_end,
                    char_start=start,
                    char_end=end,
                    text=chunk_text,
                    text_hash=sha256(chunk_text.encode("utf-8")).hexdigest(),
                    metadata={
                        "has_table": any(
                            block.kind == "table" for block in selected_blocks
                        ),
                        "overlap_chars": overlap_chars if index else 0,
                        "title_candidate": _candidate_title(chunk_text),
                    },
                )
            )
            index += 1
        if hard_end >= len(text):
            cursor = hard_end
            break
        cursor = max(cursor + 1, hard_end - overlap_chars)
    if cursor < len(text) and chunks:
        chunks[-1].metadata["document_truncated"] = True
        chunks[-1].metadata["max_chunks"] = max_chunks
    return chunks
