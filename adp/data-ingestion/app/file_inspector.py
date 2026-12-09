from __future__ import annotations

import csv
import io
import mimetypes
from pathlib import Path
from typing import Any, Callable

from .document_extraction import extract_document_content
from .config import MAX_TABULAR_ROWS
from .media_inspection import image_metadata, video_metadata
from .tabular_plan import (
    SheetParsePlan,
    parse_tabular_rows,
)

READ_ONLY_EXCEL_THRESHOLD_BYTES = 8 * 1024 * 1024


def _check_tabular_row_limit(count: int) -> None:
    if count > MAX_TABULAR_ROWS:
        raise ValueError(
            f"表格数据超过 {MAX_TABULAR_ROWS} 行限制，请拆分文件后分批入库"
        )


PIPELINE_BY_TYPE = {
    "csv": "tabular_standard",
    "excel": "tabular_standard",
    "txt": "report_graph_standard",
    "pdf": "document_standard",
    "document": "document_standard",
    "image": "media_standard",
    "video": "media_standard",
}


def detect_file_type(filename: str, content: bytes) -> tuple[str, str]:
    suffix = Path(filename).suffix.lower()
    guessed_type, _ = mimetypes.guess_type(filename)
    media_type = guessed_type or "application/octet-stream"
    if suffix == ".csv":
        return "csv", "text/csv"
    if suffix in {".txt", ".md"}:
        return "txt", "text/plain" if suffix == ".txt" else "text/markdown"
    if suffix == ".xls":
        raise ValueError("暂不支持旧版 .xls Excel，请另存为 .xlsx 或 .xlsm 后再导入")
    if suffix in {".xlsx", ".xlsm"}:
        return "excel", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    if suffix == ".pdf":
        return "pdf", "application/pdf"
    if suffix == ".doc":
        raise ValueError("暂不支持旧版 .doc Word，请另存为 .docx 后再导入")
    if suffix == ".docx":
        return "document", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
    if media_type.startswith("image/"):
        return "image", media_type
    if media_type.startswith("video/"):
        return "video", media_type
    if content.startswith(b"%PDF"):
        return "pdf", "application/pdf"
    return "unknown", media_type


def decode_text(content: bytes) -> str:
    for encoding in ("utf-8-sig", "utf-8", "gb18030", "big5"):
        try:
            return content.decode(encoding)
        except UnicodeDecodeError:
            continue
    return content.decode("utf-8", errors="replace")


def _sheet_plans(
    values: dict[str, dict[str, Any]] | list[dict[str, Any]] | None,
) -> dict[str, SheetParsePlan]:
    if values is None:
        return {}
    if isinstance(values, dict):
        entries = values.items()
    elif isinstance(values, list):
        entries = ((str(item.get("sheet_name") or ""), item) for item in values if isinstance(item, dict))
    else:
        raise ValueError("sheet_plans 必须是对象或数组")
    plans: dict[str, SheetParsePlan] = {}
    for name, value in entries:
        sheet_name = str(name or "").strip()
        plans[sheet_name] = SheetParsePlan.from_value(
            value if isinstance(value, dict) else None,
            sheet_name=sheet_name,
        )
    return plans


def _parse_csv(
    content: bytes,
    plan: SheetParsePlan | dict[str, Any] | None = None,
) -> dict[str, Any]:
    reader = csv.reader(io.StringIO(decode_text(content)))
    physical_rows = []
    for row_number, values in enumerate(reader, start=1):
        if any(value.strip() for value in values):
            physical_rows.append((row_number, list(values)))
            _check_tabular_row_limit(len(physical_rows))
    parsed = parse_tabular_rows(physical_rows, plan)
    warnings = list(parsed["warnings"])
    parsed_rows = parsed["rows"]
    return {
        **parsed,
        "preview_rows": parsed_rows[:20],
        "metadata": {
            "row_count": len(parsed_rows),
            "column_count": len(parsed["columns"]),
            "header_mode": parsed["header_mode"],
            "header_row": parsed["header_row"],
            "data_start_row": parsed["data_start_row"],
            "sheet_title": parsed["sheet_title"],
            "preamble_text": parsed["preamble_text"],
            "recommended_header_row": parsed["recommended_header_row"],
            "header_confidence": parsed["header_confidence"],
            "header_candidates": parsed["header_candidates"],
            "requires_header_confirmation": parsed[
                "requires_header_confirmation"
            ],
            "parse_plan": parsed["parse_plan"],
        },
        "warnings": warnings,
    }


def read_csv_rows(
    content: bytes,
    *,
    plan: SheetParsePlan | dict[str, Any] | None = None,
) -> tuple[list[str], list[dict[str, Any]]]:
    parsed = _parse_csv(content, plan)
    return parsed["columns"], parsed["rows"]


def inspect_csv(
    content: bytes,
    *,
    plan: SheetParsePlan | dict[str, Any] | None = None,
) -> dict[str, Any]:
    parsed = _parse_csv(content, plan)
    return {
        "preview_type": "table",
        "columns": parsed["columns"],
        "rows": parsed["preview_rows"],
        "metadata": parsed["metadata"],
        "warnings": parsed["warnings"],
        **{
            key: parsed[key]
            for key in (
                "header_mode",
                "header_row",
                "data_start_row",
                "sheet_title",
                "preamble_text",
                "header_candidates",
                "recommended_header_row",
                "header_confidence",
                "requires_header_confirmation",
                "parse_plan",
            )
        },
    }


def inspect_excel(
    content: bytes,
    *,
    sheet_plans: dict[str, dict[str, Any]] | list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    from openpyxl import load_workbook

    plans = _sheet_plans(sheet_plans)
    read_only = len(content) >= READ_ONLY_EXCEL_THRESHOLD_BYTES
    workbook = load_workbook(io.BytesIO(content), read_only=read_only, data_only=True)
    active_sheet_name = workbook.active.title
    sheet_previews: list[dict[str, Any]] = []
    total_rows = 0
    for sheet_index, worksheet in enumerate(workbook.worksheets):
        physical_rows = []
        for row_number, values in enumerate(
            worksheet.iter_rows(values_only=True),
            start=1,
        ):
            if any(
                value is not None and str(value).strip()
                for value in values
            ):
                physical_rows.append((row_number, list(values)))
                _check_tabular_row_limit(len(physical_rows))
        parsed = parse_tabular_rows(
            physical_rows,
            plans.get(worksheet.title),
            sheet_name=worksheet.title,
            merged_ranges=(
                [
                    {
                        "min_row": item.min_row,
                        "max_row": item.max_row,
                        "min_col": item.min_col,
                        "max_col": item.max_col,
                    }
                    for item in worksheet.merged_cells.ranges
                ]
                if hasattr(worksheet, "merged_cells")
                else []
            ),
        )
        columns = parsed["columns"]
        raw_rows = parsed["rows"][:20]
        row_count = len(parsed["rows"])
        sheet_warnings = list(parsed["warnings"])
        if not columns:
            sheet_warnings.append("工作表为空或未检测到表头。")
        if worksheet.sheet_state != "visible":
            sheet_warnings.append("该工作表在 Excel 中被隐藏；默认不参与入库，可手动勾选。")
        if row_count > 100_000:
            sheet_warnings.append("工作表记录较多，正式入库将按批次处理。")
        metadata = {
            "sheet_index": sheet_index,
            "row_count": row_count,
            "column_count": len(columns),
            "header_mode": parsed["header_mode"],
            "header_row": parsed["header_row"],
            "data_start_row": parsed["data_start_row"],
            "sheet_title": parsed["sheet_title"],
            "preamble_text": parsed["preamble_text"],
            "recommended_header_row": parsed["recommended_header_row"],
            "header_confidence": parsed["header_confidence"],
            "header_candidates": parsed["header_candidates"],
            "merged_cell_count": len(parsed["merged_cells"]),
            "requires_header_confirmation": parsed[
                "requires_header_confirmation"
            ],
            "parse_plan": parsed["parse_plan"],
        }
        sheet_previews.append(
            {
                "name": worksheet.title,
                "index": sheet_index,
                "state": worksheet.sheet_state,
                "is_active": worksheet.title == active_sheet_name,
                "columns": columns,
                "rows": raw_rows,
                "metadata": metadata,
                "warnings": sheet_warnings,
                "header_mode": parsed["header_mode"],
                "header_row": parsed["header_row"],
                "data_start_row": parsed["data_start_row"],
                "sheet_title": parsed["sheet_title"],
                "preamble_text": parsed["preamble_text"],
                "header_candidates": parsed["header_candidates"],
                "recommended_header_row": parsed["recommended_header_row"],
                "header_confidence": parsed["header_confidence"],
                "requires_header_confirmation": parsed[
                    "requires_header_confirmation"
                ],
                "parse_plan": parsed["parse_plan"],
            }
        )
        total_rows += row_count

    workbook.close()
    active_preview = next(
        (sheet for sheet in sheet_previews if sheet["is_active"]),
        sheet_previews[0],
    )
    metadata = {
        "sheet_name": active_preview["name"],
        "sheet_count": len(sheet_previews),
        "sheet_names": [sheet["name"] for sheet in sheet_previews],
        "active_sheet": active_preview["name"],
        "total_row_count": total_rows,
    }
    warnings = list(active_preview["warnings"])
    if len(sheet_previews) > 1:
        warnings.append("文件包含多个工作表；全部工作表可预览，入库时按勾选的工作表拆分。")
    return {
        "preview_type": "table",
        "columns": active_preview["columns"],
        "rows": active_preview["rows"],
        "metadata": metadata,
        "warnings": warnings,
        "sheets": sheet_previews,
        "header_mode": active_preview["header_mode"],
        "header_row": active_preview["header_row"],
        "data_start_row": active_preview["data_start_row"],
        "sheet_title": active_preview["sheet_title"],
        "preamble_text": active_preview["preamble_text"],
        "header_candidates": active_preview["header_candidates"],
        "recommended_header_row": active_preview["recommended_header_row"],
        "header_confidence": active_preview["header_confidence"],
        "requires_header_confirmation": active_preview[
            "requires_header_confirmation"
        ],
        "parse_plan": active_preview["parse_plan"],
    }


def inspect_pdf(
    content: bytes,
    *,
    cancel_check: Callable[[], None] | None = None,
) -> dict[str, Any]:
    extracted = extract_document_content(
        "pdf",
        content,
        cancel_check=cancel_check,
    )
    text = extracted.text
    excerpt = " ".join(text.split())[:1200]
    warnings = list(extracted.metadata.get("warnings") or extracted.warnings)
    return {
        "preview_type": "document",
        "columns": [],
        "rows": [],
        "metadata": {
            **extracted.metadata,
            "excerpt": excerpt,
        },
        "warnings": warnings,
    }


def inspect_docx(
    content: bytes,
    *,
    cancel_check: Callable[[], None] | None = None,
) -> dict[str, Any]:
    extracted = extract_document_content(
        "document",
        content,
        cancel_check=cancel_check,
    )
    text = extracted.text
    warnings = list(extracted.metadata.get("warnings") or extracted.warnings)
    return {
        "preview_type": "document",
        "columns": [],
        "rows": [],
        "metadata": {
            **extracted.metadata,
            "excerpt": text[:1200],
        },
        "warnings": warnings,
    }


def inspect_image(content: bytes) -> dict[str, Any]:
    metadata = image_metadata(content)
    return {
        "preview_type": "media",
        "columns": [],
        "rows": [],
        "metadata": metadata,
        "warnings": list(metadata.get("warnings") or []),
    }


def inspect_video(content: bytes) -> dict[str, Any]:
    metadata = video_metadata(content)
    return {
        "preview_type": "media",
        "columns": [],
        "rows": [],
        "metadata": metadata,
        "warnings": list(metadata.get("warnings") or []),
    }


def inspect_text(content: bytes) -> dict[str, Any]:
    text = decode_text(content)
    excerpt = text[:1200]
    warnings = [] if text.strip() else ["文本报文为空。"]
    return {
        "preview_type": "document",
        "columns": [],
        "rows": [],
        "metadata": {
            "character_count": len(text),
            "line_count": len(text.splitlines()),
            "excerpt": excerpt,
        },
        "warnings": warnings,
    }


def inspect_file(
    filename: str,
    content: bytes,
    *,
    sheet_plans: dict[str, dict[str, Any]] | list[dict[str, Any]] | None = None,
    cancel_check: Callable[[], None] | None = None,
) -> dict[str, Any]:
    file_type, media_type = detect_file_type(filename, content)
    if file_type == "csv":
        csv_plan = next(iter(_sheet_plans(sheet_plans).values()), None)
        result = inspect_csv(content, plan=csv_plan)
    elif file_type == "excel":
        result = inspect_excel(content, sheet_plans=sheet_plans)
    elif file_type == "pdf":
        result = inspect_pdf(content, cancel_check=cancel_check)
    elif file_type == "document":
        result = inspect_docx(content, cancel_check=cancel_check)
    elif file_type == "txt":
        result = inspect_text(content)
    elif file_type == "image":
        result = inspect_image(content)
    elif file_type == "video":
        result = inspect_video(content)
    else:
        result = {
            "preview_type": "unknown",
            "columns": [],
            "rows": [],
            "metadata": {},
            "warnings": ["暂未识别该文件类型，将保留原始文件后进入扩展处理流程。"],
        }
    return {
        "filename": filename,
        "file_type": file_type,
        "media_type": media_type,
        "size": len(content),
        "recommended_pipeline": PIPELINE_BY_TYPE.get(
            file_type,
            "document_standard",
        ),
        **result,
    }
