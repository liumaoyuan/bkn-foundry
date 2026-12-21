# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import io
import time
from typing import Any

from .cleaning import clean_extracted_text
from .config import (
    MAX_DOCUMENT_PROCESSING_SECONDS,
    MAX_DOCUMENT_TEXT_CHARS,
    PDF_OCR_LANGUAGE,
    PDF_OCR_MIN_TEXT_CHARS,
    RAPID_OCR_ENABLED,
    TEXT_PREVIEW_MAX_CHARS,
)
from .pdf_ocr import ocr_pdf_pages
from .ocr_preprocessing import (
    analyze_image_quality,
    choose_better_ocr_lines,
    extract_ocr_fields,
    line_confidence,
    preprocess_ocr_image,
    reconstruct_ocr_tables,
)
from .report_graph.image_ocr import rapidocr_lines
from .task_executors import ocr_call_slot


def _tesseract_lines(image: Any, language: str) -> tuple[list[dict[str, Any]], str]:
    import pytesseract
    from pytesseract import Output

    requested = [item.strip() for item in language.split("+") if item.strip()]
    available = set(pytesseract.get_languages(config=""))
    selected = [item for item in requested if item in available]
    if not selected:
        return [], ""
    with ocr_call_slot():
        data = pytesseract.image_to_data(
            image,
            lang="+".join(selected),
            output_type=Output.DICT,
            config="--oem 1 --psm 6",
        )
    grouped: dict[tuple[int, int, int], list[int]] = {}
    for index, raw_text in enumerate(data.get("text") or []):
        if not str(raw_text or "").strip():
            continue
        key = (
            int(data["block_num"][index]),
            int(data["par_num"][index]),
            int(data["line_num"][index]),
        )
        grouped.setdefault(key, []).append(index)
    lines: list[dict[str, Any]] = []
    for indexes in grouped.values():
        ordered = sorted(indexes, key=lambda index: int(data["left"][index]))
        left = min(int(data["left"][index]) for index in ordered)
        top = min(int(data["top"][index]) for index in ordered)
        right = max(
            int(data["left"][index]) + int(data["width"][index])
            for index in ordered
        )
        bottom = max(
            int(data["top"][index]) + int(data["height"][index])
            for index in ordered
        )
        scores = []
        for index in ordered:
            try:
                scores.append(float(data["conf"][index]) / 100)
            except (TypeError, ValueError):
                continue
        lines.append(
            {
                "text": " ".join(
                    str(data["text"][index] or "").strip()
                    for index in ordered
                ).strip(),
                "x": (left + right) / 2,
                "y": (top + bottom) / 2,
                "width": max(1, right - left),
                "height": max(1, bottom - top),
                "score": max(0.0, min(1.0, max(scores, default=0.6))),
                "source": "tesseract",
            }
        )
    return lines, "+".join(selected)


def _lines_confidence(lines: list[dict[str, Any]]) -> float | None:
    return line_confidence(lines)


def _bounded_blocks(lines: list[dict[str, Any]]) -> list[dict[str, Any]]:
    blocks = []
    for line in lines[:1000]:
        blocks.append(
            {
                "text": str(line.get("text") or "")[:2000],
                "x": round(float(line.get("x") or 0), 2),
                "y": round(float(line.get("y") or 0), 2),
                "width": round(float(line.get("width") or 0), 2),
                "height": round(float(line.get("height") or 0), 2),
                "confidence": round(float(line.get("score") or 0), 4),
                "engine": str(line.get("source") or ""),
            }
        )
    return blocks


def _page_payload(
    *,
    filename: str,
    file_type: str,
    media_type: str,
    size: int,
    sha256: str,
    source_uri: str,
    page_number: int,
    page_count: int,
    width: int,
    height: int,
    raw_text: str,
    lines: list[dict[str, Any]],
    engine: str,
    language: str,
    page_warnings: list[str],
    failed: bool = False,
    preprocessing: dict[str, Any] | None = None,
    coordinate_width: int = 0,
    coordinate_height: int = 0,
) -> dict[str, Any]:
    cleaned_text, text_stats = clean_extracted_text(
        raw_text,
        config={
            "normalize_dates": True,
            "deduplicate_paragraphs": False,
            "deduplicate_lines": False,
            "drop_noise_lines": True,
            "normalize_markdown_tables": True,
        },
    )
    table_layout = reconstruct_ocr_tables(
        lines,
        width=coordinate_width or width,
        height=coordinate_height or height,
    )
    ocr_fields = extract_ocr_fields(lines)
    confidence = _lines_confidence(lines)
    warnings = list(page_warnings)
    if failed:
        status = "failed"
    elif not cleaned_text.strip():
        status = "warning"
        warnings.append("OCR 未识别出有效文本。")
    elif confidence is not None and confidence < 0.6:
        status = "warning"
        warnings.append(f"OCR 平均置信度较低：{confidence:.2f}")
    else:
        status = "success"
    preprocessing_info = dict(preprocessing or {})
    quality_before = preprocessing_info.get("quality_before") or {}
    quality_after = preprocessing_info.get("quality_after") or {}
    image_issues = list(
        quality_before.get("issues")
        or quality_after.get("issues")
        or []
    )
    if (
        image_issues
        and (confidence is None or confidence < 0.85)
        and "图像质量提示：" not in " ".join(warnings)
    ):
        warnings.append(
            "图像质量提示："
            + "、".join(image_issues)
            + "，已进行预处理并建议复核关键字段。"
        )
    bounded_text = cleaned_text[:MAX_DOCUMENT_TEXT_CHARS]
    return {
        "record_type": "ocr_page",
        "source_file": filename,
        "sha256": sha256,
        "media_type": media_type,
        "page_number": page_number,
        "page_count": page_count,
        "width": width,
        "height": height,
        "recognized_text": bounded_text,
        "text_preview": cleaned_text[:TEXT_PREVIEW_MAX_CHARS],
        "text_length": len(cleaned_text),
        "text_truncated": len(cleaned_text) > MAX_DOCUMENT_TEXT_CHARS,
        "ocr_raw_text": raw_text[:TEXT_PREVIEW_MAX_CHARS],
        "ocr_engine": engine,
        "ocr_language": language,
        "ocr_confidence": confidence,
        "ocr_status": status,
        "ocr_warnings": warnings,
        "blocks": _bounded_blocks(lines),
        "fields": ocr_fields,
        "tables": table_layout["tables"],
        "table_markdown": table_layout["markdown"],
        "ocr_preprocessing": preprocessing_info,
        "source_uri": source_uri,
        "file_type": file_type,
        "file_size": size,
        "cleaning": text_stats,
    }


def ocr_image_content(
    *,
    filename: str,
    content: bytes,
    media_type: str,
    sha256: str,
    source_uri: str,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    from PIL import Image, ImageOps

    image = Image.open(io.BytesIO(content))
    image = ImageOps.exif_transpose(image)
    width, height = image.size
    lines: list[dict[str, Any]] = []
    engine = ""
    warnings: list[str] = []
    quality_before = analyze_image_quality(image)
    preprocessing: dict[str, Any] = {
        "applied": False,
        "steps": [],
        "quality_before": quality_before,
    }
    prepared_image = image
    coordinate_width, coordinate_height = width, height
    if RAPID_OCR_ENABLED:
        try:
            lines = rapidocr_lines(image.convert("RGB"))
            if lines:
                engine = "rapidocr"
        except Exception as error:
            warnings.append(f"RapidOCR 不可用，已尝试 Tesseract：{error}")
    initial_confidence = line_confidence(lines)
    should_enhance = (
        not lines
        or initial_confidence is None
        or initial_confidence < 0.9
        or bool(quality_before.get("needs_enhancement"))
    )
    if should_enhance:
        try:
            enhanced_image, preprocessing_details = preprocess_ocr_image(image)
            prepared_image = enhanced_image
            preprocessing = preprocessing_details
            enhanced_lines: list[dict[str, Any]] = []
            if RAPID_OCR_ENABLED:
                try:
                    enhanced_lines = rapidocr_lines(enhanced_image)
                except Exception as error:
                    warnings.append(
                        f"增强图像 RapidOCR 失败：{type(error).__name__}: {error}"
                    )
            selected_lines, selected_from = choose_better_ocr_lines(
                lines,
                enhanced_lines,
            )
            if selected_from == "enhanced":
                lines = selected_lines
                engine = "rapidocr"
                coordinate_width, coordinate_height = enhanced_image.size
            preprocessing["selection"] = selected_from
            preprocessing["quality_after"] = (
                preprocessing_details.get("quality_after") or {}
            )
        except Exception as error:
            warnings.append(
                f"OCR 图像预处理失败，已使用原图：{type(error).__name__}: {error}"
            )
    language = PDF_OCR_LANGUAGE
    if not lines:
        try:
            lines, selected_language = _tesseract_lines(
                prepared_image.convert("L"),
                PDF_OCR_LANGUAGE,
            )
            if lines:
                engine = "tesseract"
                language = selected_language or PDF_OCR_LANGUAGE
                coordinate_width, coordinate_height = prepared_image.size
            else:
                engine = engine or "unavailable"
                warnings.append("未识别出 OCR 文本。")
        except Exception as error:
            engine = engine or "unavailable"
            warnings.append(f"Tesseract OCR 失败：{type(error).__name__}: {error}")
    raw_text = "\n".join(
        str(line.get("text") or "")
        for line in sorted(
            lines,
            key=lambda item: (
                float(item.get("y") or 0),
                float(item.get("x") or 0),
            ),
        )
    )
    payload = _page_payload(
        filename=filename,
        file_type="image",
        media_type=media_type,
        size=len(content),
        sha256=sha256,
        source_uri=source_uri,
        page_number=1,
        page_count=1,
        width=width,
        height=height,
        raw_text=raw_text,
        lines=lines,
        engine=engine,
        language=language,
        page_warnings=warnings,
        failed=engine == "unavailable" and not raw_text.strip(),
        preprocessing=preprocessing,
        coordinate_width=coordinate_width,
        coordinate_height=coordinate_height,
    )
    status = "warning" if payload["ocr_status"] != "success" else "success"
    metadata = {
        "ocr": {
            "page_count": 1,
            "processed_pages": [1],
            "recognized_pages": [1] if raw_text.strip() else [],
            "engine": engine,
            "language": language,
            "confidence": payload["ocr_confidence"],
            "preprocessing": {
                key: preprocessing.get(key)
                for key in (
                    "applied",
                    "steps",
                    "selection",
                    "quality_before",
                    "quality_after",
                )
            },
        },
        "extraction_status": status,
        "warnings": payload["ocr_warnings"],
    }
    return [payload], metadata


def ocr_pdf_content(
    *,
    filename: str,
    content: bytes,
    media_type: str,
    sha256: str,
    source_uri: str,
    force_all_pages: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    from pypdf import PdfReader

    reader = PdfReader(io.BytesIO(content))
    if reader.is_encrypted:
        try:
            reader.decrypt("")
        except Exception:
            pass
        if reader.is_encrypted:
            raise ValueError("PDF 已加密，无法执行 OCR")
    page_count = len(reader.pages)
    if page_count <= 0:
        raise ValueError("PDF 不包含页面")
    page_texts: dict[int, str] = {}
    selected_pages: list[int] = []
    for page_number, page in enumerate(reader.pages, start=1):
        try:
            text = (page.extract_text() or "").strip()
        except Exception:
            text = ""
        page_texts[page_number] = text
        if force_all_pages or len("".join(text.split())) < PDF_OCR_MIN_TEXT_CHARS:
            selected_pages.append(page_number)
    if not selected_pages:
        selected_pages = list(range(1, page_count + 1))
    result = ocr_pdf_pages(
        content,
        selected_pages,
        deadline=time.monotonic() + max(1.0, MAX_DOCUMENT_PROCESSING_SECONDS),
    )
    failed_pages = set(result.metadata.get("failed_pages") or [])
    engine = str(result.metadata.get("engine") or "unavailable")
    language = "+".join(result.metadata.get("languages") or []) or PDF_OCR_LANGUAGE
    payloads: list[dict[str, Any]] = []
    image_sizes = result.metadata.get("image_sizes") or {}
    for page_number in selected_pages:
        try:
            box = reader.pages[page_number - 1].mediabox
            width = int(float(box.width))
            height = int(float(box.height))
        except Exception:
            width = 0
            height = 0
        lines = list((result.lines_by_page or {}).get(page_number) or [])
        raw_text = result.text_by_page.get(page_number) or ""
        preprocessing = (
            result.metadata.get("preprocessing_by_page") or {}
        ).get(page_number)
        image_size = image_sizes.get(page_number) or image_sizes.get(
            str(page_number)
        )
        page_warnings = [
            warning
            for warning in result.warnings
            if str(page_number) in warning
        ]
        payloads.append(
            _page_payload(
                filename=filename,
                file_type="pdf",
                media_type=media_type,
                size=len(content),
                sha256=sha256,
                source_uri=source_uri,
                page_number=page_number,
                page_count=page_count,
                width=width,
                height=height,
                raw_text=raw_text,
                lines=lines,
                engine=engine,
                language=language,
                page_warnings=page_warnings,
                failed=page_number in failed_pages,
                preprocessing=preprocessing,
                coordinate_width=int(image_size[0]) if image_size else 0,
                coordinate_height=int(image_size[1]) if image_size else 0,
            )
        )
    warning_count = sum(
        1 for payload in payloads if payload["ocr_status"] != "success"
    )
    status = "success" if warning_count == 0 else "warning"
    metadata = {
        "ocr": {
            "page_count": page_count,
            "requested_pages": result.metadata.get("requested_pages") or [],
            "processed_pages": result.metadata.get("processed_pages") or [],
            "recognized_pages": result.metadata.get("recognized_pages") or [],
            "failed_pages": result.metadata.get("failed_pages") or [],
            "engine": engine,
            "languages": result.metadata.get("languages") or [],
            "dpi": result.metadata.get("dpi"),
            "preprocessing_pages": sorted(
                page_number
                for page_number, detail in (
                    result.metadata.get("preprocessing_by_page") or {}
                ).items()
                if isinstance(detail, dict) and detail.get("applied")
            ),
        },
        "extraction_status": status,
        "warnings": list(result.warnings),
        "low_confidence_pages": [
            payload["page_number"]
            for payload in payloads
            if payload["ocr_status"] == "warning"
        ],
    }
    return payloads, metadata


def ocr_content(
    *,
    filename: str,
    file_type: str,
    content: bytes,
    media_type: str,
    sha256: str,
    source_uri: str,
    force_all_pages: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    if file_type == "image":
        return ocr_image_content(
            filename=filename,
            content=content,
            media_type=media_type,
            sha256=sha256,
            source_uri=source_uri,
        )
    if file_type == "pdf":
        return ocr_pdf_content(
            filename=filename,
            content=content,
            media_type=media_type,
            sha256=sha256,
            source_uri=source_uri,
            force_all_pages=force_all_pages,
        )
    raise ValueError("OCR 识别入库仅支持图片和 PDF")
