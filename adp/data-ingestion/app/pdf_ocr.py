# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import re
import time
from collections.abc import Iterable
from dataclasses import dataclass
from io import BytesIO
from typing import Any

from .config import (
    MAX_DOCUMENT_OCR_PAGES,
    PDF_OCR_DPI,
    PDF_OCR_LANGUAGE,
    RAPID_OCR_ENABLED,
)
from .ocr_preprocessing import (
    analyze_image_quality,
    choose_better_ocr_lines,
    line_confidence,
    preprocess_ocr_image,
)
from .report_graph.image_ocr import rapidocr_lines


@dataclass(frozen=True)
class PdfOcrResult:
    text_by_page: dict[int, str]
    metadata: dict[str, Any]
    warnings: tuple[str, ...] = ()
    lines_by_page: dict[int, list[dict[str, Any]]] | None = None


def _normalize_ocr_text(value: str) -> str:
    text = value.replace("\x00", "").replace("\r\n", "\n").replace("\r", "\n")
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    text = re.sub(r"\s+([，。；：、！？）】》])", r"\1", text)
    return text.strip()


def ocr_pdf_pages(
    content: bytes,
    page_numbers: Iterable[int],
    *,
    deadline: float,
    dpi: int = PDF_OCR_DPI,
    language: str = PDF_OCR_LANGUAGE,
    max_pages: int = MAX_DOCUMENT_OCR_PAGES,
) -> PdfOcrResult:
    import pypdfium2
    from PIL import ImageOps

    requested_pages = sorted(
        {int(page) for page in page_numbers if int(page) > 0}
    )
    selected_pages = requested_pages[: max(1, max_pages)]
    warnings: list[str] = []
    if len(requested_pages) > len(selected_pages):
        warnings.append(
            f"扫描页共 {len(requested_pages)} 页，OCR 仅处理前 "
            f"{len(selected_pages)} 页；可通过 MAX_DOCUMENT_OCR_PAGES 调整上限。"
        )

    text_by_page: dict[int, str] = {}
    lines_by_page: dict[int, list[dict[str, Any]]] = {}
    processed_pages: list[int] = []
    failed_pages: list[int] = []
    engines: set[str] = set()
    preprocessing_by_page: dict[int, dict[str, Any]] = {}
    image_sizes: dict[int, list[int]] = {}
    started = time.monotonic()
    document = pypdfium2.PdfDocument(BytesIO(content))
    selected_languages: list[str] = []
    selected_language = ""

    def tesseract_lines(image: Any) -> list[dict[str, Any]]:
        nonlocal selected_languages, selected_language
        import pytesseract
        from pytesseract import Output

        if not selected_language:
            requested_languages = [
                item.strip() for item in language.split("+") if item.strip()
            ]
            available_languages = set(pytesseract.get_languages(config=""))
            selected_languages = [
                item for item in requested_languages if item in available_languages
            ]
            if not selected_languages:
                raise RuntimeError(
                    "Tesseract 未安装可用 OCR 语言包："
                    + "+".join(requested_languages)
                )
            missing_languages = [
                item
                for item in requested_languages
                if item not in available_languages
            ]
            if missing_languages:
                warnings.append(
                    "OCR 缺少语言包，已使用可用语言："
                    + "+".join(selected_languages)
                    + "；缺失："
                    + "+".join(missing_languages)
                )
            selected_language = "+".join(selected_languages)
        data = pytesseract.image_to_data(
            image,
            lang=selected_language,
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
        return lines

    try:
        for page_number in selected_pages:
            if time.monotonic() >= deadline:
                warnings.append(
                    "PDF OCR 达到处理时间上限，剩余扫描页未识别。"
                )
                break
            page = None
            bitmap = None
            image = None
            enhanced_image = None
            gray_image = None
            try:
                page = document[page_number - 1]
                bitmap = page.render(scale=max(1.0, dpi / 72.0))
                image = bitmap.to_pil().convert("RGB")
                image_sizes[page_number] = [
                    int(image.width),
                    int(image.height),
                ]
                page_lines: list[dict[str, Any]] = []
                page_engine = ""
                rapid_error = ""
                quality_before = analyze_image_quality(image)
                preprocessing: dict[str, Any] = {
                    "applied": False,
                    "steps": [],
                    "quality_before": quality_before,
                }
                if RAPID_OCR_ENABLED:
                    try:
                        page_lines = rapidocr_lines(image)
                    except Exception as error:  # noqa: BLE001
                        rapid_error = f"{type(error).__name__}: {error}"
                initial_confidence = line_confidence(page_lines)
                should_enhance = (
                    not page_lines
                    or initial_confidence is None
                    or initial_confidence < 0.9
                    or bool(quality_before.get("needs_enhancement"))
                )
                if should_enhance:
                    try:
                        enhanced_image, preprocessing = preprocess_ocr_image(image)
                        enhanced_lines: list[dict[str, Any]] = []
                        if RAPID_OCR_ENABLED:
                            try:
                                enhanced_lines = rapidocr_lines(enhanced_image)
                            except Exception as error:  # noqa: BLE001
                                warnings.append(
                                    f"第 {page_number} 页增强图像 RapidOCR 失败："
                                    f"{type(error).__name__}: {error}"
                                )
                        selected_lines, selected_from = choose_better_ocr_lines(
                            page_lines,
                            enhanced_lines,
                        )
                        if selected_from == "enhanced":
                            page_lines = selected_lines
                            page_engine = "rapidocr"
                        preprocessing["selection"] = selected_from
                    except Exception as error:  # noqa: BLE001
                        warnings.append(
                            f"第 {page_number} 页 OCR 预处理失败，已使用原图："
                            f"{type(error).__name__}: {error}"
                        )
                if page_lines:
                    page_engine = page_engine or "rapidocr"
                else:
                    source_image = enhanced_image or image
                    gray_image = ImageOps.autocontrast(source_image.convert("L"))
                    page_lines = tesseract_lines(gray_image)
                    page_engine = "tesseract"
                preprocessing_by_page[page_number] = preprocessing
                normalized = _normalize_ocr_text(
                    "\n".join(
                        str(line.get("text") or "")
                        for line in sorted(
                            page_lines,
                            key=lambda line: (
                                float(line.get("y") or 0),
                                float(line.get("x") or 0),
                            ),
                        )
                        if str(line.get("text") or "").strip()
                    )
                )
                processed_pages.append(page_number)
                engines.add(page_engine)
                if normalized:
                    text_by_page[page_number] = normalized
                    lines_by_page[page_number] = page_lines
                elif rapid_error:
                    warnings.append(
                        f"第 {page_number} 页 RapidOCR 不可用，"
                        f"已回退 Tesseract：{rapid_error}"
                    )
            # A broken scan page should not discard OCR from the other pages.
            except Exception as error:  # noqa: BLE001
                failed_pages.append(page_number)
                warnings.append(
                    f"第 {page_number} 页 OCR 失败："
                    f"{type(error).__name__}: {error}"
                )
            finally:
                if image is not None:
                    image.close()
                if enhanced_image is not None:
                    enhanced_image.close()
                if gray_image is not None:
                    gray_image.close()
                if bitmap is not None:
                    bitmap.close()
                if page is not None:
                    page.close()
    finally:
        document.close()

    return PdfOcrResult(
        text_by_page=text_by_page,
        metadata={
            "engine": "+".join(sorted(engines)) if engines else "unavailable",
            "engines": sorted(engines),
            "languages": selected_languages,
            "dpi": dpi,
            "requested_pages": requested_pages,
            "processed_pages": processed_pages,
            "failed_pages": failed_pages,
            "recognized_pages": sorted(text_by_page),
            "preprocessing_by_page": preprocessing_by_page,
            "image_sizes": image_sizes,
            "processing_ms": int((time.monotonic() - started) * 1000),
        },
        warnings=tuple(warnings),
        lines_by_page=lines_by_page,
    )
