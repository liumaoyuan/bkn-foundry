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
)


@dataclass(frozen=True)
class PdfOcrResult:
    text_by_page: dict[int, str]
    metadata: dict[str, Any]
    warnings: tuple[str, ...] = ()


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
    import pytesseract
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
        item for item in requested_languages if item not in available_languages
    ]
    if missing_languages:
        warnings.append(
            "OCR 缺少语言包，已使用可用语言："
            + "+".join(selected_languages)
            + "；缺失："
            + "+".join(missing_languages)
        )
    selected_language = "+".join(selected_languages)

    text_by_page: dict[int, str] = {}
    processed_pages: list[int] = []
    failed_pages: list[int] = []
    started = time.monotonic()
    document = pypdfium2.PdfDocument(BytesIO(content))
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
            try:
                page = document[page_number - 1]
                bitmap = page.render(scale=max(1.0, dpi / 72.0))
                image = ImageOps.autocontrast(bitmap.to_pil().convert("L"))
                text = pytesseract.image_to_string(
                    image,
                    lang=selected_language,
                    config="--oem 1 --psm 6",
                )
                normalized = _normalize_ocr_text(text)
                processed_pages.append(page_number)
                if normalized:
                    text_by_page[page_number] = normalized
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
                if bitmap is not None:
                    bitmap.close()
                if page is not None:
                    page.close()
    finally:
        document.close()

    return PdfOcrResult(
        text_by_page=text_by_page,
        metadata={
            "engine": "tesseract",
            "languages": selected_languages,
            "dpi": dpi,
            "requested_pages": requested_pages,
            "processed_pages": processed_pages,
            "failed_pages": failed_pages,
            "recognized_pages": sorted(text_by_page),
            "processing_ms": int((time.monotonic() - started) * 1000),
        },
        warnings=tuple(warnings),
    )
