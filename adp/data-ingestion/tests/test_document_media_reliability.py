# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import io
import json
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from app.document_extraction import _pdf_tables, extract_document_content
from app.media_inspection import (
    image_metadata,
    image_previews,
    video_browser_preview,
    video_cover_frame,
    video_metadata,
)
from app.pdf_ocr import PdfOcrResult


class FakePdfPage:
    def __init__(self, text: str = "") -> None:
        self.text = text

    def extract_text(self) -> str:
        return self.text


class FakePdfPlumberPage:
    def __init__(self, tables=None, error: Exception | None = None) -> None:
        self.tables = tables or []
        self.error = error

    def extract_tables(self, _settings):
        if self.error:
            raise self.error
        return self.tables


class FakePdfPlumber:
    def __init__(self, pages) -> None:
        self.pages = pages

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return None


class FakePdfReader:
    def __init__(self, pages: list[FakePdfPage], encrypted: bool = False) -> None:
        self.pages = pages
        self.is_encrypted = encrypted

    def decrypt(self, _password: str) -> int:
        return 0


class DocumentReliabilityTest(unittest.TestCase):
    def test_encrypted_pdf_is_reported(self) -> None:
        with patch(
            "pypdf.PdfReader",
            return_value=FakePdfReader([FakePdfPage("secret")], encrypted=True),
        ):
            extracted = extract_document_content("pdf", b"%PDF")

        self.assertEqual(extracted.status, "failed")
        self.assertTrue(extracted.metadata["encrypted"])

    def test_scanned_pdf_without_text_uses_ocr(self) -> None:
        with (
            patch(
                "pypdf.PdfReader",
                return_value=FakePdfReader([FakePdfPage("")]),
            ),
            patch(
                "app.document_extraction._pdf_tables",
                return_value=([], [], []),
            ),
            patch(
                "app.document_extraction.ocr_pdf_pages",
                return_value=PdfOcrResult(
                    text_by_page={1: "扫描件正文 OCR 识别结果"},
                    metadata={"recognized_pages": [1]},
                ),
            ),
        ):
            extracted = extract_document_content("pdf", b"%PDF")

        self.assertEqual(extracted.status, "success")
        self.assertIn("扫描件正文", extracted.text)
        self.assertTrue(extracted.metadata["ocr_used"])
        self.assertNotIn("OCR 识别", " ".join(extracted.warnings))

    def test_pdf_with_sparse_text_also_uses_ocr(self) -> None:
        with (
            patch(
                "pypdf.PdfReader",
                return_value=FakePdfReader([FakePdfPage("页眉水印")]),
            ),
            patch(
                "app.document_extraction._pdf_tables",
                return_value=([], [], []),
            ),
            patch(
                "app.document_extraction.PDF_OCR_MIN_TEXT_CHARS",
                40,
            ),
            patch(
                "app.document_extraction.ocr_pdf_pages",
                return_value=PdfOcrResult(
                    text_by_page={1: "扫描正文：A-3101 靠泊"},
                    metadata={
                        "engine": "rapidocr",
                        "engines": ["rapidocr"],
                        "recognized_pages": [1],
                        "processed_pages": [1],
                    },
                ),
            ) as ocr,
        ):
            extracted = extract_document_content("pdf", b"%PDF")

        self.assertEqual(ocr.call_args.args[1], [1])
        self.assertIn("页眉水印", extracted.text)
        self.assertIn("扫描正文", extracted.text)
        self.assertEqual(extracted.metadata["text_page_count"], 1)

    def test_scanned_pdf_requires_ocr_when_no_text_is_recognized(self) -> None:
        with (
            patch(
                "pypdf.PdfReader",
                return_value=FakePdfReader([FakePdfPage("")]),
            ),
            patch(
                "app.document_extraction._pdf_tables",
                return_value=([], [], []),
            ),
            patch(
                "app.document_extraction.ocr_pdf_pages",
                return_value=PdfOcrResult(
                    text_by_page={},
                    metadata={"recognized_pages": []},
                ),
            ),
        ):
            extracted = extract_document_content("pdf", b"%PDF")

        self.assertEqual(extracted.status, "ocr_required")
        self.assertIn("OCR", " ".join(extracted.warnings))

    def test_pdf_page_failure_does_not_discard_other_pages(self) -> None:
        with (
            patch(
                "pypdf.PdfReader",
                return_value=FakePdfReader(
                    [FakePdfPage("page one"), FakePdfPage("page two")]
                ),
            ),
            patch(
                "app.document_extraction._pdf_tables",
                return_value=([], [2], ["第 2 页表格识别失败"]),
            ),
        ):
            extracted = extract_document_content("pdf", b"%PDF")

        self.assertIn("page one", extracted.text)
        self.assertIn("page two", extracted.text)
        self.assertEqual(extracted.metadata["failed_pages"], [2])
        self.assertEqual(extracted.status, "warning")

    def test_pdf_table_extractor_isolates_failed_pages(self) -> None:
        fake_pdf = FakePdfPlumber(
            [
                FakePdfPlumberPage(
                    tables=[[["name", "value"], ["id", "1"]]],
                ),
                FakePdfPlumberPage(error=ValueError("broken page")),
            ]
        )
        with patch("pdfplumber.open", return_value=fake_pdf):
            tables, failed_pages, warnings = _pdf_tables(
                b"%PDF",
                page_limit=2,
                deadline=9999999999,
            )

        self.assertEqual(len(tables), 1)
        self.assertEqual(failed_pages, [2])
        self.assertIn("第 2 页", " ".join(warnings))

    def test_corrupt_document_returns_failed_status(self) -> None:
        with patch(
            "app.document_extraction._extract_pdf",
            side_effect=ValueError("corrupt"),
        ):
            extracted = extract_document_content("pdf", b"%PDF")

        self.assertEqual(extracted.status, "failed")
        self.assertIn("损坏", extracted.metadata["warnings"][0])

    def test_pdf_failed_page_limit_marks_extraction_failed(self) -> None:
        with (
            patch(
                "pypdf.PdfReader",
                return_value=FakePdfReader([FakePdfPage("page")]),
            ),
            patch(
                "app.document_extraction._pdf_tables",
                return_value=([], [1], ["failed"]),
            ),
            patch("app.document_extraction.MAX_DOCUMENT_FAILED_PAGES", 0),
        ):
            extracted = extract_document_content("pdf", b"%PDF")

        self.assertEqual(extracted.status, "failed")
        self.assertIn("失败页数", " ".join(extracted.warnings))

    def test_docx_heading_order_and_locations_are_preserved(self) -> None:
        from docx import Document

        document = Document()
        document.add_heading("第一章", level=1)
        document.add_paragraph("正文段落")
        document.add_paragraph("列表项", style="List Bullet")
        table = document.add_table(rows=2, cols=2)
        table.cell(0, 0).text = "字段"
        table.cell(0, 1).text = "值"
        table.cell(1, 0).text = "id"
        table.cell(1, 1).text = "1"
        output = io.BytesIO()
        document.save(output)

        extracted = extract_document_content("document", output.getvalue())

        self.assertEqual(extracted.status, "success")
        self.assertEqual(extracted.metadata["section_count"], 1)
        self.assertEqual(extracted.metadata["heading_levels"], [1])
        self.assertEqual(extracted.metadata["paragraph_count"], 3)
        self.assertTrue(
            any(
                item.get("list_type") == "bullet"
                for item in extracted.metadata["locations"]
            )
        )
        self.assertTrue(
            any(item["kind"] == "table" for item in extracted.metadata["locations"])
        )
        self.assertLess(extracted.text.index("第一章"), extracted.text.index("字段"))

    def test_image_exif_orientation_and_thumbnails(self) -> None:
        from PIL import Image

        image = Image.new("RGB", (40, 20), "red")
        exif = Image.Exif()
        exif[274] = 6
        output = io.BytesIO()
        image.save(output, format="JPEG", exif=exif)
        content = output.getvalue()

        metadata = image_metadata(content)
        thumbnail, preview = image_previews(content)

        self.assertEqual(metadata["exif_orientation"], 6)
        self.assertTrue(metadata["orientation_corrected"])
        self.assertEqual((metadata["width"], metadata["height"]), (20, 40))
        self.assertEqual(Image.open(io.BytesIO(thumbnail)).format, "JPEG")
        self.assertEqual(Image.open(io.BytesIO(preview)).format, "JPEG")

    def test_image_pixel_limit_rejects_oversized_decode(self) -> None:
        from PIL import Image

        output = io.BytesIO()
        Image.new("RGB", (20, 20), "blue").save(output, format="PNG")
        with patch("app.media_inspection.MAX_MEDIA_PIXELS", 100):
            metadata = image_metadata(output.getvalue())

        self.assertEqual(metadata["validation_status"], "failed")
        self.assertIn("超过上限", " ".join(metadata["warnings"]))

    def test_video_metadata_uses_real_decoded_streams(self) -> None:
        payload = {
            "format": {
                "format_name": "mov,mp4,m4a,3gp,3g2,mj2",
                "format_long_name": "QuickTime / MOV",
                "duration": "12.5",
                "size": "1000",
                "bit_rate": "640000",
            },
            "streams": [
                {
                    "codec_type": "video",
                    "codec_name": "h264",
                    "width": 1920,
                    "height": 1080,
                    "avg_frame_rate": "30000/1001",
                    "pix_fmt": "yuv420p",
                    "side_data_list": [{"rotation": -90}],
                },
                {
                    "codec_type": "audio",
                    "codec_name": "aac",
                },
            ],
        }
        completed = SimpleNamespace(
            returncode=0,
            stdout=json.dumps(payload).encode("utf-8"),
            stderr=b"",
        )
        with patch("app.media_inspection.subprocess.run", return_value=completed):
            metadata = video_metadata(b"video")

        self.assertEqual(metadata["validation_status"], "valid")
        self.assertEqual(metadata["duration_seconds"], 12.5)
        self.assertEqual(metadata["rotation"], -90)
        self.assertEqual((metadata["width"], metadata["height"]), (1080, 1920))
        self.assertEqual(metadata["codec"], "h264")
        self.assertTrue(metadata["has_audio"])
        self.assertTrue(metadata["browser_preview_supported"])

    def test_corrupt_or_disguised_video_is_rejected(self) -> None:
        completed = SimpleNamespace(
            returncode=1,
            stdout=b"",
            stderr=b"invalid data",
        )
        with patch("app.media_inspection.subprocess.run", return_value=completed):
            metadata = video_metadata(b"not-a-video")

        self.assertEqual(metadata["validation_status"], "failed")
        self.assertEqual(metadata["decode_status"], "failed")
        self.assertIn("无法解码", " ".join(metadata["warnings"]))

    def test_video_cover_and_compatible_preview_can_be_generated(self) -> None:
        completed = SimpleNamespace(returncode=0, stdout=b"generated", stderr=b"")
        with patch("app.media_inspection.subprocess.run", return_value=completed):
            self.assertEqual(video_cover_frame(b"video"), b"generated")
            self.assertEqual(video_browser_preview(b"video"), b"generated")


if __name__ == "__main__":
    unittest.main()
