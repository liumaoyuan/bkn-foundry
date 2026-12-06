# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import io
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from app.document_extraction import extract_document_content
from app.media_inspection import (
    FFMPEG_BIN,
    FFPROBE_BIN,
    video_browser_preview,
    video_cover_frame,
    video_metadata,
)


@unittest.skipUnless(shutil.which("tesseract"), "Tesseract is not installed")
class RealOcrIntegrationTest(unittest.TestCase):
    def test_scanned_pdf_is_ocrd_by_real_tesseract(self) -> None:
        from PIL import Image, ImageDraw, ImageFont

        image = Image.new("RGB", (1400, 500), "white")
        draw = ImageDraw.Draw(image)
        font_path = next(
            (
                path
                for path in (
                    "C:/Windows/Fonts/arial.ttf",
                    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
                )
                if Path(path).is_file()
            ),
            "",
        )
        font = (
            ImageFont.truetype(font_path, 96)
            if font_path
            else ImageFont.load_default(size=64)
        )
        draw.text((80, 150), "HELLO OCR 2026", fill="black", font=font)
        output = io.BytesIO()
        image.save(output, format="PDF", resolution=150)

        extracted = extract_document_content("pdf", output.getvalue())

        self.assertIn("HELLO", extracted.text.upper())
        self.assertTrue(extracted.metadata["ocr_used"])


@unittest.skipUnless(
    shutil.which(os.getenv("FFPROBE_BIN", "ffprobe"))
    and shutil.which(os.getenv("FFMPEG_BIN", "ffmpeg")),
    "ffprobe/ffmpeg are not installed",
)
class RealMediaToolIntegrationTest(unittest.TestCase):
    def test_real_video_metadata_cover_and_browser_preview(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "sample.mp4"
            generated = subprocess.run(
                [
                    FFMPEG_BIN,
                    "-v",
                    "error",
                    "-f",
                    "lavfi",
                    "-i",
                    "color=c=blue:s=320x180:d=1",
                    "-f",
                    "lavfi",
                    "-i",
                    "sine=frequency=1000:duration=1",
                    "-shortest",
                    "-c:v",
                    "libx264",
                    "-pix_fmt",
                    "yuv420p",
                    "-c:a",
                    "aac",
                    str(path),
                ],
                capture_output=True,
                check=False,
            )
            if generated.returncode != 0:
                self.skipTest(
                    generated.stderr.decode("utf-8", errors="replace")[:500]
                )
            content = path.read_bytes()

            metadata = video_metadata(content)
            cover = video_cover_frame(content)
            preview = video_browser_preview(content)

            self.assertEqual(metadata["validation_status"], "valid")
            self.assertEqual((metadata["width"], metadata["height"]), (320, 180))
            self.assertEqual(metadata["codec"], "h264")
            self.assertTrue(metadata["has_audio"])
            self.assertTrue(cover.startswith(b"\xff\xd8"))
            self.assertGreater(len(preview), 0)


if __name__ == "__main__":
    unittest.main()
