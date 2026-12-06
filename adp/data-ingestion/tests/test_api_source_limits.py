# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from contextlib import contextmanager
import asyncio
from unittest.mock import patch

import httpx

from app.source_connectors import _limited_api_response
from app.main import read_upload_bytes


class FakeStreamResponse:
    def __init__(self, *, content_length: str = "", body: bytes = b"") -> None:
        self.status_code = 200
        self.headers = {"content-type": "application/json"}
        if content_length:
            self.headers["content-length"] = content_length
        self.request = httpx.Request("GET", "http://api.test/data")
        self.body = body
        self.iterated = False

    def iter_bytes(self):
        self.iterated = True
        yield self.body


class ApiSourceLimitTest(unittest.TestCase):
    def test_upload_size_is_rejected_from_declared_metadata_before_reading(
        self,
    ) -> None:
        class Upload:
            size = 10
            read_called = False

            async def read(self, _size):
                self.read_called = True
                return b"1234567890"

        upload = Upload()
        with patch("app.main.MAX_UPLOAD_BYTES", 5):
            with self.assertRaises(Exception) as raised:
                asyncio.run(read_upload_bytes(upload))

        self.assertEqual(raised.exception.status_code, 413)
        self.assertFalse(upload.read_called)

    def test_declared_oversized_response_is_rejected_before_streaming(self) -> None:
        response = FakeStreamResponse(content_length="10")

        @contextmanager
        def fake_stream(*_args, **_kwargs):
            yield response

        with (
            patch("app.source_connectors.httpx.stream", fake_stream),
            patch("app.source_connectors.MAX_UPLOAD_BYTES", 5),
        ):
            with self.assertRaisesRegex(ValueError, "超过上限"):
                _limited_api_response("GET", "http://api.test/data", timeout=1)

        self.assertFalse(response.iterated)

    def test_stream_without_content_length_is_bounded_while_reading(self) -> None:
        response = FakeStreamResponse(body=b"123456")

        @contextmanager
        def fake_stream(*_args, **_kwargs):
            yield response

        with (
            patch("app.source_connectors.httpx.stream", fake_stream),
            patch("app.source_connectors.MAX_UPLOAD_BYTES", 5),
        ):
            with self.assertRaisesRegex(ValueError, "超过上限"):
                _limited_api_response("GET", "http://api.test/data", timeout=1)

        self.assertTrue(response.iterated)


if __name__ == "__main__":
    unittest.main()
