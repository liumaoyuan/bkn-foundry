# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

import unittest

from app.pipeline import extract_rows


class PipelineTest(unittest.TestCase):
    def test_extract_csv_preserves_rows(self) -> None:
        rows, metadata, text = extract_rows(
            "csv",
            b"name,value\nalice,1\nbob,2\n",
        )

        self.assertEqual(text, "")
        self.assertEqual(metadata, {"row_count": 2, "column_count": 2})
        self.assertEqual(
            rows,
            [{"name": "alice", "value": "1"}, {"name": "bob", "value": "2"}],
        )

    def test_extract_txt_preserves_document_text(self) -> None:
        rows, metadata, text = extract_rows(
            "txt",
            "第一段正文\n\n第二段正文".encode("utf-8"),
        )

        self.assertEqual(rows, [])
        self.assertEqual(text, "第一段正文\n\n第二段正文")
        self.assertEqual(metadata["character_count"], len(text))
        self.assertEqual(metadata["line_count"], 3)
