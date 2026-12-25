# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from app.cleaning import resolve_cleaning_rules
from app.structured_segments import (
    clean_structured_segments,
    cleanup_structured_work_dir,
    iter_cleaned_segment_pairs,
    stage_structured_file,
)
from app.structured_ingestion import StructuredParseError


class StructuredSegmentTest(unittest.TestCase):
    def test_segments_are_bounded_reusable_and_cleanable(self) -> None:
        content = (
            b'{"data":['
            + b",".join(
                (
                    '{"id":%d,"amount":"%s","code":"00%d"}'
                    % (index, index, index)
                ).encode("ascii")
                for index in range(1, 6)
            )
            + b"]}"
        )
        profile = {
            "format": "json",
            "record_path": "data",
            "identifier_fields": ["code"],
        }
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            work_dir = root / "run-1"
            bundle = stage_structured_file(
                "records.json",
                content,
                profile=profile,
                work_dir=work_dir,
                allowed_parent=root,
                segment_rows=2,
            )
            self.assertEqual(bundle.row_count, 5)
            self.assertEqual(len(bundle.segments), 3)
            self.assertTrue(
                all(
                    len(path.read_text(encoding="utf-8").splitlines()) <= 2
                    for path in bundle.segments
                )
            )
            code_field = next(
                field
                for field in bundle.metadata["field_schema"]
                if field["name"] == "code"
            )
            self.assertEqual(code_field["data_type"], "string")

            reused = stage_structured_file(
                "records.json",
                content,
                profile=profile,
                work_dir=work_dir,
                allowed_parent=root,
                segment_rows=1,
            )
            self.assertEqual(reused.segments, bundle.segments)
            self.assertEqual(reused.row_count, 5)

            config = resolve_cleaning_rules(
                table_metadata={},
                run_context={
                    "structured_profile": {
                        "config": profile,
                    }
                },
            )
            cleaned = clean_structured_segments(
                bundle,
                config=config,
            )
            self.assertEqual(cleaned.result.stats["input_rows"], 5)
            self.assertEqual(cleaned.result.stats["output_rows"], 5)
            self.assertEqual(len(cleaned.segments), 3)
            rows = list(iter_cleaned_segment_pairs(cleaned.segments))
            self.assertEqual(len(rows), 5)
            self.assertEqual(rows[0][1]["code"], "001")
            self.assertEqual(len(list(iter_cleaned_segment_pairs(
                cleaned.segments,
                start_segment=1,
            ))), 3)

            cleanup_structured_work_dir(
                work_dir.parent,
                allowed_parent=root,
            )
            self.assertFalse(work_dir.exists())

    def test_all_rejected_records_fail_instead_of_creating_an_empty_task(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with self.assertRaises(StructuredParseError):
                stage_structured_file(
                    "all-invalid.jsonl",
                    b'{"id":\ninvalid\n["not-object"]\n',
                    profile={"format": "jsonl"},
                    work_dir=root / "invalid",
                    allowed_parent=root,
                )

    def test_staged_byte_limit_is_enforced(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with self.assertRaises(StructuredParseError):
                stage_structured_file(
                    "too-large-stage.json",
                    b'[{"id":"value-that-exceeds-the-limit"}]',
                    profile={
                        "format": "json",
                        "max_staged_bytes": 5,
                    },
                    work_dir=root / "limited",
                    allowed_parent=root,
                )


if __name__ == "__main__":
    unittest.main()

