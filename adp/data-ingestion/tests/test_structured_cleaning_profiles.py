# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import json
import unittest

from app.cleaning import clean_records, resolve_cleaning_rules
from app.structured_ingestion import parse_structured_file


class StructuredCleaningProfileTest(unittest.TestCase):
    def _profile(self, file_format: str) -> dict:
        return {
            "format": file_format,
            "record_path": "/root/record" if file_format == "xml" else "",
            "timezone": "Asia/Shanghai",
            "identifier_fields": ["id"],
            "cleaning_rules": {
                "deduplicate_rows": True,
                "field_types": {
                    "amount": "number",
                    "event_time": "datetime",
                },
                "required_fields": ["id", "event_time"],
                "field_rules": {
                    "amount": {"min": 0, "max": 100},
                    "code": {"pattern": r"[A-Z]{2}-\d+"},
                },
                "unique_keys": [["id"]],
            },
        }

    def _fixtures(self) -> dict[str, bytes]:
        valid_one = {
            "id": "001",
            "amount": "10.5",
            "code": "AB-1",
            "event_time": "2025-01-02 12:30",
        }
        valid_two = {
            "id": "002",
            "amount": "20",
            "code": "CD-2",
            "event_time": "2025-01-03 08:00",
        }
        invalid = {
            "id": "003",
            "amount": "-1",
            "code": "bad",
            "event_time": "2025-01-04 09:15",
        }
        conflict = {
            "id": "001",
            "amount": "11",
            "code": "AB-1",
            "event_time": "2025-01-02 13:30",
        }
        xml = b"""
        <root>
          <record><id>001</id><amount>10.5</amount><code>AB-1</code><event_time>2025-01-02 12:30</event_time></record>
          <record><id>001</id><amount>10.5</amount><code>AB-1</code><event_time>2025-01-02 12:30</event_time></record>
          <record><id>002</id><amount>20</amount><code>CD-2</code><event_time>2025-01-03 08:00</event_time></record>
          <record><id>001</id><amount>11</amount><code>AB-1</code><event_time>2025-01-02 13:30</event_time></record>
          <record><id>003</id><amount>-1</amount><code>bad</code><event_time>2025-01-04 09:15</event_time></record>
        </root>
        """
        json_bytes = json.dumps(
            [valid_one, valid_one, valid_two, conflict, invalid]
        ).encode("utf-8")
        jsonl = "\n".join(
            json.dumps(item)
            for item in [valid_one, valid_one, valid_two, conflict, invalid]
        ).encode("utf-8")
        yaml_bytes = (
            "- id: '001'\n  amount: '10.5'\n  code: AB-1\n"
            "  event_time: '2025-01-02 12:30'\n"
            "- id: '001'\n  amount: '10.5'\n  code: AB-1\n"
            "  event_time: '2025-01-02 12:30'\n"
            "- id: '002'\n  amount: '20'\n  code: CD-2\n"
            "  event_time: '2025-01-03 08:00'\n"
            "- id: '001'\n  amount: '11'\n  code: AB-1\n"
            "  event_time: '2025-01-02 13:30'\n"
            "- id: '003'\n  amount: '-1'\n  code: bad\n"
            "  event_time: '2025-01-04 09:15'\n"
        ).encode("utf-8")
        tsv = (
            "id\tamount\tcode\tevent_time\n"
            "001\t10.5\tAB-1\t2025-01-02 12:30\n"
            "001\t10.5\tAB-1\t2025-01-02 12:30\n"
            "002\t20\tCD-2\t2025-01-03 08:00\n"
            "001\t11\tAB-1\t2025-01-02 13:30\n"
            "003\t-1\tbad\t2025-01-04 09:15\n"
        ).encode("utf-8")
        return {
            "xml": xml,
            "json": json_bytes,
            "jsonl": jsonl,
            "yaml": yaml_bytes,
            "tsv": tsv,
        }

    def test_all_formats_share_cleaning_validation_timezone_and_dedupe(
        self,
    ) -> None:
        extensions = {
            "xml": "records.xml",
            "json": "records.json",
            "jsonl": "records.jsonl",
            "yaml": "records.yaml",
            "tsv": "records.tsv",
        }
        for file_format, content in self._fixtures().items():
            with self.subTest(file_format=file_format):
                profile = self._profile(file_format)
                rows, metadata = parse_structured_file(
                    extensions[file_format],
                    content,
                    profile=profile,
                )
                self.assertEqual(len(rows), 5)
                config = resolve_cleaning_rules(
                    run_context={
                        "structured_profile": {
                            "config": profile,
                        }
                    }
                )
                result = clean_records(rows, config=config, raw_rows=rows)
                self.assertEqual(result.stats["input_rows"], 5)
                self.assertEqual(result.stats["output_rows"], 2)
                self.assertEqual(result.stats["duplicate_rows"], 1)
                self.assertEqual(result.stats["rejected_count"], 2)
                self.assertEqual(
                    result.rows[0]["event_time"],
                    "2025-01-02T12:30:00+08:00",
                )
                self.assertEqual(result.rows[0]["id"], "001")
                rejections = [
                    issue
                    for rejected in result.rejected_rows
                    for issue in rejected["errors"]
                ]
                self.assertTrue(
                    any(item["rule"] == "field_rules.min" for item in rejections)
                )
                self.assertTrue(
                    any(
                        item["rule"] == "field_rules.pattern"
                        for item in rejections
                    )
                )
                self.assertTrue(
                    any(item["rule"] == "unique_keys" for item in rejections)
                )
                self.assertEqual(metadata["row_count"], 5)
                self.assertIn("type_conversion_count", result.stats)
                self.assertIn("null_field_count", result.stats)


if __name__ == "__main__":
    unittest.main()

