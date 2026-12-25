# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import json
import unittest

from app.structured_ingestion import (
    StructuredParseError,
    inspect_structured_file,
    parse_structured_file,
)
from app.structured_profile import (
    StructuredParseProfileSpec,
    StructuredProfileValidationError,
)


class StructuredIngestionTest(unittest.TestCase):
    def test_xml_single_record_selects_object_record_not_context_leaf(self) -> None:
        inspection = inspect_structured_file(
            "single-record.xml",
            (
                b"<root>"
                b"<context><source>codex</source></context>"
                b"<record><id>1</id><name>single</name>"
                b"<additional_field>new</additional_field></record>"
                b"</root>"
            ),
        )

        metadata = inspection["metadata"]
        self.assertEqual(metadata["record_path"], "/root/record")
        self.assertEqual(metadata["record_mode"], "single")
        self.assertIn(
            "additional_field",
            {item["name"] for item in metadata["field_schema"]},
        )
        self.assertNotIn("_text", metadata["columns"])

    def test_xml_root_record_keeps_root_path_when_children_are_only_fields(self) -> None:
        inspection = inspect_structured_file(
            "root-record.xml",
            b"<root><id>1</id><name>root</name></root>",
        )

        metadata = inspection["metadata"]
        self.assertEqual(metadata["record_path"], "/root")
        self.assertEqual(metadata["record_mode"], "root")
        self.assertEqual(
            [item["name"] for item in metadata["field_schema"]],
            ["id", "name"],
        )

    def test_xml_full_schema_context_empty_tags_and_late_fields(self) -> None:
        records = []
        for index in range(1, 21):
            records.append(
                f"""
                <record>
                  <device_no>00{index:03d}</device_no>
                  <amount>{index}</amount>
                  <empty/>
                  <meta/>
                  <tags><tag code="A"/></tags>
                </record>
                """
            )
        records.append(
            """
            <record>
              <device_no>00021</device_no>
              <amount>21.5</amount>
              <empty></empty>
              <meta/>
              <tags>
                <tag code="B"/>
                <tag code="C"/>
              </tags>
              <late_field>discovered-after-preview</late_field>
            </record>
            """
        )
        content = (
            "<?xml version=\"1.0\" encoding=\"utf-8\"?>"
            "<root><header><region>east</region></header>"
            + "".join(records)
            + "</root>"
        ).encode("utf-8")
        profile = StructuredParseProfileSpec.from_value(
            {
                "format": "xml",
                "record_path": "/root/record",
                "context_fields": {"dataset_region": "header/region"},
                "collection_paths": ["tags/tag"],
                "object_paths": ["meta"],
                "identifier_fields": ["device_no"],
            }
        )

        inspection = inspect_structured_file(
            "records.xml",
            content,
            profile=profile,
        )
        self.assertEqual(len(inspection["rows"]), 20)
        metadata = inspection["metadata"]
        self.assertEqual(metadata["row_count"], 21)
        self.assertEqual(metadata["schema_source"], "full_scan")
        self.assertIn("late_field", metadata["columns"])
        self.assertIn("late_field", metadata["late_variant_fields"])
        self.assertNotIn("meta", metadata["columns"])
        self.assertIn("tags.tag", metadata["columns"])
        self.assertEqual(
            inspection["rows"][0]["dataset_region"],
            "east",
        )
        fields = {
            item["name"]: item
            for item in metadata["field_schema"]
        }
        self.assertEqual(fields["device_no"]["data_type"], "string")
        self.assertEqual(fields["amount"]["data_type"], "number")
        self.assertTrue(fields["empty"]["nullable"])
        self.assertEqual(fields["tags.tag"]["data_type"], "array")
        self.assertEqual(
            fields["tags.tag"]["array_item_schema"][0]["name"],
            "@code",
        )

        rows, parsed_metadata = parse_structured_file(
            "records.xml",
            content,
            profile=profile,
        )
        self.assertEqual(len(rows), 21)
        self.assertIsNone(rows[0]["empty"])
        self.assertEqual(rows[0]["tags.tag"], [{"@code": "A"}])
        self.assertEqual(
            rows[-1]["tags.tag"],
            [{"@code": "B"}, {"@code": "C"}],
        )
        self.assertEqual(parsed_metadata["row_count"], 21)

    def test_xml_collection_expands_rows_and_keeps_empty_collection_normalized(
        self,
    ) -> None:
        content = b"""
        <root>
          <record>
            <batch>B-1</batch>
            <items>
              <item a="1" b="x"/>
              <item a="2"/>
            </items>
          </record>
          <record>
            <batch>B-2</batch>
            <items/>
          </record>
        </root>
        """
        profile = {
            "format": "xml",
            "record_path": "/root/record",
            "collection_paths": ["items/item"],
            "expand_paths": ["items/item"],
            "missing_collection_strategy": "array",
        }
        rows, metadata = parse_structured_file(
            "expand.xml",
            content,
            profile=profile,
        )
        self.assertEqual(len(rows), 3)
        self.assertEqual([row["batch"] for row in rows], ["B-1", "B-1", "B-2"])
        self.assertEqual(rows[0]["items.item.@a"], "1")
        self.assertEqual(rows[0]["items.item.@b"], "x")
        self.assertEqual(rows[1]["items.item.@a"], "2")
        self.assertNotIn("items", rows[2])
        fields = {
            item["name"]: item
            for item in metadata["field_schema"]
        }
        self.assertTrue(fields["items.item.@b"]["nullable"])

    def test_json_wrapper_keeps_late_fields_and_isolates_non_object_rows(
        self,
    ) -> None:
        records = [
            {
                "id": index,
                "meta": {"owner": "team"},
                "codes": ["x"],
                "nested": [1, 2],
            }
            for index in range(1, 22)
        ]
        records[20]["late"] = "yes"
        content = json.dumps(
            {
                "header": {"source": "feed-a"},
                "data": [*records[:5], "not-an-object", *records[5:]],
            },
            ensure_ascii=False,
        ).encode("utf-8")
        profile = {
            "format": "json",
            "record_path": "data",
            "context_fields": {"source": "header.source"},
            "collection_paths": ["codes"],
        }
        rows, metadata = parse_structured_file(
            "records.json",
            content,
            profile=profile,
        )
        self.assertEqual(len(rows), 21)
        self.assertEqual(metadata["rejected_count"], 1)
        self.assertIn("late", metadata["columns"])
        self.assertEqual(rows[-1]["source"], "feed-a")
        self.assertEqual(rows[-1]["nested"], [1, 2])
        self.assertEqual(rows[0]["codes"], ["x"])

    def test_json_duplicate_keys_are_rejected(self) -> None:
        content = b'{"data":[{"id":1,"id":2}]}'
        with self.assertRaises(StructuredParseError):
            parse_structured_file(
                "duplicate.json",
                content,
                profile={"format": "json", "record_path": "data"},
            )
        rows, metadata = parse_structured_file(
            "duplicate-row.json",
            b'[{"id":1},{"id":2,"id":3},{"id":4}]',
        )
        self.assertEqual([row["id"] for row in rows], [1, 4])
        self.assertEqual(metadata["rejected_count"], 1)

    def test_json_bad_tail_keeps_complete_prefix_records(self) -> None:
        content = b'{"data":[{"id":1},{"id":2},{"id":'
        rows, metadata = parse_structured_file(
            "broken-tail.json",
            content,
            profile={"format": "json", "record_path": "data"},
        )
        self.assertEqual([row["id"] for row in rows], [1, 2])
        self.assertGreaterEqual(metadata["rejected_count"], 1)

    def test_undeclared_leaf_container_variant_is_not_silent(self) -> None:
        rows, metadata = parse_structured_file(
            "variant.json",
            b'[{"x":"leaf"},{"x":{"child":1}}]',
        )
        self.assertEqual(len(rows), 2)
        self.assertTrue(metadata["container_conflicts"])
        self.assertTrue(
            any(
                "object_paths/collection_paths" in warning
                for warning in metadata["warnings"]
            )
        )

    def test_json_root_array_single_object_and_encoding(self) -> None:
        root_rows, root_meta = parse_structured_file(
            "root.json",
            b'[{"id":1},{"id":2}]',
        )
        self.assertEqual([row["id"] for row in root_rows], [1, 2])
        self.assertEqual(root_meta["record_mode"], "array")

        single_rows, single_meta = parse_structured_file(
            "single.json",
            b'{"id":1,"nested":[{"x":1},{"x":2}]}',
        )
        self.assertEqual(len(single_rows), 1)
        self.assertEqual(single_rows[0]["nested"], [{"x": 1}, {"x": 2}])
        self.assertEqual(single_meta["record_mode"], "object")

        gb18030 = '{"data":[{"name":"舰艇"}]}'.encode("gb18030")
        encoded_rows, encoded_meta = parse_structured_file(
            "encoded.json",
            gb18030,
            profile={"format": "json", "record_path": "data"},
        )
        self.assertEqual(encoded_rows[0]["name"], "舰艇")
        self.assertEqual(encoded_meta["encoding"], "gb18030")

        utf16_rows, utf16_meta = parse_structured_file(
            "utf16.json",
            '[{"id":1}]'.encode("utf-16"),
        )
        self.assertEqual(utf16_rows[0]["id"], 1)
        self.assertEqual(utf16_meta["encoding"], "utf-16")

    def test_jsonl_bad_lines_do_not_block_valid_rows(self) -> None:
        content = (
            b'{"id":1,"name":"one"}\n'
            b"\n"
            b'{"id":2,"name":\n'
            b'["not-object"]\n'
            b'{"id":3,"name":"three"}\n'
        )
        rows, metadata = parse_structured_file(
            "records.ndjson",
            content,
        )
        self.assertEqual([row["id"] for row in rows], [1, 3])
        self.assertEqual(metadata["rejected_count"], 2)
        rejected_lines = {
            item["row_number"]
            for item in metadata["rejected_rows"]
        }
        self.assertEqual(rejected_lines, {3, 4})

        with self.assertRaises(StructuredParseError):
            parse_structured_file(
                "all-invalid.jsonl",
                b'{"id":\nbad-line\n["still-invalid"]\n',
            )

    def test_yaml_multidocument_selection_and_duplicate_key_rejected(
        self,
    ) -> None:
        content = b"""
---
header:
  source: feed-yaml
records:
  - id: 1
  - id: 2
---
header:
  source: feed-yaml-2
records:
  - id: 3
  - id: 4
"""
        rows, metadata = parse_structured_file(
            "records.yaml",
            content,
            profile={
                "format": "yaml",
                "record_path": "records",
                "document_indices": [0, 1],
                "context_fields": {"source": "header.source"},
            },
        )
        self.assertEqual([row["id"] for row in rows], [1, 2, 3, 4])
        self.assertEqual(
            [row["source"] for row in rows],
            ["feed-yaml", "feed-yaml", "feed-yaml-2", "feed-yaml-2"],
        )
        self.assertEqual(metadata["row_count"], 4)

        with self.assertRaises(StructuredParseError):
            parse_structured_file(
                "duplicate.yaml",
                b"id: 1\nid: 2\n",
            )

        valid_rows, mixed_metadata = parse_structured_file(
            "mixed-documents.yaml",
            b"---\nid: 1\n---\nscalar-document\n",
        )
        self.assertEqual(len(valid_rows), 1)
        self.assertEqual(mixed_metadata["rejected_count"], 1)

    def test_tsv_headers_wrong_columns_quotes_and_leading_zero(self) -> None:
        content = (
            b"code\t\tcode\n"
            b"00123\tA\t7\n"
            b"00124\tB\t8\tunexpected\n"
            b"00125\t\"unterminated\t9\n"
        )
        rows, metadata = parse_structured_file(
            "records.tsv",
            content,
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["code"], "00123")
        self.assertEqual(rows[0]["column_2"], "A")
        self.assertEqual(rows[0]["code_2"], "7")
        self.assertEqual(metadata["rejected_count"], 2)
        self.assertTrue(
            any("空列名" in warning for warning in metadata["warnings"])
        )
        self.assertTrue(
            any("重复列名" in warning for warning in metadata["warnings"])
        )
        fields = {
            item["name"]: item
            for item in metadata["field_schema"]
        }
        self.assertEqual(fields["code"]["data_type"], "string")

    def test_tsv_manual_header_confirmation(self) -> None:
        content = b"title\ncode\tamount\n00123\t10\n00124\t20\n"
        rows, metadata = parse_structured_file(
            "manual.tsv",
            content,
            profile={
                "format": "tsv",
                "header_mode": "manual",
                "header_row": 2,
            },
        )
        self.assertEqual([row["code"] for row in rows], ["00123", "00124"])
        self.assertEqual(metadata["header_mode"], "manual")
        self.assertEqual(metadata["header_row"], 2)
        inspected = inspect_structured_file(
            "manual.tsv",
            content,
            profile={
                "format": "tsv",
                "header_mode": "manual",
                "header_row": 2,
            },
        )
        self.assertEqual(inspected["header_mode"], "manual")
        self.assertEqual(inspected["header_row"], 2)
        self.assertEqual(inspected["parse_plan"]["header_row"], 2)

    def test_xml_security_and_strict_encoding_errors(self) -> None:
        with self.assertRaises(StructuredParseError):
            parse_structured_file(
                "doctype.xml",
                b'<!DOCTYPE root [<!ENTITY x SYSTEM "file:///etc/passwd">]>'
                b"<root><record>&x;</record></root>",
                profile={"record_path": "/root/record"},
            )
        with self.assertRaises(StructuredParseError):
            parse_structured_file(
                "bad-encoding.json",
                b'{"id":"\xff"}',
            )

    def test_profile_validation_requires_explicit_expand_collection(self) -> None:
        with self.assertRaises(StructuredProfileValidationError):
            StructuredParseProfileSpec.from_value(
                {
                    "collection_paths": ["items.item"],
                    "expand_paths": ["missing.item"],
                }
            ).validate()

    def test_xml_namespace_uri_with_slashes_round_trips_in_profile_paths(
        self,
    ) -> None:
        namespace = "http://example.com/namespaces/records"
        content = (
            f'<ns:root xmlns:ns="{namespace}">'
            "<ns:record><ns:id>001</ns:id></ns:record>"
            "<ns:record><ns:id>002</ns:id></ns:record>"
            "</ns:root>"
        ).encode("utf-8")
        rows, metadata = parse_structured_file(
            "namespaced.xml",
            content,
            profile={
                "format": "xml",
                "namespace_strategy": "uri_prefix",
                "record_path": f"/{{{namespace}}}root/{{{namespace}}}record",
            },
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual(
            rows[0][f"{{{namespace}}}id"],
            "001",
        )
        self.assertEqual(
            metadata["record_path"],
            f"{{{namespace}}}root/{{{namespace}}}record",
        )

    def test_fixed_schema_order_is_preserved(self) -> None:
        _, metadata = parse_structured_file(
            "fixed-schema.json",
            b'[{"a":1,"b":2}]',
            profile={
                "format": "json",
                "fixed_schema": [
                    {"name": "b", "data_type": "integer"},
                    {"name": "a", "data_type": "integer"},
                    {"name": "optional", "data_type": "string"},
                ],
            },
        )
        self.assertEqual(
            [field["name"] for field in metadata["field_schema"]],
            ["b", "a", "optional"],
        )

    def test_generic_held_out_data_only_requires_profile_not_code(self) -> None:
        xml = b"""
        <catalog>
          <layout><sourceCode>S-1</sourceCode></layout>
          <batch>
            <entry><key>001</key><metric>3.5</metric></entry>
            <entry><key>002</key><metric>4.5</metric></entry>
          </batch>
        </catalog>
        """
        rows, metadata = parse_structured_file(
            "held-out.xml",
            xml,
            profile={
                "format": "xml",
                "context_fields": {"origin": "layout/sourceCode"},
                "identifier_fields": ["key"],
            },
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual(metadata["record_path"], "/catalog/batch/entry")
        self.assertEqual([row["origin"] for row in rows], ["S-1", "S-1"])
        self.assertEqual(rows[0]["key"], "001")

        payload = {
            "envelope": {
                "payload": {
                    "items": [
                        {"serial": "A-1", "measurement": 1},
                        {"serial": "A-2", "measurement": 2},
                    ]
                }
            }
        }
        json_rows, json_metadata = parse_structured_file(
            "held-out.json",
            json.dumps(payload).encode("utf-8"),
            profile={
                "format": "json",
                "record_path": "envelope.payload.items",
            },
        )
        self.assertEqual(len(json_rows), 2)
        self.assertEqual(json_rows[1]["serial"], "A-2")
        self.assertEqual(
            json_metadata["record_path"],
            "envelope.payload.items",
        )


if __name__ == "__main__":
    unittest.main()

