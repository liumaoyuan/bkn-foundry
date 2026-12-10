from __future__ import annotations

from hashlib import sha256
import json
import unittest

from app.report_graph.document import ReportChunkData
from app.report_graph.extractor import ExtractionBundle, apply_structured_rule_pack
from app.report_graph.structured_rules import (
    StructuredRuleError,
    compile_structured_rule,
)


RULES = {
    "schema_version": "1",
    "name": "舰艇通行规则",
    "description": "识别指定舰艇和港口，并抽取驶往关系。",
    "application_mode": "replace",
    "entity_rules": [
        {
            "id": "ship",
            "entity_type": "Equipment",
            "canonical": "{value}",
            "terms": ["临海舰"],
            "confidence": 0.91,
        },
        {
            "id": "port",
            "entity_type": "Facility",
            "canonical": "{value}",
            "terms": ["青龙港"],
            "confidence": 0.9,
        },
    ],
    "relation_rules": [
        {
            "id": "ship-transit",
            "predicate": "驶往",
            "patterns": [r"(?P<subject>临海舰)驶往(?P<object>青龙港)"],
            "subject_types": ["Equipment"],
            "object_types": ["Facility"],
            "confidence": 0.88,
        }
    ],
    "event_rules": [
        {
            "id": "ship-move",
            "event_type": "舰艇机动",
            "triggers": ["驶往"],
            "participant_types": ["Equipment"],
            "location_types": ["Facility"],
            "confidence": 0.84,
        }
    ],
}


class StructuredRuleTest(unittest.TestCase):
    def test_compiles_json_and_yaml_into_a_stable_rule_pack(self) -> None:
        json_pack = compile_structured_rule(
            json.dumps(RULES, ensure_ascii=False),
            file_name="rules.json",
        )
        yaml_pack = compile_structured_rule(
            """
schema_version: "1"
name: 舰艇通行规则
application_mode: replace
entity_rules:
  - id: ship
    entity_type: Equipment
    canonical: "{value}"
    terms: [临海舰]
    confidence: 0.91
""",
            file_name="rules.yaml",
        )

        self.assertTrue(json_pack.canonical_content.startswith("{"))
        self.assertEqual(json_pack.application_mode, "replace")
        self.assertEqual(yaml_pack.entity_rules[0].entity_type, "Equipment")
        self.assertEqual(
            json_pack.checksum,
            sha256(json_pack.canonical_content.encode("utf-8")).hexdigest(),
        )

    def test_rejects_invalid_regex_and_duplicate_ids(self) -> None:
        invalid = {
            "schema_version": "1",
            "name": "坏规则",
            "entity_rules": [
                {
                    "id": "same",
                    "entity_type": "Equipment",
                    "canonical": "{value}",
                    "patterns": ["(["],
                }
            ],
            "event_rules": [
                {
                    "id": "same",
                    "event_type": "事件",
                    "triggers": ["经过"],
                }
            ],
        }
        with self.assertRaisesRegex(StructuredRuleError, "不是合法正则|唯一"):
            compile_structured_rule(
                json.dumps(invalid, ensure_ascii=False),
                file_name="invalid.json",
            )

    def test_replace_mode_extracts_custom_entities_relations_and_events(self) -> None:
        pack = compile_structured_rule(
            json.dumps(RULES, ensure_ascii=False),
            file_name="rules.json",
        )
        text = "2026年10月20日09时15分，临海舰驶往青龙港。"
        chunk = ReportChunkData(
            chunk_index=0,
            page_start=1,
            page_end=1,
            paragraph_start=1,
            paragraph_end=1,
            char_start=0,
            char_end=len(text),
            text=text,
            text_hash=sha256(text.encode("utf-8")).hexdigest(),
            metadata={},
        )

        bundle = apply_structured_rule_pack(ExtractionBundle(), chunk, pack)

        self.assertEqual(
            {item.surface for item in bundle.mentions},
            {"临海舰", "青龙港"},
        )
        self.assertEqual(len(bundle.relations), 1)
        self.assertEqual(bundle.relations[0].predicate_raw, "驶往")
        self.assertEqual(len(bundle.events), 1)
        self.assertEqual(bundle.events[0].event_type, "舰艇机动")
        self.assertTrue(
            any(
                item.get("code") == "user_structured_rules_replaced_builtin"
                for item in bundle.warnings
            )
        )


if __name__ == "__main__":
    unittest.main()
