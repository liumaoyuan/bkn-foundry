# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import json
import unittest

import yaml

from app.report_graph.adapter_rules import (
    AdapterRuleError,
    adapter_rule_example,
    compile_adapter_rule,
    compile_natural_language_adapter_draft,
    looks_like_adapter_rule,
)
from app.report_graph.document import parse_report_file


class ReportGraphAdapterRuleTests(unittest.TestCase):
    def test_examples_are_valid_and_checksum_is_stable(self) -> None:
        for adapter in ("shooting_bulletin", "annotated_image"):
            example = adapter_rule_example(adapter, "yaml")
            first = compile_adapter_rule(example["content"])
            second = compile_adapter_rule(example["content"])
            self.assertEqual(first.adapter, adapter)
            self.assertEqual(first.checksum, second.checksum)
            self.assertTrue(looks_like_adapter_rule(example["content"]))

    def test_invalid_adapters_regex_and_conflicts_are_rejected(self) -> None:
        too_complex = {
            "schema_version": "1",
            "kind": "adapter_rule",
            "name": "风险正则",
            "adapter": "annotated_image",
            "hull_patterns": ["(a+)+$"],
        }
        with self.assertRaises(AdapterRuleError):
            compile_adapter_rule(json.dumps(too_complex, ensure_ascii=False))
        wrong_fields = {
            "schema_version": "1",
            "kind": "adapter_rule",
            "name": "错误映射",
            "adapter": "annotated_image",
            "field_aliases": {"area": ["区域"]},
        }
        with self.assertRaises(AdapterRuleError):
            compile_adapter_rule(json.dumps(wrong_fields, ensure_ascii=False))
        bad_policy = {
            "schema_version": "1",
            "kind": "adapter_rule",
            "name": "错误策略",
            "adapter": "shooting_bulletin",
            "merge_policy": {"same_region": "overwrite_everything"},
        }
        with self.assertRaises(AdapterRuleError):
            compile_adapter_rule(json.dumps(bad_policy, ensure_ascii=False))
        alias_conflict = {
            "schema_version": "1",
            "kind": "adapter_rule",
            "name": "别名冲突",
            "adapter": "shooting_bulletin",
            "field_aliases": {
                "area": ["共享列"],
                "central": ["共享列"],
            },
        }
        with self.assertRaises(AdapterRuleError):
            compile_adapter_rule(json.dumps(alias_conflict, ensure_ascii=False))

    def test_natural_language_compiles_to_reviewable_safe_draft(self) -> None:
        shooting = compile_natural_language_adapter_draft(
            "公告编号：通报代号、MyNo\n区域：MyArea、限制水域\n未知说明行",
            adapter="shooting_bulletin",
            name="射击规则",
        )
        self.assertTrue(shooting["requires_confirmation"])
        self.assertEqual(shooting["adapter"], "shooting_bulletin")
        self.assertIn("MyNo", shooting["document"]["field_aliases"]["announce_no"])
        self.assertTrue(any("未知说明行" in item for item in shooting["warnings"]))
        parsed = yaml.safe_load(shooting["content"])
        self.assertEqual(parsed["kind"], "adapter_rule")

        image = compile_natural_language_adapter_draft(
            "舰号正则：[A-Z]{2}-\\d{3}\n分类：驱逐=驱逐舰、巡防=巡防舰\n"
            "活动：靠泊、巡航\n地点：北湾、主航道",
            adapter="annotated_image",
            name="图片规则",
        )
        self.assertIn("[A-Z]{2}-\\d{3}", image["document"]["hull_patterns"])
        self.assertEqual(image["document"]["ship_classes"]["驱逐"], "驱逐舰")
        self.assertEqual(image["document"]["activities"], ["靠泊", "巡航"])

    def test_shooting_bulletin_adapter_rule_maps_custom_headers(self) -> None:
        rule = compile_adapter_rule(
            json.dumps(
                {
                    "schema_version": "1",
                    "kind": "adapter_rule",
                    "name": "自定义射击公告",
                    "adapter": "shooting_bulletin",
                    "application_mode": "extend",
                    "field_aliases": {
                        "announce": ["MyAnnounce"],
                        "announce_no": ["MyNo"],
                        "unit": ["MyUnit"],
                        "date": ["MyDate"],
                        "start": ["MyStart"],
                        "end": ["MyEnd"],
                        "area": ["MyArea"],
                    },
                    "required_columns": ["date", "area"],
                    "merge_policy": {"same_region": "merge"},
                },
                ensure_ascii=False,
            )
        )
        content = (
            "MyAnnounce,MyNo,MyUnit,MyDate,MyStart,MyEnd,MyArea\n"
            "实弹射击,R-18,海军司令部,2026-12-01,000000,060000,东区\n"
            "实弹射击,R-19,海军司令部,2026-12-02,000000,060000,东区\n"
        ).encode("utf-8")
        parsed = parse_report_file(
            "custom.csv",
            content,
            adapter_rule=rule,
        )
        self.assertEqual(len(parsed.deterministic_records), 2)
        self.assertEqual(
            len({item.attributes["location_identity"] for item in parsed.deterministic_records}),
            1,
        )
        self.assertEqual(
            parsed.metadata["adapter_rule"]["checksum"],
            rule.checksum,
        )

    def test_required_columns_failure_is_explicit(self) -> None:
        rule = compile_adapter_rule(
            json.dumps(
                {
                    "schema_version": "1",
                    "kind": "adapter_rule",
                    "name": "缺少必需列",
                    "adapter": "shooting_bulletin",
                    "required_columns": ["area"],
                },
                ensure_ascii=False,
            )
        )
        content = (
            "Announce,AnnounceNo,Unit,Date,Start,End,Height\n"
            "实弹射击,R-18,海军司令部,2026-12-01,000000,060000,25000\n"
        ).encode("utf-8")
        with self.assertRaises(ValueError) as context:
            parse_report_file("missing-area.csv", content, adapter_rule=rule)
        self.assertIn("必需列", str(context.exception))


if __name__ == "__main__":
    unittest.main()
