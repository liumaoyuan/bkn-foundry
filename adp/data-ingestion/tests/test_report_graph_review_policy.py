from __future__ import annotations

import unittest

from app.report_graph.review_policy import (
    ASSERTION_AUTO_THRESHOLD,
    ENTITY_AUTO_MIN_MARGIN,
    ENTITY_AUTO_THRESHOLD,
    assertion_policy,
    conflict_messages,
    entity_decision_reason,
    identity_checks,
)


class ReviewPolicyTest(unittest.TestCase):
    def test_identity_conflict_blocks_auto_merge(self) -> None:
        checks = identity_checks(
            incoming_attributes={
                "hull_number": "101",
                "operator_unit": "第一支队",
                "country": "中国",
            },
            existing_attributes={
                "hull_number": "102",
                "operator_unit": "第二支队",
                "country": "中国",
            },
            entity_type="Equipment",
        )

        blockers = conflict_messages(checks)
        self.assertIn("装备/设施实例编号明确不同，禁止自动合并", blockers)
        self.assertIn("所属部队/军种明确不同，禁止自动合并", blockers)
        self.assertNotIn("国家明确不同，禁止自动合并", blockers)

    def test_missing_identity_fields_require_review_not_false_conflict(self) -> None:
        checks = identity_checks(
            incoming_attributes={"hull_number": "101"},
            existing_attributes={"canonical_surface": "东海舰"},
            entity_type="Equipment",
        )

        self.assertEqual(conflict_messages(checks), [])
        self.assertTrue(any(check["status"] == "unavailable" for check in checks))

    def test_entity_auto_merge_requires_score_margin_and_confidence(self) -> None:
        decision, reason = entity_decision_reason(
            best_score=0.97,
            margin=ENTITY_AUTO_MIN_MARGIN / 2,
            extraction_confidence=0.99,
            blockers=[],
            has_candidates=True,
        )
        self.assertEqual(decision, "review")
        self.assertIn("低于安全分差", reason)

        decision, reason = entity_decision_reason(
            best_score=ENTITY_AUTO_THRESHOLD + 0.01,
            margin=ENTITY_AUTO_MIN_MARGIN + 0.01,
            extraction_confidence=0.99,
            blockers=[],
            has_candidates=True,
        )
        self.assertEqual(decision, "auto_merge")
        self.assertIn("可安全自动合并", reason)

        decision, reason = entity_decision_reason(
            best_score=ENTITY_AUTO_THRESHOLD + 0.01,
            margin=ENTITY_AUTO_MIN_MARGIN + 0.01,
            extraction_confidence=0.70,
            blockers=[],
            has_candidates=True,
        )
        self.assertEqual(decision, "review")
        self.assertIn("抽取置信度", reason)

    def test_assertion_policy_explains_each_publish_condition(self) -> None:
        policy = assertion_policy(
            confidence=ASSERTION_AUTO_THRESHOLD - 0.05,
            predicate_registered=True,
            source_type_ok=True,
            target_type_ok=False,
            entities_approved=True,
            status="review",
        )

        self.assertEqual(policy["decision"], "review")
        self.assertFalse(
            next(check for check in policy["checks"] if check["code"] == "target_type")[
                "passed"
            ]
        )
        self.assertIn("客体类型不满足约束", policy["primary_reason"])
        self.assertEqual(
            policy["thresholds"]["auto"],
            ASSERTION_AUTO_THRESHOLD,
        )


if __name__ == "__main__":
    unittest.main()
