# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import datetime
import unittest
from zoneinfo import ZoneInfo

from app.report_graph.extractor import (
    ExtractionBundle,
    ExtractionEvent,
    ExtractionEvidence,
    ExtractionMention,
    ExtractionRelation,
)
from app.report_graph.temporal import parse_temporal_expression
from app.report_graph.validation import validate_bundle


ANCHOR = datetime(2026, 12, 4, 9, 30, tzinfo=ZoneInfo("Asia/Shanghai"))


class ReportGraphValidationTest(unittest.TestCase):
    def test_bundle_rejects_missing_references_and_event_evidence(self) -> None:
        mention = ExtractionMention(
            mention_id="m1",
            surface="东海舰队",
            candidate_type="Organization",
            candidate_types=("Organization",),
            attributes={},
            evidence=ExtractionEvidence("东海舰队", 0, 4, None, None),
            confidence=0.9,
        )
        relation = ExtractionRelation(
            relation_id="r1",
            subject_mention_id="m1",
            predicate_raw="隶属",
            object_mention_id="m1",
            time_expression="",
            modality="actual",
            source_stance="unconfirmed",
            speaker_mention_id="missing-speaker",
            roles={"self_relation": "true"},
            evidence=ExtractionEvidence("", 4, 4, None, None),
            confidence=0.9,
            credibility=0.5,
            certainty=0.5,
        )
        event = ExtractionEvent(
            event_id="e1",
            event_type="movement",
            title="无效事件",
            time_expression="",
            location_mention_id="missing-location",
            participant_mention_ids=(),
            relation_ids=("r1",),
            attributes={},
            evidence=ExtractionEvidence("", 3, 3, None, None),
            confidence=0.8,
        )

        issues = validate_bundle(
            ExtractionBundle(
                mentions=[mention],
                relations=[relation],
                events=[event],
            )
        )
        codes = {issue.code for issue in issues}
        self.assertIn("RELATION_EVIDENCE_MISSING", codes)
        self.assertIn("RELATION_EVIDENCE_INVALID", codes)
        self.assertIn("RELATION_SPEAKER_MISSING", codes)
        self.assertIn("EVENT_LOCATION_MISSING", codes)
        self.assertIn("EVENT_EVIDENCE_MISSING", codes)
        self.assertIn("EVENT_EVIDENCE_INVALID", codes)

    def test_reversed_absolute_date_range_is_unresolved(self) -> None:
        result = parse_temporal_expression(
            "2026年12月5日至12月1日",
            ANCHOR,
            timezone="Asia/Shanghai",
        )
        self.assertEqual(result.expression_type, "unresolved")
        self.assertEqual(result.inferred_by, "reversed_date_range")
        self.assertIsNone(result.normalized_start)
        self.assertIsNone(result.normalized_end)


if __name__ == "__main__":
    unittest.main()
