# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.models import Base, utc_now
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.location_repair import repair_duplicate_locations
from app.report_graph.models import (
    Assertion,
    AuditLog,
    Entity,
    EntityMergeHistory,
    EntityMention,
    Predicate,
    Report,
    ReportEvent,
)


SPACE_ID = "location-repair-space"
GRAPH_ID = "graph-1"


class ReportGraphLocationRepairTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.db = self.factory()
        now = utc_now()
        geometry = {
            "geometry_type": "Polygon",
            "coordinates": [
                [
                    [119.2, 22.8],
                    [119.3, 22.8],
                    [119.3, 22.7],
                    [119.2, 22.7],
                    [119.2, 22.8],
                ]
            ],
            "centroid": [119.25, 22.75],
            "bbox": [119.2, 22.7, 119.3, 22.8],
            "location_identity": "geom-a",
        }
        self.target = Entity(
            id="location-target",
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            entity_type="Location",
            canonical_name="东部限制区",
            canonical_key="东部限制区",
            attributes_json=geometry,
            status="active",
            review_status="approved",
            confidence=0.95,
        )
        self.source = Entity(
            id="location-source",
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            entity_type="Location",
            canonical_name="东部限制区-2",
            canonical_key="东部限制区2",
            attributes_json={
                **geometry,
                "coordinates": [
                    [
                        [119.20001, 22.70001],
                        [119.3, 22.7],
                        [119.30001, 22.8],
                        [119.2, 22.8],
                        [119.20001, 22.70001],
                    ]
                ],
                "centroid": [119.250005, 22.750003],
                "bbox": [119.2, 22.7, 119.30001, 22.8],
                "location_identity": "geom-b",
            },
            status="active",
            review_status="approved",
            confidence=0.95,
        )
        predicate = Predicate(
            id="predicate-located",
            space_id=SPACE_ID,
            canonical_name="位于",
        )
        self.subject = Entity(
            id="ship-1",
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            entity_type="Equipment",
            canonical_name="舰艇一",
            canonical_key="舰艇一",
            status="active",
            review_status="approved",
            confidence=0.95,
        )
        self.event = ReportEvent(
            id="event-1",
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            event_type="实弹射击",
            title="实弹射击",
            location_entity_id=self.source.id,
            participant_entity_ids=[self.subject.id, self.source.id],
            status="published",
            confidence=0.9,
            version=1,
            revision_no=1,
            validity_state="active",
            time_precision="range",
            asserted_at=now,
            review_status="approved",
        )
        self.assertion = Assertion(
            id="assertion-1",
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            subject_entity_id=self.subject.id,
            predicate_id=predicate.id,
            object_entity_id=self.source.id,
            event_id=self.event.id,
            extraction_run_id="run-1",
            report_version_id="version-1",
            status="published",
            confidence=0.9,
            assertion_key="assertion-key",
            fact_key="fact-key",
            modality="actual",
            source_stance="own_assessment",
            version=1,
        )
        self.report = Report(
            id="report-1",
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            title="射击公告",
            owner_subject="analyst",
        )
        self.mention = EntityMention(
            id="mention-source",
            space_id=SPACE_ID,
            report_id=self.report.id,
            report_version_id="version-1",
            extraction_run_id="run-1",
            chunk_id="chunk-1",
            surface_form="东部限制区-2",
            normalized_form="东部限制区2",
            entity_id=self.source.id,
            evidence_id="evidence-1",
        )
        self.target_mention = EntityMention(
            id="mention-target",
            space_id=SPACE_ID,
            report_id=self.report.id,
            report_version_id="version-1",
            extraction_run_id="run-1",
            chunk_id="chunk-1",
            surface_form="东部限制区",
            normalized_form="东部限制区",
            entity_id=self.target.id,
            evidence_id="evidence-2",
        )
        self.db.add_all(
            [
                self.target,
                self.source,
                predicate,
                self.subject,
                self.event,
                self.assertion,
                self.report,
                self.mention,
                self.target_mention,
            ]
        )
        self.db.commit()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def test_dry_run_then_apply_preserves_events_and_relations(self) -> None:
        dry_run = repair_duplicate_locations(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            apply=False,
        )
        self.assertEqual(dry_run["duplicate_group_count"], 1)
        self.assertEqual(dry_run["planned_merge_count"], 1)

        applied = repair_duplicate_locations(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            apply=True,
        )
        self.assertEqual(applied["planned_merge_count"], 1)
        self.db.expire_all()
        target = self.db.get(Entity, self.target.id)
        source = self.db.get(Entity, self.source.id)
        event = self.db.get(ReportEvent, self.event.id)
        assertion = self.db.get(Assertion, self.assertion.id)
        mention = self.db.get(EntityMention, self.mention.id)
        self.assertEqual(target.status, "active")
        self.assertEqual(source.status, "merged")
        self.assertEqual(source.redirect_to_id, target.id)
        self.assertEqual(event.location_entity_id, target.id)
        self.assertNotIn(source.id, event.participant_entity_ids)
        self.assertIn(target.id, event.participant_entity_ids)
        self.assertEqual(assertion.object_entity_id, target.id)
        self.assertEqual(mention.entity_id, target.id)
        self.assertTrue(
            self.db.scalar(
                select(EntityMergeHistory.id).where(
                    EntityMergeHistory.source_entity_id == source.id,
                    EntityMergeHistory.target_entity_id == target.id,
                )
            )
        )

    def test_synthetic_location_name_is_replaced_from_source_filename(self) -> None:
        self.report.title = "海军109年12月份R-27靶区公告"
        synthetic = Entity(
            id="location-synthetic",
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            entity_type="Location",
            canonical_name="区域-abcdef限制区",
            canonical_key="区域-abcdef限制区",
            attributes_json={
                "geometry_type": "Polygon",
                "coordinates": [
                    [
                        [121.2, 24.8],
                        [121.3, 24.8],
                        [121.3, 24.7],
                        [121.2, 24.8],
                    ]
                ],
                "bbox": [121.2, 24.7, 121.3, 24.8],
                "centroid": [121.25, 24.75],
                "location_identity": "synthetic-geom",
            },
            status="active",
            review_status="approved",
            confidence=0.95,
        )
        mention = EntityMention(
            id="mention-synthetic",
            space_id=SPACE_ID,
            report_id=self.report.id,
            report_version_id="version-1",
            extraction_run_id="run-1",
            chunk_id="chunk-1",
            surface_form="区域-abcdef限制区",
            normalized_form="区域abcdef限制区",
            entity_id=synthetic.id,
            evidence_id="evidence-3",
        )
        merged_child = Entity(
            id="location-synthetic-child",
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            entity_type="Location",
            canonical_name="区域-deadbe限制区",
            canonical_key="区域-deadbe限制区",
            attributes_json={
                **synthetic.attributes_json,
                "location_identity": "synthetic-child-geom",
            },
            status="merged",
            review_status="approved",
            confidence=0.95,
            redirect_to_id=synthetic.id,
        )
        event = ReportEvent(
            id="event-synthetic",
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            event_type="实弹射击",
            title="射击公告 区域-deadbe限制区实弹射击",
            location_entity_id=synthetic.id,
            participant_entity_ids=[self.subject.id],
            status="published",
            confidence=0.9,
            version=1,
            revision_no=1,
            validity_state="active",
            time_precision="range",
            asserted_at=utc_now(),
            review_status="approved",
        )
        self.db.add_all([synthetic, merged_child, mention, event])
        self.db.commit()

        result = repair_duplicate_locations(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            apply=True,
        )
        self.db.expire_all()
        renamed_entity = self.db.get(Entity, synthetic.id)
        renamed_event = self.db.get(ReportEvent, event.id)
        self.assertEqual(result["planned_rename_count"], 1)
        self.assertEqual(renamed_entity.canonical_name, "R-27靶区")
        self.assertNotEqual(renamed_entity.canonical_key, "区域-abcdef限制区")
        self.assertEqual(renamed_event.title, "射击公告 R-27靶区实弹射击")
        self.assertTrue(
            self.db.scalar(
                select(AuditLog.id).where(
                    AuditLog.space_id == SPACE_ID,
                    AuditLog.action == "report.locations.rename",
                    AuditLog.target_id == synthetic.id,
                )
            )
        )


if __name__ == "__main__":
    unittest.main()
