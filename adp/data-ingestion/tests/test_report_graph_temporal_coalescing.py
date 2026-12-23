# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import unittest

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.models import Base
from app.report_graph.models import (
    Assertion,
    AssertionEvidence,
    Entity,
    FactRevision,
    GraphOutbox,
    ReportGraphCollection,
)
from app.report_graph.repository import (
    create_manual_assertion,
    delete_manual_entity,
    list_entities,
)
from app.report_graph.schemas import ManualAssertionCreateRequest
from app.report_graph.security import Viewer
from app.report_graph.temporal_coalescing import (
    coalesce_graph_assertions,
    resolve_current_assertion,
)


SPACE_ID = "space-coalescing"
GRAPH_ID = "graph-coalescing"
BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)


def _assertion(
    assertion_id: str,
    *,
    start_hour: int,
    end_hour: int | None,
    predicate_id: str = "predicate-1",
    object_id: str = "entity-2",
    fact_key: str = "",
) -> Assertion:
    return Assertion(
        id=assertion_id,
        space_id=SPACE_ID,
        graph_id=GRAPH_ID,
        subject_entity_id="entity-1",
        predicate_id=predicate_id,
        object_entity_id=object_id,
        extraction_run_id="run-1",
        report_version_id="report-version-1",
        valid_from=BASE_TIME + timedelta(hours=start_hour),
        valid_to=(
            BASE_TIME + timedelta(hours=end_hour)
            if end_hour is not None
            else None
        ),
        occurred_at=BASE_TIME + timedelta(hours=start_hour),
        modality="actual",
        source_stance="own_assessment",
        certainty=0.95,
        confidence=0.95,
        credibility=0.9,
        status="published",
        evidence_count=1,
        support_count=1,
        contradict_count=0,
        assertion_key=f"assertion-key-{assertion_id}",
        fact_key=fact_key or f"fact-key-{assertion_id}",
        version=1,
        revision_no=1,
        asserted_at=BASE_TIME,
        time_granularity="range",
        time_precision="range",
        validity_state="closed" if end_hour is not None else "open",
        graph_sync_status="pending",
    )


class TemporalAssertionCoalescingTest(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.db = self.factory()
        self.db.add_all(
            [
                Entity(
                    id="entity-1",
                    space_id=SPACE_ID,
                    graph_id=GRAPH_ID,
                    entity_type="Equipment",
                    canonical_name="A舰",
                    canonical_key="a",
                    is_manual=True,
                    status="active",
                    review_status="approved",
                    confidence=1.0,
                ),
                Entity(
                    id="entity-2",
                    space_id=SPACE_ID,
                    graph_id=GRAPH_ID,
                    entity_type="Facility",
                    canonical_name="左营港",
                    canonical_key="b",
                    is_manual=True,
                    status="active",
                    review_status="approved",
                    confidence=1.0,
                ),
                ReportGraphCollection(
                    id=GRAPH_ID,
                    space_id=SPACE_ID,
                    name="测试图谱",
                    name_normalized="测试图谱",
                    description="",
                    status="active",
                    lifecycle_status="active",
                    current_version_number=1,
                    is_default=True,
                    created_by="tester",
                ),
            ]
        )
        self.db.commit()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def test_overlapping_and_adjacent_intervals_merge_but_gaps_stay_separate(
        self,
    ) -> None:
        self.db.add_all(
            [
                _assertion("a1", start_hour=1, end_hour=2),
                _assertion("a2", start_hour=2, end_hour=3),
                _assertion("a3", start_hour=3, end_hour=4),
                _assertion("a4", start_hour=6, end_hour=7),
                AssertionEvidence(assertion_id="a1", evidence_id="e1"),
                AssertionEvidence(assertion_id="a2", evidence_id="e2"),
                AssertionEvidence(assertion_id="a3", evidence_id="e3"),
                AssertionEvidence(assertion_id="a4", evidence_id="e4"),
            ]
        )
        self.db.commit()

        first = coalesce_graph_assertions(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
        )
        self.db.commit()
        self.assertEqual(first["merged_groups"], 1)
        self.assertEqual(first["superseded_assertions"], 2)

        rows = list(
            self.db.scalars(
                select(Assertion)
                .where(Assertion.space_id == SPACE_ID)
                .order_by(Assertion.id.asc())
            ).all()
        )
        by_id = {item.id: item for item in rows}
        self.assertEqual(by_id["a1"].status, "published")
        self.assertEqual(by_id["a1"].valid_from, BASE_TIME + timedelta(hours=1))
        self.assertEqual(by_id["a1"].valid_to, BASE_TIME + timedelta(hours=4))
        self.assertEqual(by_id["a1"].support_count, 3)
        self.assertEqual(by_id["a1"].evidence_count, 3)
        self.assertEqual(by_id["a4"].status, "published")
        self.assertEqual(by_id["a4"].valid_from, BASE_TIME + timedelta(hours=6))
        self.assertEqual(by_id["a4"].valid_to, BASE_TIME + timedelta(hours=7))
        self.assertEqual(by_id["a2"].status, "superseded")
        self.assertIsNotNone(by_id["a2"].superseded_at)
        self.assertEqual(by_id["a3"].status, "superseded")
        resolved = resolve_current_assertion(self.db, by_id["a2"])
        self.assertIsNotNone(resolved)
        self.assertEqual(resolved.id, "a1")
        revisions = list(
            self.db.scalars(
                select(FactRevision).where(
                    FactRevision.target_type == "assertion",
                    FactRevision.change_type == "temporal_merge",
                )
            ).all()
        )
        self.assertGreaterEqual(len(revisions), 3)
        outbox_operations = {
            (item.aggregate_id, item.operation)
            for item in self.db.scalars(
                select(GraphOutbox).where(GraphOutbox.aggregate_type == "assertion")
            ).all()
        }
        self.assertIn(("a2", "delete"), outbox_operations)
        self.assertIn(("a3", "delete"), outbox_operations)
        self.assertIn(("a1", "upsert"), outbox_operations)

        second = coalesce_graph_assertions(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
        )
        self.assertEqual(second["merged_groups"], 0)
        self.assertEqual(second["superseded_assertions"], 0)

    def test_different_predicates_and_disjoint_periods_are_not_merged(self) -> None:
        self.db.add_all(
            [
                _assertion(
                    "p1",
                    start_hour=1,
                    end_hour=2,
                    predicate_id="predicate-1",
                ),
                _assertion(
                    "p2",
                    start_hour=1,
                    end_hour=2,
                    predicate_id="predicate-2",
                ),
                _assertion(
                    "p3",
                    start_hour=5,
                    end_hour=6,
                    predicate_id="predicate-1",
                ),
            ]
        )
        self.db.commit()
        result = coalesce_graph_assertions(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
        )
        self.db.commit()
        self.assertEqual(result["merged_groups"], 0)
        active = list(
            self.db.scalars(
                select(Assertion).where(
                    Assertion.space_id == SPACE_ID,
                    Assertion.superseded_at.is_(None),
                )
            ).all()
        )
        self.assertEqual({item.id for item in active}, {"p1", "p2", "p3"})

    def test_entity_delete_removes_all_interval_records(self) -> None:
        self.db.add_all(
            [
                _assertion("d1", start_hour=1, end_hour=2),
                _assertion("d2", start_hour=5, end_hour=6),
                _assertion("d3", start_hour=3, end_hour=4),
            ]
        )
        superseded = self.db.get(Assertion, "d3")
        superseded.status = "superseded"
        superseded.validity_state = "superseded"
        superseded.superseded_at = BASE_TIME + timedelta(hours=7)
        self.db.commit()
        page = list_entities(
            self.db,
            space_id=SPACE_ID,
            viewer=Viewer(subject="tester", is_admin=True),
            page=1,
            page_size=20,
            status="active",
        )
        entity = next(item for item in page["entries"] if item["id"] == "entity-1")
        self.assertEqual(entity["relation_count"], 2)
        result = delete_manual_entity(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            entity_id="entity-1",
            viewer=Viewer(subject="tester", is_admin=True),
            reason="测试节点删除",
        )
        self.assertEqual(result["removed_relations"], 3)
        self.db.expire_all()
        self.assertIsNotNone(self.db.get(Assertion, "d3").deleted_at)

    def test_manual_overlap_extends_same_record_and_gap_creates_new_one(
        self,
    ) -> None:
        viewer = Viewer(subject="tester", is_admin=True)
        first = create_manual_assertion(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            viewer=viewer,
            payload=ManualAssertionCreateRequest(
                subject_entity_id="entity-1",
                object_entity_id="entity-2",
                predicate="驻泊",
                valid_from=BASE_TIME + timedelta(hours=1),
                valid_to=BASE_TIME + timedelta(hours=2),
                occurred_at=BASE_TIME + timedelta(hours=1),
                confidence=0.95,
                reason="第一个连续区间",
            ),
        )
        extended = create_manual_assertion(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            viewer=viewer,
            payload=ManualAssertionCreateRequest(
                subject_entity_id="entity-1",
                object_entity_id="entity-2",
                predicate="驻泊",
                valid_from=BASE_TIME + timedelta(hours=2),
                valid_to=BASE_TIME + timedelta(hours=4),
                occurred_at=BASE_TIME + timedelta(hours=2),
                confidence=0.96,
                reason="续接连续区间",
            ),
        )
        self.assertEqual(extended["id"], first["id"])
        self.assertEqual(extended["valid_from"], (BASE_TIME + timedelta(hours=1)).isoformat())
        self.assertEqual(extended["valid_to"], (BASE_TIME + timedelta(hours=4)).isoformat())

        separated = create_manual_assertion(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            viewer=viewer,
            payload=ManualAssertionCreateRequest(
                subject_entity_id="entity-1",
                object_entity_id="entity-2",
                predicate="驻泊",
                valid_from=BASE_TIME + timedelta(hours=8),
                valid_to=BASE_TIME + timedelta(hours=9),
                occurred_at=BASE_TIME + timedelta(hours=8),
                confidence=0.95,
                reason="断档后的新关系记录",
            ),
        )
        self.assertNotEqual(separated["id"], extended["id"])
        active = list(
            self.db.scalars(
                select(Assertion).where(
                    Assertion.space_id == SPACE_ID,
                    Assertion.graph_id == GRAPH_ID,
                    Assertion.superseded_at.is_(None),
                )
            ).all()
        )
        self.assertEqual(len(active), 2)


if __name__ == "__main__":
    unittest.main()
