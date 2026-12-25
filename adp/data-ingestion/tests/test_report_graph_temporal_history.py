# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from fastapi import FastAPI
from pathlib import Path

from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.testclient import TestClient

from app.database import (
    _ensure_report_graph_columns,
    create_space_schema,
    get_db,
)
from app.models import Base
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.document import (
    ParsedDocument,
    TextBlock,
    segment_document,
)
from app.report_graph.models import (
    Assertion,
    AssertionRole,
    Entity,
    ExtractionRun,
    FactRevision,
    Predicate,
    Report,
    ReportChunk,
    ReportEvent,
    ReportVersion,
)
from app.report_graph.repository import (
    decide_review,
    fact_revisions,
    graph_overview,
    list_assertions,
    list_events,
    replace_event_identity,
    subgraph,
    timeline,
)
from app.report_graph.revisions import record_fact_revision
from app.report_graph.router import router
from app.report_graph.schemas import EventReplacementRequest, ReviewRequest
from app.report_graph.security import Viewer
from app.report_graph.service import recover_interrupted_extraction_runs
from app.data_asset_batch_service import (
    cancel_no_agent_task,
    prepare_resume_no_agent_task,
)
from app.report_graph.temporal import parse_temporal_expression


SPACE_ID = "default"
GRAPH_ID = "default"
VIEWER = Viewer(subject="temporal-analyst", is_admin=True)
T0 = datetime(2026, 11, 1, tzinfo=UTC)
T1 = datetime(2026, 11, 2, 12, tzinfo=UTC)
T2 = datetime(2026, 11, 3, 10, tzinfo=UTC)
T3 = datetime(2026, 11, 4, 12, tzinfo=UTC)


class ReportGraphTemporalHistoryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.db: Session = self.factory()
        self.report, self.version = self._seed_report()
        self.subject = Entity(
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            entity_type="Equipment",
            canonical_name="军舰A",
            canonical_key="equipment-a",
            status="active",
            review_status="approved",
            confidence=1.0,
        )
        self.object = Entity(
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            entity_type="Location",
            canonical_name="港口X",
            canonical_key="location-x",
            status="active",
            review_status="approved",
            confidence=1.0,
        )
        self.predicate = Predicate(
            space_id=SPACE_ID,
            canonical_name="停靠",
            review_status="approved",
        )
        self.db.add_all([self.subject, self.object, self.predicate])
        self.db.commit()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def _seed_report(self) -> tuple[Report, ReportVersion]:
        report = Report(
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            title="时空测试报文",
            parse_status="success",
            owner_subject=VIEWER.subject,
            file_fingerprint="fingerprint-temporal",
        )
        self.db.add(report)
        self.db.flush()
        version = ReportVersion(
            report_id=report.id,
            version_number=1,
            original_name="temporal.txt",
            file_fingerprint="fingerprint-temporal",
        )
        self.db.add(version)
        self.db.flush()
        run = ExtractionRun(
            space_id=SPACE_ID,
            report_id=report.id,
            report_version_id=version.id,
            dedupe_key="dedupe-temporal",
            status="success",
        )
        self.db.add(run)
        self.db.flush()
        report.current_version_id = version.id
        self.db.commit()
        return report, version

    def _assertion(
        self,
        *,
        key: str,
        valid_from: datetime | None,
        valid_to: datetime | None,
        validity_state: str = "closed",
    ) -> Assertion:
        run = self.db.scalar(select(ExtractionRun).limit(1))
        self.assertIsNotNone(run)
        assertion = Assertion(
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            subject_entity_id=self.subject.id,
            predicate_id=self.predicate.id,
            object_entity_id=self.object.id,
            extraction_run_id=run.id,
            report_version_id=self.version.id,
            valid_from=valid_from,
            valid_to=valid_to,
            occurred_at=valid_from,
            validity_state=validity_state,
            time_precision="range" if validity_state != "unknown" else "unknown",
            time_granularity="range" if validity_state != "unknown" else "unknown",
            status="published",
            confidence=1.0,
            assertion_key=key,
            fact_key=key,
        )
        self.db.add(assertion)
        self.db.commit()
        return assertion

    def _event(self, *, event_id: str, title: str) -> ReportEvent:
        event = ReportEvent(
            id=event_id,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            event_type="exercise",
            title=title,
            time_start=T1,
            time_end=T1 + timedelta(hours=1),
            time_granularity="range",
            time_precision="range",
            validity_state="closed",
            participant_entity_ids=[self.subject.id],
            status="active",
            review_status="approved",
            confidence=0.95,
        )
        self.db.add(event)
        self.db.commit()
        return event

    def test_temporal_precision_and_closed_interval_are_explicit(self) -> None:
        parsed = parse_temporal_expression(
            "2026年11月2日 05:30",
            T1,
        )
        self.assertEqual(parsed.time_precision, "exact")
        self.assertEqual(parsed.validity_state, "closed")
        self.assertEqual(parsed.valid_from, datetime(2026, 11, 1, 21, 30, tzinfo=UTC))

    def test_open_interval_snapshot_and_range_queries(self) -> None:
        open_relation = self._assertion(
            key="open",
            valid_from=T0,
            valid_to=None,
            validity_state="open",
        )
        closed_relation = self._assertion(
            key="closed",
            valid_from=T0,
            valid_to=T1,
        )
        unknown_relation = self._assertion(
            key="unknown",
            valid_from=T0,
            valid_to=None,
            validity_state="unknown",
        )

        snapshot = list_assertions(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            page=1,
            page_size=20,
            graph_id=GRAPH_ID,
            at=T2,
        )
        snapshot_ids = {item["id"] for item in snapshot["entries"]}
        self.assertIn(open_relation.id, snapshot_ids)
        self.assertNotIn(closed_relation.id, snapshot_ids)
        self.assertNotIn(unknown_relation.id, snapshot_ids)

        interval = list_assertions(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            page=1,
            page_size=20,
            graph_id=GRAPH_ID,
            start_at=T3,
            end_at=T3 + timedelta(days=1),
        )
        interval_ids = {item["id"] for item in interval["entries"]}
        self.assertIn(open_relation.id, interval_ids)
        self.assertNotIn(closed_relation.id, interval_ids)

        entries = timeline(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id=GRAPH_ID,
            mode="snapshot",
            at=T2,
        )["entries"]
        self.assertTrue(
            any(
                item["kind"] == "assertion" and item["id"] == open_relation.id
                for item in entries
            )
        )
        self.assertFalse(any(item["id"] == closed_relation.id for item in entries))

    def test_correction_creates_revision_and_system_time_snapshot(self) -> None:
        assertion = self._assertion(
            key="time-correction",
            valid_from=T0,
            valid_to=T1,
        )
        initial_at = datetime.now(UTC) - timedelta(minutes=2)
        record_fact_revision(
            self.db,
            target=assertion,
            change_type="initial",
            changed_fields=("valid_from", "valid_to"),
            changed_by="system",
            change_reason="首次抽取",
            asserted_at=initial_at,
            initial=True,
        )
        self.db.commit()

        corrected_start = T1 + timedelta(hours=2)
        corrected_end = corrected_start + timedelta(hours=4)
        response = decide_review(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            viewer=VIEWER,
            payload=ReviewRequest(
                target_type="assertion",
                target_id=assertion.id,
                decision="correct_time",
                reason="核对原文后修正发生时间",
                correction={
                    "valid_from": corrected_start.isoformat(),
                    "valid_to": corrected_end.isoformat(),
                    "occurred_at": corrected_start.isoformat(),
                },
            ),
        )
        self.assertTrue(response["revision_id"])
        history = fact_revisions(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            target_type="assertion",
            target_id=assertion.id,
            graph_id=GRAPH_ID,
        )
        self.assertEqual(history["total"], 2)
        self.assertEqual(history["revisions"][-1]["change_type"], "correct_time")
        self.assertIn(
            "valid_from",
            history["revisions"][-1]["changed_fields"],
        )

        old_snapshot = list_assertions(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            page=1,
            page_size=20,
            graph_id=GRAPH_ID,
            as_of_system_time=initial_at + timedelta(seconds=1),
        )
        old_item = next(
            item for item in old_snapshot["entries"] if item["id"] == assertion.id
        )
        self.assertEqual(
            old_item["valid_from"],
            T0.isoformat(),
        )
        self.assertEqual(old_item["change_type"], "initial")

    def test_event_identity_replacement_preserves_both_histories(self) -> None:
        source = self._event(event_id="event-source", title="实弹演习")
        replacement = self._event(event_id="event-replacement", title="联合演训")
        run = self.db.scalar(select(ExtractionRun).limit(1))
        self.assertIsNotNone(run)
        assertion = Assertion(
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            subject_entity_id=self.subject.id,
            predicate_id=self.predicate.id,
            object_entity_id=None,
            event_id=source.id,
            extraction_run_id=run.id,
            report_version_id=self.version.id,
            occurred_at=source.time_start,
            valid_from=source.time_start,
            valid_to=source.time_end,
            validity_state="closed",
            time_precision="range",
            status="published",
            confidence=0.9,
            assertion_key="event-source-assertion",
            fact_key="event-source-fact",
        )
        self.db.add(assertion)
        self.db.commit()
        for event in (source, replacement):
            record_fact_revision(
                self.db,
                target=event,
                change_type="initial",
                changed_fields=("title", "time_start", "time_end"),
                changed_by="system",
                change_reason="首次抽取",
                report_version_id=self.version.id,
                initial=True,
            )
        record_fact_revision(
            self.db,
            target=assertion,
            change_type="initial",
            changed_fields=("event_id", "valid_from", "valid_to"),
            changed_by="system",
            change_reason="首次抽取",
            initial=True,
        )
        self.db.commit()

        result = replace_event_identity(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            viewer=VIEWER,
            event_id=source.id,
            payload=EventReplacementRequest(
                replacement_event_id=replacement.id,
                reason="原文复核后确认并非同一事件",
            ),
        )
        self.assertEqual(result["replacement_event_id"], replacement.id)
        self.db.expire_all()
        self.assertEqual(
            self.db.get(ReportEvent, source.id).status,
            "superseded",
        )
        self.assertEqual(
            self.db.get(Assertion, assertion.id).event_id,
            replacement.id,
        )
        source_history = fact_revisions(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            target_type="event",
            target_id=source.id,
            graph_id=GRAPH_ID,
        )
        self.assertEqual(
            source_history["revisions"][-1]["change_type"],
            "identity_replacement",
        )
        self.assertEqual(
            source_history["revisions"][-1]["replacement_target_id"],
            replacement.id,
        )
        assertion_history = fact_revisions(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            target_type="assertion",
            target_id=assertion.id,
            graph_id=GRAPH_ID,
        )
        self.assertEqual(
            assertion_history["revisions"][-1]["change_type"],
            "event_identity_replacement",
        )

    def test_router_exposes_temporal_and_revision_routes(self) -> None:
        paths = {item.path for item in router.routes if hasattr(item, "path")}
        self.assertIn("/api/report-graph/timeline", paths)
        self.assertIn("/api/report-graph/assertions/{assertion_id}/revisions", paths)
        self.assertIn("/api/report-graph/events/{event_id}/revisions", paths)
        self.assertIn("/api/report-graph/events/{event_id}/replace", paths)
        self.assertIn(
            "/api/report-graph/reports/{report_id}/source-statements",
            paths,
        )

    def test_large_relation_query_uses_cursor_and_bounded_window(self) -> None:
        run = self.db.scalar(select(ExtractionRun).limit(1))
        self.assertIsNotNone(run)
        assertions = [
            Assertion(
                space_id=SPACE_ID,
                graph_id=GRAPH_ID,
                subject_entity_id=self.subject.id,
                predicate_id=self.predicate.id,
                object_entity_id=self.object.id,
                extraction_run_id=run.id,
                report_version_id=self.version.id,
                valid_from=T0 + timedelta(minutes=index),
                valid_to=T0 + timedelta(minutes=index + 30),
                occurred_at=T0 + timedelta(minutes=index),
                validity_state="closed",
                time_precision="range",
                time_granularity="range",
                status="published",
                confidence=1.0,
                assertion_key=f"paged-{index}",
                fact_key=f"paged-{index}",
            )
            for index in range(35)
        ]
        self.db.add_all(assertions)
        self.db.commit()

        first = list_assertions(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            page=1,
            page_size=10,
            graph_id=GRAPH_ID,
        )
        self.assertEqual(len(first["entries"]), 10)
        self.assertTrue(first["next_cursor"])
        second = list_assertions(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            page=1,
            page_size=10,
            graph_id=GRAPH_ID,
            cursor=first["next_cursor"],
        )
        self.assertEqual(len(second["entries"]), 10)
        self.assertFalse(
            {item["id"] for item in first["entries"]}
            & {item["id"] for item in second["entries"]}
        )
        with self.assertRaises(ValueError):
            list_assertions(
                self.db,
                space_id=SPACE_ID,
                viewer=VIEWER,
                page=1,
                page_size=10,
                graph_id=GRAPH_ID,
                start_at=T0,
                end_at=T0 + timedelta(days=400),
            )

    def test_revision_history_is_paginated(self) -> None:
        assertion = self._assertion(
            key="revision-pages",
            valid_from=T0,
            valid_to=T1,
        )
        for index in range(45):
            assertion.valid_to = T1 + timedelta(minutes=index)
            assertion.version += 1
            record_fact_revision(
                self.db,
                target=assertion,
                change_type="correct_time",
                changed_fields=("valid_to",),
                changed_by=VIEWER.subject,
                change_reason=f"第 {index + 1} 次修订",
                initial=index == 0,
            )
        self.db.commit()

        first = fact_revisions(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            target_type="assertion",
            target_id=assertion.id,
            graph_id=GRAPH_ID,
            page=1,
            page_size=20,
            include_snapshots=False,
        )
        self.assertEqual(len(first["revisions"]), 20)
        self.assertEqual(first["total"], 45)
        self.assertTrue(first["next_cursor"])
        second = fact_revisions(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            target_type="assertion",
            target_id=assertion.id,
            graph_id=GRAPH_ID,
            page=1,
            page_size=20,
            cursor=first["next_cursor"],
            include_snapshots=False,
        )
        self.assertEqual(len(second["revisions"]), 20)
        self.assertNotIn("before_snapshot", second["revisions"][0])

    def test_chunking_has_hard_limit_and_reports_truncation(self) -> None:
        text = "。".join(f"第{index}段报文内容" for index in range(200))
        parsed = ParsedDocument(
            text=text,
            media_type="text/plain",
            page_count=1,
            blocks=[
                TextBlock(
                    start=0,
                    end=len(text),
                    page=1,
                    paragraph=1,
                )
            ],
        )
        chunks = segment_document(
            parsed,
            max_chars=200,
            overlap_chars=0,
            max_chunks=4,
        )
        self.assertEqual(len(chunks), 4)
        self.assertTrue(chunks[-1].metadata.get("document_truncated"))

    def test_timeline_contract_fields_and_http_window_error(self) -> None:
        self._assertion(
            key="timeline-contract",
            valid_from=T0,
            valid_to=T1,
        )
        payload = timeline(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id=GRAPH_ID,
            page=1,
            page_size=1,
            limit=1,
        )
        self.assertEqual(payload["page"], 1)
        self.assertEqual(payload["page_size"], 1)
        self.assertEqual(payload["limit"], 1)
        self.assertIn("truncated", payload)
        self.assertIn("window_truncated", payload)

        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=True,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        client = TestClient(app)
        point_response = client.get(
            "/api/report-graph/timeline",
            params={"at": (T0 + timedelta(minutes=10)).isoformat()},
        )
        interval_response = client.get(
            "/api/report-graph/timeline",
            params={
                "start_at": T0.isoformat(),
                "end_at": T1.isoformat(),
            },
        )
        history_response = client.get(
            "/api/report-graph/timeline",
            params={
                "start_at": T0.isoformat(),
                "end_at": T1.isoformat(),
                "include_history": True,
            },
        )
        response = client.get(
            "/api/report-graph/timeline",
            params={
                "start_at": T0.isoformat(),
                "end_at": (T0 + timedelta(days=400)).isoformat(),
            },
        )
        self.assertEqual(point_response.status_code, 200, point_response.text)
        self.assertEqual(interval_response.status_code, 200, interval_response.text)
        self.assertEqual(history_response.status_code, 200, history_response.text)
        self.assertEqual(
            history_response.json()["query"]["perspective"],
            "current",
        )
        self.assertEqual(response.status_code, 400, response.text)

    def test_timeline_pagination_reports_total_and_does_not_skip_assertions(
        self,
    ) -> None:
        first_assertion = self._assertion(
            key="timeline-page-1",
            valid_from=T0,
            valid_to=T1,
        )
        second_assertion = self._assertion(
            key="timeline-page-2",
            valid_from=T1,
            valid_to=T2,
        )

        first_page = timeline(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id=GRAPH_ID,
            page=1,
            page_size=1,
            limit=1,
        )
        second_page = timeline(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id=GRAPH_ID,
            page=2,
            page_size=1,
            limit=1,
        )

        self.assertEqual(first_page["total"], 2)
        self.assertTrue(first_page["next_cursor"])
        first_ids = {item["id"] for item in first_page["entries"]}
        second_ids = {item["id"] for item in second_page["entries"]}
        self.assertEqual(
            first_ids | second_ids,
            {first_assertion.id, second_assertion.id},
        )
        self.assertFalse(first_ids & second_ids)

    def test_timeline_excludes_untimed_items_from_total_and_pages(self) -> None:
        assertion = self._assertion(
            key="timeline-timed",
            valid_from=T0,
            valid_to=T1,
        )
        self._assertion(
            key="timeline-untimed",
            valid_from=None,
            valid_to=None,
            validity_state="unknown",
        )
        self.db.add(
            ReportEvent(
                id="timeline-untimed-event",
                space_id=SPACE_ID,
                graph_id=GRAPH_ID,
                event_type="exercise",
                title="无时间事件",
                time_start=None,
                time_end=None,
                participant_entity_ids=[self.subject.id],
                status="active",
                review_status="approved",
                confidence=0.9,
            )
        )
        self.db.commit()

        first_page = timeline(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id=GRAPH_ID,
            page=1,
            page_size=1,
            limit=1,
        )
        second_page = timeline(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id=GRAPH_ID,
            page=2,
            page_size=1,
            limit=1,
        )

        self.assertEqual(first_page["total"], 1)
        self.assertEqual(
            [item["id"] for item in first_page["entries"]],
            [assertion.id],
        )
        self.assertFalse(first_page["next_cursor"])
        self.assertEqual(second_page["entries"], [])

    def test_subgraph_enforces_max_nodes_and_returns_revision_fields(self) -> None:
        assertion = self._assertion(
            key="graph-contract",
            valid_from=T0,
            valid_to=T1,
        )
        revision = record_fact_revision(
            self.db,
            target=assertion,
            change_type="initial",
            changed_fields=("valid_from", "valid_to"),
            changed_by="system",
            change_reason="首次抽取",
            initial=True,
        )
        self.db.commit()
        payload = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=self.subject.id,
            graph_id=GRAPH_ID,
            max_nodes=2,
            page_size=100,
            at=T0 + timedelta(minutes=10),
        )
        self.assertLessEqual(len(payload["nodes"]), 2)
        self.assertEqual(payload["max_nodes"], 2)
        self.assertEqual(
            payload["query"]["at"],
            (T0 + timedelta(minutes=10)).isoformat(),
        )
        edge = next(
            item
            for item in payload["edges"]
            if item.get("assertion_id") == assertion.id
        )
        self.assertEqual(edge["revision_no"], revision.revision_no)
        self.assertEqual(edge["change_type"], "initial")
        self.assertIn("changed_fields", edge)
        self.assertIn("asserted_at", edge)
        self.assertIn("superseded_at", edge)
        self.assertIn("evidence_ids", edge)

    def test_graph_overview_bounds_event_context_scan(self) -> None:
        self._assertion(
            key="event-context-bound",
            valid_from=T0,
            valid_to=T1,
        )
        self._event(event_id="event-context-1", title="事件一")
        self._event(event_id="event-context-2", title="事件二")
        for index in range(5):
            ghost = self._event(
                event_id=f"event-irrelevant-{index}",
                title=f"无关事件{index}",
            )
            ghost.participant_entity_ids = [f"ghost-{index}"]
            ghost.updated_at = datetime.now(UTC) + timedelta(days=1)
        self.db.commit()

        with patch(
            "app.report_graph.repository.GRAPH_OVERVIEW_EVENT_LIMIT",
            1,
        ):
            payload = graph_overview(
                self.db,
                space_id=SPACE_ID,
                viewer=VIEWER,
                graph_id=GRAPH_ID,
                max_nodes=20,
            )

        self.assertTrue(payload["scan_limit_hit"])
        self.assertTrue(payload["truncated"])
        self.assertEqual(payload["limits"]["events"], 1)
        event_node_ids = {
            item["id"] for item in payload["nodes"] if item.get("kind") == "event"
        }
        self.assertTrue(
            event_node_ids.intersection({"event-context-1", "event-context-2"})
        )
        self.assertFalse(
            any(item.startswith("event-irrelevant-") for item in event_node_ids)
        )

    def test_graph_overview_pagination_keeps_every_seed_node(self) -> None:
        run = self.db.scalar(select(ExtractionRun).limit(1))
        self.assertIsNotNone(run)
        created_entity_ids: set[str] = set()
        for index in range(3):
            entity = Entity(
                space_id=SPACE_ID,
                graph_id=GRAPH_ID,
                entity_type="Equipment",
                canonical_name=f"军舰{index}",
                canonical_key=f"equipment-page-{index}",
                status="active",
                review_status="approved",
                confidence=1.0,
            )
            self.db.add(entity)
            self.db.flush()
            created_entity_ids.add(entity.id)
            self.db.add(
                Assertion(
                    space_id=SPACE_ID,
                    graph_id=GRAPH_ID,
                    subject_entity_id=entity.id,
                    predicate_id=self.predicate.id,
                    object_entity_id=self.object.id,
                    extraction_run_id=run.id,
                    report_version_id=self.version.id,
                    valid_from=T0,
                    valid_to=T1,
                    occurred_at=T0,
                    validity_state="closed",
                    time_precision="range",
                    time_granularity="range",
                    status="published",
                    confidence=1.0,
                    assertion_key=f"page-seed-{index}",
                    fact_key=f"page-seed-{index}",
                )
            )
        self.db.commit()

        first = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id=GRAPH_ID,
            max_nodes=2,
            page=1,
            page_size=100,
        )
        second = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id=GRAPH_ID,
            max_nodes=2,
            page=2,
            page_size=100,
        )

        self.assertEqual(first["page_size"], 2)
        self.assertEqual(first["total_nodes"], 4)
        self.assertEqual(first["total_pages"], 2)
        self.assertTrue(first["has_next"])
        self.assertFalse(second["has_next"])
        self.assertEqual(
            set(first["seed_node_ids"]) & set(second["seed_node_ids"]),
            set(),
        )
        self.assertEqual(
            set(first["seed_node_ids"]) | set(second["seed_node_ids"]),
            {self.object.id, *created_entity_ids},
        )
        self.assertTrue(
            set(first["seed_node_ids"]).issubset(
                {node["id"] for node in first["nodes"]}
            )
        )
        self.assertTrue(
            set(second["seed_node_ids"]).issubset(
                {node["id"] for node in second["nodes"]}
            )
        )
        self.assertGreater(first["rendered_node_count"], first["max_nodes"])
        for page in (first, second):
            node_ids = {node["id"] for node in page["nodes"]}
            self.assertGreaterEqual(
                len(page["edges"]),
                len(page["seed_node_ids"]),
            )
            for edge in page["edges"]:
                self.assertIn(edge["source"], node_ids)
                self.assertTrue(
                    not edge["target"] or edge["target"] in node_ids
                )

    def test_graph_views_keep_event_entities_used_as_relation_endpoints(self) -> None:
        run = self.db.scalar(select(ExtractionRun).limit(1))
        self.assertIsNotNone(run)
        event_entity = Entity(
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            entity_type="Event",
            canonical_name="实弹射击",
            canonical_key="event-endpoint",
            status="active",
            review_status="approved",
            confidence=0.99,
        )
        self.db.add(event_entity)
        self.db.flush()
        for index, (subject_id, object_id) in enumerate(
            (
                (self.subject.id, event_entity.id),
                (event_entity.id, self.object.id),
            )
        ):
            self.db.add(
                Assertion(
                    space_id=SPACE_ID,
                    graph_id=GRAPH_ID,
                    subject_entity_id=subject_id,
                    predicate_id=self.predicate.id,
                    object_entity_id=object_id,
                    extraction_run_id=run.id,
                    report_version_id=self.version.id,
                    valid_from=T0,
                    valid_to=T1,
                    occurred_at=T0,
                    validity_state="closed",
                    time_precision="range",
                    time_granularity="range",
                    status="published",
                    confidence=1.0,
                    assertion_key=f"event-endpoint-{index}",
                    fact_key=f"event-endpoint-{index}",
                )
            )
        self.db.commit()

        overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id=GRAPH_ID,
            max_nodes=20,
            include_events=False,
        )
        overview_nodes = {node["id"]: node for node in overview["nodes"]}
        self.assertEqual(overview_nodes[event_entity.id]["kind"], "entity")
        self.assertEqual(
            overview_nodes[event_entity.id]["entity_type"],
            "Event",
        )
        self.assertTrue(
            {self.subject.id, event_entity.id, self.object.id}.issubset(
                overview_nodes
            )
        )
        self.assertTrue(
            any(
                edge["source"] == self.subject.id
                and edge["target"] == event_entity.id
                for edge in overview["edges"]
            )
        )
        self.assertTrue(
            any(
                edge["source"] == event_entity.id
                and edge["target"] == self.object.id
                for edge in overview["edges"]
            )
        )

        neighborhood = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=self.subject.id,
            graph_id=GRAPH_ID,
            hops=2,
            max_nodes=20,
        )
        self.assertIn(
            event_entity.id,
            {node["id"] for node in neighborhood["nodes"]},
        )
        self.assertGreaterEqual(len(neighborhood["edges"]), 2)

    def test_startup_upgrade_adds_temporal_columns_and_revision_table(self) -> None:
        engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        try:
            with engine.begin() as connection:
                connection.execute(
                    text(
                        "CREATE TABLE report_graph_assertion ("
                        "id VARCHAR(32) PRIMARY KEY, "
                        "space_id VARCHAR(64) NOT NULL, "
                        "graph_id VARCHAR(32) NOT NULL DEFAULT 'default', "
                        "assertion_key VARCHAR(64) NOT NULL, "
                        "fact_key VARCHAR(64) NOT NULL DEFAULT '', "
                        "created_at DATETIME NOT NULL)"
                    )
                )
                connection.execute(
                    text(
                        "CREATE TABLE report_graph_event ("
                        "id VARCHAR(32) PRIMARY KEY, "
                        "space_id VARCHAR(64) NOT NULL, "
                        "graph_id VARCHAR(32) NOT NULL DEFAULT 'default', "
                        "created_at DATETIME NOT NULL)"
                    )
                )
            create_space_schema(engine)
            _ensure_report_graph_columns(engine)
            inspector = inspect(engine)
            assertion_columns = {
                item["name"] for item in inspector.get_columns("report_graph_assertion")
            }
            event_columns = {
                item["name"] for item in inspector.get_columns("report_graph_event")
            }
            self.assertTrue(
                {
                    "revision_no",
                    "validity_state",
                    "time_precision",
                    "asserted_at",
                    "superseded_at",
                }.issubset(assertion_columns)
            )
            self.assertTrue(
                {
                    "revision_no",
                    "validity_state",
                    "time_precision",
                    "asserted_at",
                    "superseded_at",
                }.issubset(event_columns)
            )
            self.assertTrue(inspector.has_table("report_graph_fact_revision"))
        finally:
            engine.dispose()

    def test_startup_upgrade_backfills_missing_revision_snapshot(self) -> None:
        assertion = self._assertion(
            key="startup-backfill",
            valid_from=T0,
            valid_to=T1,
        )
        _ensure_report_graph_columns(self.engine)
        self.db.expire_all()
        revision = self.db.scalar(
            select(FactRevision).where(
                FactRevision.target_type == "assertion",
                FactRevision.target_id == assertion.id,
            )
        )
        self.assertIsNotNone(revision)
        assert revision is not None
        self.assertEqual(revision.change_type, "backfill")
        self.assertEqual(revision.after_snapshot["id"], assertion.id)

    def test_incremental_004_has_alter_table_create_index_and_backfill(self) -> None:
        sql = (
            Path(__file__).resolve().parents[1]
            / "migrations"
            / "report_graph"
            / "004-temporal-facts-and-revisions.sql"
        ).read_text(encoding="utf-8")
        self.assertIn("ALTER TABLE report_graph_assertion", sql)
        self.assertIn("ALTER TABLE report_graph_event", sql)
        self.assertIn(
            "CREATE TABLE IF NOT EXISTS report_graph_fact_revision",
            sql,
        )
        self.assertIn("ix_report_graph_fact_revision_target", sql)
        self.assertIn("INSERT IGNORE INTO report_graph_fact_revision", sql)
        self.assertIn("'backfill'", sql)

    def test_graph_as_of_uses_historical_revision_snapshot(self) -> None:
        assertion = self._assertion(
            key="graph-as-of",
            valid_from=T1,
            valid_to=T2,
        )
        record_fact_revision(
            self.db,
            target=assertion,
            change_type="initial",
            changed_fields=("valid_from", "valid_to"),
            changed_by="system",
            change_reason="首次抽取",
            asserted_at=T0,
            initial=True,
        )
        alternate_predicate = Predicate(
            space_id=SPACE_ID,
            canonical_name="驶离",
            review_status="approved",
        )
        self.db.add(alternate_predicate)
        self.db.flush()
        assertion.valid_from = T2
        assertion.valid_to = T3
        assertion.occurred_at = T2
        assertion.predicate_id = alternate_predicate.id
        assertion.modality = "denied"
        assertion.confidence = 0.2
        assertion.version += 1
        record_fact_revision(
            self.db,
            target=assertion,
            change_type="correct_time",
            changed_fields=("valid_from", "valid_to"),
            changed_by="system",
            change_reason="后续修正",
            asserted_at=T2,
        )
        self.db.commit()

        payload = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=self.subject.id,
            graph_id=GRAPH_ID,
            max_nodes=5,
            as_of_system_time=T1,
        )
        edge = next(
            item
            for item in payload["edges"]
            if item.get("assertion_id") == assertion.id
        )
        self.assertEqual(edge["valid_from"], T1.isoformat())
        self.assertEqual(edge["valid_to"], T2.isoformat())
        self.assertEqual(edge["change_type"], "initial")
        self.assertEqual(edge["predicate_id"], self.predicate.id)
        self.assertEqual(edge["label"], "停靠")
        self.assertEqual(edge["modality"], "actual")
        self.assertEqual(edge["confidence"], 1.0)
        self.assertEqual(edge["kind"], "direct")
        overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id=GRAPH_ID,
            max_nodes=5,
            as_of_system_time=T1,
        )
        overview_edge = next(
            item
            for item in overview["edges"]
            if item.get("assertion_id") == assertion.id
        )
        self.assertEqual(overview_edge["valid_from"], T1.isoformat())
        self.assertEqual(overview_edge["change_type"], "initial")
        self.assertEqual(overview_edge["predicate_id"], self.predicate.id)
        self.assertEqual(overview_edge["label"], "停靠")
        self.assertEqual(overview_edge["modality"], "actual")
        self.assertEqual(overview_edge["confidence"], 1.0)

    def test_historical_graph_nodes_include_revision_identity(self) -> None:
        event = self._event(event_id="node-revision-event", title="原事件")
        run = self.db.scalar(select(ExtractionRun).limit(1))
        self.assertIsNotNone(run)
        assertion = Assertion(
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            subject_entity_id=self.subject.id,
            predicate_id=self.predicate.id,
            event_id=event.id,
            extraction_run_id=run.id,
            report_version_id=self.version.id,
            occurred_at=event.time_start,
            valid_from=event.time_start,
            valid_to=event.time_end,
            validity_state="closed",
            time_precision="range",
            status="published",
            confidence=0.9,
            assertion_key="node-revision-assertion",
            fact_key="node-revision-fact",
        )
        self.db.add(assertion)
        self.db.commit()
        event_revision = record_fact_revision(
            self.db,
            target=event,
            change_type="initial",
            changed_fields=("title",),
            changed_by="system",
            change_reason="首次抽取",
            report_version_id=self.version.id,
            asserted_at=T0,
            initial=True,
        )
        assertion_revision = record_fact_revision(
            self.db,
            target=assertion,
            change_type="initial",
            changed_fields=("event_id",),
            changed_by="system",
            change_reason="首次抽取",
            asserted_at=T0,
            initial=True,
        )
        event.title = "修正后事件"
        event.version += 1
        record_fact_revision(
            self.db,
            target=event,
            change_type="correct_type",
            changed_fields=("title",),
            changed_by=VIEWER.subject,
            change_reason="修正事件",
            report_version_id=self.version.id,
            asserted_at=T2,
        )
        self.db.commit()

        graph = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=self.subject.id,
            graph_id=GRAPH_ID,
            as_of_system_time=T1,
            max_nodes=10,
        )
        event_node = next(item for item in graph["nodes"] if item["id"] == event.id)
        self.assertEqual(event_node["revision_id"], event_revision.id)
        self.assertEqual(event_node["revision_no"], 1)

        overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id=GRAPH_ID,
            as_of_system_time=T1,
            mode="evidence",
            evidence_depth="assertion",
            max_nodes=20,
        )
        assertion_node = next(
            item for item in overview["nodes"] if item["id"] == assertion.id
        )
        self.assertEqual(
            assertion_node["revision_id"],
            assertion_revision.id,
        )
        self.assertEqual(assertion_node["revision_no"], 1)

    def test_graph_keeps_conflicting_source_stances_as_parallel_edges(self) -> None:
        own = self._assertion(
            key="conflict-own",
            valid_from=T0,
            valid_to=T1,
        )
        other = self._assertion(
            key="conflict-other",
            valid_from=T0,
            valid_to=T1,
        )
        own.source_stance = "own_assessment"
        own.modality = "actual"
        other.source_stance = "reported_by_other"
        other.modality = "reported"
        self.db.commit()
        payload = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=self.subject.id,
            graph_id=GRAPH_ID,
            max_nodes=5,
            at=T0 + timedelta(minutes=10),
        )
        parallel = [
            item
            for item in payload["edges"]
            if item.get("assertion_id") in {own.id, other.id}
        ]
        self.assertEqual(len(parallel), 2)
        self.assertEqual(
            {item["source_stance"] for item in parallel},
            {"own_assessment", "reported_by_other"},
        )
        self.assertEqual(
            len({item["assertion_key"] for item in parallel}),
            2,
        )

    def test_timeline_total_is_true_total_beyond_one_hundred_items(self) -> None:
        run = self.db.scalar(select(ExtractionRun).limit(1))
        self.assertIsNotNone(run)
        self.db.add_all(
            [
                Assertion(
                    space_id=SPACE_ID,
                    graph_id=GRAPH_ID,
                    subject_entity_id=self.subject.id,
                    predicate_id=self.predicate.id,
                    object_entity_id=self.object.id,
                    extraction_run_id=run.id,
                    report_version_id=self.version.id,
                    valid_from=T0 + timedelta(seconds=index),
                    valid_to=T0 + timedelta(seconds=index + 30),
                    occurred_at=T0 + timedelta(seconds=index),
                    validity_state="closed",
                    time_precision="range",
                    time_granularity="range",
                    status="published",
                    confidence=1.0,
                    assertion_key=f"timeline-{index}",
                    fact_key=f"timeline-{index}",
                )
                for index in range(125)
            ]
        )
        self.db.commit()
        first = timeline(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id=GRAPH_ID,
            page=1,
            page_size=20,
        )
        self.assertEqual(len(first["entries"]), 20)
        self.assertEqual(first["total"], 125)
        self.assertTrue(first["next_cursor"])
        second = timeline(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id=GRAPH_ID,
            cursor=first["next_cursor"],
            page_size=20,
        )
        self.assertEqual(len(second["entries"]), 20)
        self.assertFalse(
            {item["id"] for item in first["entries"]}
            & {item["id"] for item in second["entries"]}
        )

    def test_relation_snapshot_contains_complete_business_fields(self) -> None:
        assertion = self._assertion(
            key="snapshot-complete",
            valid_from=T0,
            valid_to=T1,
        )
        assertion.speaker_entity_id = self.object.id
        assertion.support_count = 3
        assertion.contradict_count = 2
        self.db.add(
            AssertionRole(
                assertion_id=assertion.id,
                role_name="destination",
                entity_id=self.object.id,
                value={"source": "test"},
            )
        )
        self.db.commit()
        revision = record_fact_revision(
            self.db,
            target=assertion,
            change_type="initial",
            changed_fields=("roles",),
            changed_by="system",
            change_reason="首次抽取",
            initial=True,
        )
        self.db.commit()
        history = fact_revisions(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            target_type="assertion",
            target_id=assertion.id,
            graph_id=GRAPH_ID,
        )
        snapshot = history["revisions"][-1]["after_snapshot"]
        self.assertEqual(snapshot["speaker_entity_id"], self.object.id)
        self.assertEqual(snapshot["support_count"], 3)
        self.assertEqual(snapshot["contradict_count"], 2)
        self.assertEqual(snapshot["fact_key"], assertion.fact_key)
        self.assertEqual(snapshot["assertion_key"], assertion.assertion_key)
        self.assertEqual(snapshot["roles"][0]["role_name"], "destination")
        self.assertEqual(history["revisions"][-1]["id"], revision.id)

    def test_relation_correction_rebuilds_stable_keys(self) -> None:
        assertion = self._assertion(
            key="rebuild-keys",
            valid_from=T0,
            valid_to=T1,
        )
        old_fact_key = assertion.fact_key
        old_assertion_key = assertion.assertion_key
        decide_review(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            viewer=VIEWER,
            payload=ReviewRequest(
                target_type="assertion",
                target_id=assertion.id,
                decision="correct_direction",
                reason="修正关系方向",
            ),
        )
        self.db.refresh(assertion)
        self.assertNotEqual(assertion.fact_key, old_fact_key)
        self.assertNotEqual(assertion.assertion_key, old_assertion_key)
        self.assertTrue(assertion.relation_role_digest)

    def test_event_withdraw_uses_withdrawn_status_and_revision(self) -> None:
        event = self._event(event_id="withdraw-event", title="待撤回事件")
        run = self.db.scalar(select(ExtractionRun).limit(1))
        self.assertIsNotNone(run)
        self.db.add(
            Assertion(
                space_id=SPACE_ID,
                graph_id=GRAPH_ID,
                subject_entity_id=self.subject.id,
                predicate_id=self.predicate.id,
                event_id=event.id,
                extraction_run_id=run.id,
                report_version_id=self.version.id,
                occurred_at=event.time_start,
                valid_from=event.time_start,
                valid_to=event.time_end,
                validity_state="closed",
                time_precision="range",
                status="published",
                confidence=0.9,
                assertion_key="withdraw-event-assertion",
                fact_key="withdraw-event-fact",
            )
        )
        self.db.commit()
        record_fact_revision(
            self.db,
            target=event,
            change_type="initial",
            changed_fields=("title",),
            changed_by="system",
            change_reason="首次抽取",
            report_version_id=self.version.id,
            initial=True,
        )
        self.db.commit()
        response = decide_review(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            viewer=VIEWER,
            payload=ReviewRequest(
                target_type="event",
                target_id=event.id,
                decision="withdraw",
                reason="复核后撤回",
            ),
        )
        self.db.expire_all()
        stored = self.db.get(ReportEvent, event.id)
        self.assertEqual(stored.status, "withdrawn")
        self.assertEqual(stored.review_status, "withdrawn")
        history = fact_revisions(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            target_type="event",
            target_id=event.id,
            graph_id=GRAPH_ID,
        )
        self.assertEqual(history["revisions"][-1]["change_type"], "withdraw")
        self.assertEqual(history["revisions"][-1]["id"], response["revision_id"])

    def test_cancel_and_recovery_are_explicit_full_restart_semantics(self) -> None:
        run = self.db.scalar(select(ExtractionRun).limit(1))
        self.assertIsNotNone(run)
        run.status = "queued"
        run.current_stage = "queued"
        self.db.commit()

        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=True,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        response = TestClient(app).post(
            f"/api/report-graph/runs/{run.id}/cancel",
            json={"reason": "任务不再需要"},
        )
        self.assertEqual(response.status_code, 200, response.text)
        payload = response.json()
        self.assertEqual(payload["status"], "cancelled")
        self.assertFalse(payload["checkpoint_resume"])
        self.assertEqual(payload["requeue_semantics"], "full_restart")

        run = self.db.get(type(run), run.id)
        self.assertIsNotNone(run)
        run.status = "running"
        run.current_stage = "extract_relations_events"
        run.model_version = "rules-report-extractor-v3"
        self.db.commit()
        recovered = recover_interrupted_extraction_runs(self.db)
        self.assertEqual(recovered, 1)
        self.db.refresh(run)
        self.assertEqual(run.status, "failed")
        self.assertIn("完整重新执行", run.error_message)
        self.assertFalse(
            run.stage_status["extract_relations_events"]["checkpoint_resume"]
        )

    def test_inferred_date_and_fuzzy_end_are_not_closed(self) -> None:
        day = parse_temporal_expression("2026年11月2日", T1)
        day_part = parse_temporal_expression("2026年11月2日凌晨", T1)
        fuzzy = parse_temporal_expression("持续约6小时", T1)
        exact = parse_temporal_expression("2026年11月2日05:30", T1)
        self.assertEqual(day.validity_state, "unknown")
        self.assertEqual(day_part.validity_state, "unknown")
        self.assertEqual(fuzzy.validity_state, "unknown")
        self.assertEqual(exact.validity_state, "closed")

    def test_event_type_search_and_source_text_chunk_range(self) -> None:
        event_a = self._event(event_id="event-type-a", title="演训A")
        other = self._event(event_id="event-type-b", title="演训B")
        other.event_type = "meeting"
        for event in (event_a, other):
            record_fact_revision(
                self.db,
                target=event,
                change_type="initial",
                report_version_id=self.version.id,
                initial=True,
            )
        run = self.db.scalar(select(ExtractionRun).limit(1))
        self.assertIsNotNone(run)
        for index, chunk_text in enumerate(("AAA", "BBB", "CCC")):
            self.db.add(
                ReportChunk(
                    space_id=SPACE_ID,
                    report_id=self.report.id,
                    report_version_id=self.version.id,
                    extraction_run_id=run.id,
                    chunk_index=index,
                    char_start=index * 3,
                    char_end=(index + 1) * 3,
                    text=chunk_text,
                    text_hash=f"{index:x}" * 64,
                )
            )
        self.db.commit()

        events = list_events(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            page=1,
            page_size=20,
            graph_id=GRAPH_ID,
            event_type="exercise",
        )
        self.assertEqual(
            {item["id"] for item in events["entries"]},
            {"event-type-a"},
        )
        for index in range(3):
            self._assertion(
                key=f"source-statement-{index}",
                valid_from=T0 + timedelta(minutes=index),
                valid_to=T1 + timedelta(minutes=index),
            )

        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=True,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        response = TestClient(app).get(
            f"/api/report-graph/reports/{self.report.id}/text",
            params={"chunk_start": 1, "chunk_limit": 1},
        )
        self.assertEqual(response.status_code, 200, response.text)
        payload = response.json()
        self.assertEqual(payload["text"], "BBB")
        self.assertEqual(payload["total_chunks"], 3)
        self.assertEqual(payload["returned_chunks"], 1)
        self.assertEqual(payload["next_chunk_start"], 2)
        capped = TestClient(app).get(
            f"/api/report-graph/reports/{self.report.id}/text",
            params={
                "chunk_start": 0,
                "chunk_limit": 1,
                "max_chars": 2,
            },
        )
        self.assertEqual(capped.status_code, 200, capped.text)
        self.assertEqual(capped.json()["text"], "AA")
        self.assertTrue(capped.json()["char_truncated"])
        self.assertEqual(capped.json()["next_chunk_start"], 0)
        self.assertEqual(capped.json()["next_char_offset"], 2)
        continuation = TestClient(app).get(
            f"/api/report-graph/reports/{self.report.id}/text",
            params={
                "chunk_start": capped.json()["next_chunk_start"],
                "chunk_limit": 1,
                "char_offset": capped.json()["next_char_offset"],
                "max_chars": 16,
            },
        )
        self.assertEqual(continuation.status_code, 200, continuation.text)
        self.assertEqual(continuation.json()["text"], "A")
        statements = TestClient(app).get(
            f"/api/report-graph/reports/{self.report.id}/source-statements",
            params={"page": 1, "page_size": 2},
        )
        self.assertEqual(statements.status_code, 200, statements.text)
        self.assertEqual(statements.json()["total"], 3)
        self.assertEqual(len(statements.json()["entries"]), 2)
        self.assertTrue(statements.json()["next_cursor"])

        legacy = TestClient(app).get(f"/api/report-graph/reports/{self.report.id}/text")
        self.assertEqual(legacy.status_code, 200, legacy.text)
        self.assertIn("AAA", legacy.json()["text"])
        self.assertIn("CCC", legacy.json()["text"])

    def test_data_asset_task_cancel_supports_running_and_requeue_semantics(
        self,
    ) -> None:
        run = self.db.scalar(select(ExtractionRun).limit(1))
        self.assertIsNotNone(run)
        run.status = "running"
        run.current_stage = "extract_relations_events"
        run.model_version = "rules-report-extractor-v3"
        self.db.commit()
        cancelled = cancel_no_agent_task(
            self.db,
            space_id=SPACE_ID,
            run_id=run.id,
            reason="兼容任务取消",
        )
        self.assertEqual(cancelled.status, "cancelling")
        self.assertTrue(
            cancelled.stage_status["cancellation"]["checkpoint_resume"] is False
        )
        cancelled.status = "cancelled"
        self.db.commit()
        requeued = prepare_resume_no_agent_task(
            self.db,
            space_id=SPACE_ID,
            run_id=run.id,
        )
        self.assertEqual(requeued.status, "queued")
        self.assertEqual(
            requeued.stage_status["requeue"]["execution_mode"],
            "full_restart",
        )
        self.assertFalse(requeued.stage_status["requeue"]["checkpoint_resume"])


if __name__ == "__main__":
    unittest.main()
