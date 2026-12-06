# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
import threading
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch
import sqlite3
from zoneinfo import ZoneInfo

from fastapi import FastAPI
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker
from starlette.testclient import TestClient

from app.database import get_db
from app.models import Base
from app.models import utc_now
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.document import parse_report_file, segment_document
from app.report_graph.evaluation import run_evaluation
from app.report_graph.extractor import StructuredModelExtractor, _repair_model_payload
from app.report_graph.graph_projection import (
    BKNRestGraphProjectionAdapter,
    InMemoryGraphProjectionAdapter,
    activate_projection_version,
    process_outbox,
    rebuild_projection,
    reconcile,
    replay_dead_letter,
    stage_projection_delta,
)
from app.report_graph.models import (
    Assertion,
    AssertionRelationMention,
    Entity,
    EntityMention,
    Evidence,
    ExtractionRun,
    GraphDeadLetter,
    GraphOutbox,
    GraphProjectionVersion,
    GraphSyncState,
    RelationMention,
    Report,
    ReportChunk,
    ReportEvent,
    ReportVersion,
)
from app.report_graph.repository import (
    decide_review,
    graph_overview,
    purge_orphan_graph_records,
)
from app.report_graph.router import _adapter, _report_extraction_guard, router
from app.report_graph.schemas import ReportIngestOptions, ReviewRequest
from app.report_graph.security import Viewer
from app.report_graph.service import create_report_run, process_extraction_run
from app.report_graph.temporal import parse_temporal_expression
from app.storage import storage


SPACE_ID = "default"
VIEWER = Viewer(subject="analyst-1", is_admin=False, trace_id="trace-report-graph")
ANCHOR = datetime(2026, 12, 4, 9, 30, tzinfo=ZoneInfo("Asia/Shanghai"))
SAMPLE_TEXT = (
    "2026年12月3日凌晨，东海舰队下辖第3驱逐舰支队，驻泊在宁波基地。"
    "张三于2026年12月3日调往东海舰队。"
).encode("utf-8")


class ReportGraphTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        database_path = Path(self.temporary_directory.name) / "report-graph.db"
        self.engine = create_engine(
            f"sqlite+pysqlite:///{database_path.as_posix()}",
            connect_args={"check_same_thread": False},
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(
            bind=self.engine,
            expire_on_commit=False,
        )
        self.db = self.factory()
        self.storage_values: dict[str, bytes] = {}

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()
        self.temporary_directory.cleanup()

    def ingest(
        self,
        *,
        content: bytes = SAMPLE_TEXT,
        title: str = "东海方向情况通报",
        graph_id: str = "default",
    ):
        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://{len(self.storage_values) + 1}"
            self.storage_values[uri] = content
            return uri

        with (
            patch.object(storage, "save_bytes", side_effect=save_bytes),
            patch.object(
                storage,
                "read_bytes",
                side_effect=lambda uri: self.storage_values[uri],
            ),
        ):
            created = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report.txt",
                content=content,
                options=ReportIngestOptions(
                    title=title,
                    graph_id=graph_id,
                    report_type="intelligence",
                    issuer="东海舰队",
                    issued_at=ANCHOR,
                    received_at=ANCHOR,
                    classification="secret",
                    security_scope="east",
                ),
                viewer=VIEWER,
            )
            return process_extraction_run(
                self.db,
                run_id=created.run.id,
                space_id=SPACE_ID,
            )

    def test_document_parse_and_segment_preserve_offsets(self) -> None:
        parsed = parse_report_file("report.txt", SAMPLE_TEXT)
        chunks = segment_document(parsed)
        self.assertGreaterEqual(len(chunks), 1)
        self.assertGreaterEqual(parsed.page_count, 1)
        self.assertIn("东海舰队", parsed.text)
        for chunk in chunks:
            self.assertEqual(
                chunk.text,
                parsed.text[chunk.char_start : chunk.char_end],
            )
            self.assertEqual(len(chunk.text_hash), 64)

    def test_model_payload_repair_drops_only_invalid_relations(self) -> None:
        payload = {
            "mentions": [
                {
                    "mention_id": "m1",
                    "surface": "海锋一号",
                    "evidence": {
                        "quote": "海锋一号",
                        "char_start": 1,
                        "char_end": 5,
                    },
                },
                {
                    "mention_id": "m2",
                    "surface": "东岸甲训练港",
                    "evidence": {
                        "quote": "东岸甲训练港",
                        "char_start": 7,
                        "char_end": 13,
                    },
                },
            ],
            "relations": [
                {
                    "relation_id": "r1",
                    "subject_mention_id": "m1",
                    "object_mention_id": "m2",
                    "predicate_raw": "离开",
                    "evidence": {
                        "quote": "离开",
                        "char_start": 4,
                        "char_end": 6,
                    },
                },
                {
                    "relation_id": "r2",
                    "subject_mention_id": "m1",
                    "object_mention_id": "m1",
                    "predicate_raw": "离开",
                    "roles": {},
                    "evidence": {
                        "quote": "离开",
                        "char_start": 4,
                        "char_end": 6,
                    },
                },
                {
                    "relation_id": "r3",
                    "subject_mention_id": "m1",
                    "object_mention_id": "missing",
                    "predicate_raw": "离开",
                    "evidence": {
                        "quote": "离开",
                        "char_start": 4,
                        "char_end": 6,
                    },
                },
            ],
            "events": [
                {
                    "event_id": "e1",
                    "relation_ids": ["r1", "r2", "r3"],
                    "participant_mention_ids": ["m1", "missing"],
                }
            ],
        }

        repaired = _repair_model_payload(
            payload,
            "海锋一号离开东岸甲训练港",
        )

        self.assertEqual(
            [item["relation_id"] for item in repaired["relations"]],
            ["r1"],
        )
        self.assertEqual(repaired["mentions"][0]["evidence"]["char_start"], 0)
        self.assertEqual(repaired["mentions"][0]["evidence"]["char_end"], 4)
        self.assertEqual(repaired["events"][0]["relation_ids"], ["r1"])
        self.assertEqual(repaired["events"][0]["participant_mention_ids"], ["m1"])

    def test_model_event_without_relation_uses_chunk_evidence(self) -> None:
        text = "2026年12月6日，海锋一号巡逻。"
        parsed = parse_report_file("report.txt", text.encode("utf-8"))
        chunk = segment_document(parsed)[0]
        payload = {
            "mentions": [
                {
                    "mention_id": "m1",
                    "surface": "海锋一号",
                    "candidate_type": "Equipment",
                    "candidate_types": ["Equipment"],
                    "attributes": {},
                    "evidence": {
                        "quote": "海锋一号",
                        "char_start": text.index("海锋一号"),
                        "char_end": text.index("海锋一号") + 4,
                    },
                    "confidence": 0.9,
                }
            ],
            "relations": [],
            "events": [
                {
                    "event_id": "e1",
                    "event_type": "patrol",
                    "title": "海锋一号巡逻",
                    "participant_mention_ids": ["m1"],
                    "relation_ids": [],
                    "attributes": {},
                    "confidence": 0.9,
                }
            ],
        }

        bundle = StructuredModelExtractor(lambda _text, _schema: payload).extract(chunk)

        self.assertEqual(len(bundle.events), 1)
        self.assertTrue(bundle.events[0].evidence.quote)

    def test_extraction_guard_serializes_same_graph_runs(self) -> None:
        result = self.ingest()
        active = 0
        max_active = 0
        state_lock = threading.Lock()

        def worker() -> None:
            nonlocal active, max_active
            db = self.factory()
            try:
                with _report_extraction_guard(
                    db,
                    space_id=SPACE_ID,
                    run_id=result.run.id,
                ):
                    with state_lock:
                        active += 1
                        max_active = max(max_active, active)
                    time.sleep(0.02)
                    with state_lock:
                        active -= 1
            finally:
                db.close()

        threads = [threading.Thread(target=worker) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(max_active, 1)

    def test_report_timeline_route_uses_relational_query(self) -> None:
        result = self.ingest()
        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=False,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        response = TestClient(app).get(
            f"/api/report-graph/reports/{result.report.id}/timeline"
        )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertGreater(response.json()["total"], 0)

    def test_report_source_text_route_reconstructs_full_parsed_text(self) -> None:
        result = self.ingest()
        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=False,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        response = TestClient(app).get(
            f"/api/report-graph/reports/{result.report.id}/text"
        )
        self.assertEqual(response.status_code, 200, response.text)
        payload = response.json()
        self.assertEqual(payload["report_id"], result.report.id)
        self.assertIn("东海舰队", payload["text"])
        self.assertEqual(payload["page_count"], 1)
        self.assertFalse(payload["ocr_used"])

    def test_delete_report_route_cascades_and_queues_projection_deletes(self) -> None:
        result = self.ingest()
        report_id = result.report.id
        source_uri = result.report.source_uri
        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=False,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        with (
            patch(
                "app.report_graph.router._sync_projection_now",
                return_value=SimpleNamespace(
                    processed=1,
                    succeeded=1,
                    skipped=0,
                    failed=0,
                    dead_lettered=0,
                ),
            ),
            patch.object(storage, "delete") as delete_storage,
        ):
            response = TestClient(app).delete(f"/api/report-graph/reports/{report_id}")

        self.assertEqual(response.status_code, 200, response.text)
        payload = response.json()
        self.assertEqual(payload["deleted_report_id"], report_id)
        self.assertGreater(payload["projection_deletes"], 0)
        self.assertEqual(payload["storage_errors"], [])
        delete_storage.assert_called_once_with(source_uri)

        self.db.expire_all()
        self.assertIsNone(self.db.get(Report, report_id))
        for model in (
            ReportVersion,
            ExtractionRun,
            ReportChunk,
            Evidence,
            EntityMention,
            RelationMention,
            Assertion,
            ReportEvent,
        ):
            count = self.db.scalar(select(func.count()).select_from(model))
            self.assertEqual(count, 0, model.__tablename__)
        self.assertEqual(self.db.scalar(select(func.count()).select_from(Entity)), 0)
        operations = set(self.db.scalars(select(GraphOutbox.operation)).all())
        self.assertIn("delete", operations)
        overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            mode="canonical",
            include_unreviewed=True,
        )
        self.assertEqual(overview["nodes"], [])
        self.assertEqual(overview["edges"], [])

    def test_delete_report_preserves_entities_shared_with_another_report(self) -> None:
        first = self.ingest()
        first_entity_ids = {
            item.entity_id
            for item in self.db.scalars(
                select(EntityMention).where(
                    EntityMention.report_id == first.report.id,
                    EntityMention.entity_id.is_not(None),
                )
            ).all()
        }
        second = self.ingest(
            content=SAMPLE_TEXT + "另有补给舰向东南方向移动。".encode("utf-8"),
            title="东海方向续报",
        )
        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=False,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        with (
            patch(
                "app.report_graph.router._sync_projection_now",
                return_value=SimpleNamespace(
                    processed=1,
                    succeeded=1,
                    skipped=0,
                    failed=0,
                    dead_lettered=0,
                ),
            ),
            patch.object(storage, "delete"),
        ):
            response = TestClient(app).delete(
                f"/api/report-graph/reports/{first.report.id}"
            )

        self.assertEqual(response.status_code, 200, response.text)
        self.db.expire_all()
        self.assertIsNone(self.db.get(Report, first.report.id))
        self.assertIsNotNone(self.db.get(Report, second.report.id))
        remaining_entity_ids = {
            item.entity_id
            for item in self.db.scalars(
                select(EntityMention).where(
                    EntityMention.report_id == second.report.id,
                    EntityMention.entity_id.is_not(None),
                )
            ).all()
        }
        self.assertTrue(first_entity_ids)
        self.assertTrue(first_entity_ids.issubset(remaining_entity_ids))
        overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            mode="canonical",
            include_unreviewed=True,
        )
        self.assertGreater(len(overview["nodes"]), 0)
        self.assertGreater(len(overview["edges"]), 0)

    def test_purge_orphan_graph_records_breaks_event_entity_cycles(self) -> None:
        entity = Entity(
            space_id=SPACE_ID,
            entity_type="Equipment",
            canonical_name="遗留测试装备",
            canonical_key="legacy-test-equipment",
            status="active",
            confidence=1.0,
        )
        self.db.add(entity)
        self.db.flush()
        event = ReportEvent(
            space_id=SPACE_ID,
            event_type="movement",
            title="遗留测试事件",
            participant_entity_ids=[entity.id],
        )
        self.db.add(event)
        self.db.commit()

        result = purge_orphan_graph_records(self.db, space_id=SPACE_ID)

        self.assertEqual(result["events"], 1)
        self.assertEqual(result["entities"], 1)
        self.assertIsNone(self.db.get(Entity, entity.id))
        self.assertIsNone(self.db.get(ReportEvent, event.id))

    def test_same_entity_name_is_isolated_between_graph_libraries(self) -> None:
        self.ingest(
            content=SAMPLE_TEXT,
            title="图谱 A 报文",
            graph_id="graph-a",
        )
        self.ingest(
            content=SAMPLE_TEXT,
            title="图谱 B 报文",
            graph_id="graph-b",
        )

        first_entities = list(
            self.db.scalars(
                select(Entity).where(
                    Entity.space_id == SPACE_ID,
                    Entity.graph_id == "graph-a",
                )
            ).all()
        )
        second_entities = list(
            self.db.scalars(
                select(Entity).where(
                    Entity.space_id == SPACE_ID,
                    Entity.graph_id == "graph-b",
                )
            ).all()
        )
        self.assertTrue(first_entities)
        self.assertTrue(second_entities)
        self.assertEqual(
            {item.canonical_name for item in first_entities},
            {item.canonical_name for item in second_entities},
        )
        self.assertFalse(
            {item.id for item in first_entities} & {item.id for item in second_entities}
        )

        first_assertions = list(
            self.db.scalars(
                select(Assertion).where(
                    Assertion.space_id == SPACE_ID,
                    Assertion.graph_id == "graph-a",
                )
            ).all()
        )
        second_assertions = list(
            self.db.scalars(
                select(Assertion).where(
                    Assertion.space_id == SPACE_ID,
                    Assertion.graph_id == "graph-b",
                )
            ).all()
        )
        self.assertTrue(first_assertions)
        self.assertTrue(second_assertions)
        self.assertFalse(
            {item.id for item in first_assertions}
            & {item.id for item in second_assertions}
        )
        self.assertEqual(
            {item.graph_id for item in first_assertions},
            {"graph-a"},
        )
        self.assertEqual(
            {item.graph_id for item in second_assertions},
            {"graph-b"},
        )

        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=False,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        response = TestClient(app).get(
            "/api/report-graph/entities",
            headers={"x-data-ingestion-graph": "graph-a"},
        )
        self.assertEqual(response.status_code, 200, response.text)
        returned_ids = {item["id"] for item in response.json()["entries"]}
        self.assertEqual(returned_ids, {item.id for item in first_entities})

    def test_graph_overview_returns_all_facts_in_the_selected_library(self) -> None:
        self.ingest()
        overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            mode="canonical",
            include_unreviewed=True,
        )
        self.assertGreater(len(overview["nodes"]), 1)
        self.assertGreater(len(overview["edges"]), 0)
        self.assertEqual(overview["root_entity_id"], "")

        empty = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="another-library",
            mode="canonical",
            include_unreviewed=True,
        )
        self.assertEqual(empty["nodes"], [])
        self.assertEqual(empty["edges"], [])

    def test_report_graph_read_routes_smoke(self) -> None:
        result = self.ingest()
        entity = self.db.scalar(select(Entity).limit(1))
        assertion = self.db.scalar(select(Assertion).limit(1))
        event = self.db.scalar(
            select(ReportEvent).where(ReportEvent.deleted_at.is_(None)).limit(1)
        )
        evidence = self.db.scalar(select(Evidence).limit(1))
        self.assertIsNotNone(entity)
        self.assertIsNotNone(assertion)
        self.assertIsNotNone(event)
        self.assertIsNotNone(evidence)

        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=False,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        client = TestClient(app)
        urls = [
            "/api/report-graph/status",
            "/api/report-graph/capabilities",
            "/api/report-graph/rules",
            "/api/report-graph/reports",
            f"/api/report-graph/reports/{result.report.id}",
            f"/api/report-graph/reports/{result.report.id}/timeline",
            "/api/report-graph/timeline",
            "/api/report-graph/entities",
            f"/api/report-graph/entities/{entity.id}",
            f"/api/report-graph/entities/{entity.id}/subgraph",
            "/api/report-graph/graph-overview",
            "/api/report-graph/assertions",
            f"/api/report-graph/assertions/{assertion.id}",
            "/api/report-graph/events",
            f"/api/report-graph/events/{event.id}",
            f"/api/report-graph/evidence/{evidence.id}",
            "/api/report-graph/hard-cases",
            "/api/report-graph/terms",
            "/api/report-graph/sync",
            "/api/report-graph/sync/dead-letters",
            "/api/report-graph/audit",
            "/api/report-graph/evaluation",
        ]
        for url in urls:
            response = client.get(url)
            self.assertEqual(
                response.status_code,
                200,
                f"{url}: {response.text}",
            )

    def test_retry_after_rule_fallback_uses_current_platform_model(self) -> None:
        result = self.ingest()
        result.run.stage_status = {
            "rule_profile": {
                "source": "default",
                "version": "report-graph-default-rules-v2",
                "fallback_reason": "平台默认模型不可用，本次已回退到内置规则抽取",
            }
        }
        result.run.model_version = "rules-report-extractor-v3"
        self.db.commit()

        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=False,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        resolver = AsyncMock(
            return_value=SimpleNamespace(
                model_id="current-default-model",
                model_name="deepseek",
                resolution="platform_default",
            )
        )
        retry_result = SimpleNamespace(
            report=result.report,
            run=result.run,
            counts={},
        )
        sync_result = SimpleNamespace(
            processed=1,
            succeeded=1,
            skipped=0,
            failed=0,
            dead_lettered=0,
        )
        with (
            patch("app.report_graph.router._resolve_model_or_error", resolver),
            patch(
                "app.report_graph.router.OpenAICompatibleStructuredRunner",
                return_value=object(),
            ) as runner_constructor,
            patch(
                "app.report_graph.router.OpenAICompatibleEntityReranker",
                return_value=object(),
            ) as reranker_constructor,
            patch(
                "app.report_graph.router.retry_extraction_run",
                return_value=retry_result,
            ),
            patch(
                "app.report_graph.router._sync_projection_now",
                return_value=sync_result,
            ),
        ):
            response = TestClient(app).post(
                f"/api/report-graph/runs/{result.run.id}/retry"
            )

        self.assertEqual(response.status_code, 200, response.text)
        resolver.assert_awaited_once()
        resolver_call = resolver.await_args
        self.assertIsNotNone(resolver_call)
        assert resolver_call is not None
        self.assertEqual(
            resolver_call.kwargs,
            {"model_id": "", "model_name": ""},
        )
        runner_constructor.assert_called_once()
        reranker_constructor.assert_called_once()
        self.assertEqual(response.json()["model"]["model_name"], "deepseek")

    def test_temporal_absolute_relative_and_duration(self) -> None:
        absolute = parse_temporal_expression(
            "2026年12月3日凌晨",
            ANCHOR,
            timezone="Asia/Shanghai",
        )
        self.assertEqual(absolute.granularity, "day_part")
        self.assertIsNotNone(absolute.normalized_start)
        self.assertIsNotNone(absolute.normalized_end)
        self.assertEqual(absolute.expression_type, "absolute")

        relative = parse_temporal_expression(
            "昨日凌晨",
            ANCHOR,
            timezone="Asia/Shanghai",
        )
        self.assertEqual(relative.expression_type, "relative")
        self.assertEqual(relative.inferred_by, "anchor:昨日")

        duration = parse_temporal_expression(
            "持续3天",
            ANCHOR,
            timezone="Asia/Shanghai",
        )
        self.assertEqual(duration.granularity, "fuzzy_range")
        self.assertGreater(
            duration.normalized_end,
            duration.normalized_start,
        )
        shorthand = parse_temporal_expression(
            "1203",
            ANCHOR,
            timezone="Asia/Shanghai",
        )
        self.assertEqual(shorthand.expression_type, "military_shorthand")
        cross_year = parse_temporal_expression(
            "1231",
            datetime(
                2026,
                1,
                2,
                9,
                0,
                tzinfo=ZoneInfo("Asia/Shanghai"),
            ),
            timezone="Asia/Shanghai",
        )
        self.assertEqual(
            cross_year.normalized_start.isoformat(),
            "2025-12-30T16:00:00+00:00",
        )
        prior = parse_temporal_expression(
            "此前",
            ANCHOR,
            timezone="Asia/Shanghai",
        )
        self.assertEqual(prior.expression_type, "fuzzy")

    def test_end_to_end_extraction_persists_facts_evidence_and_outbox(self) -> None:
        result = self.ingest()
        self.assertEqual(result.run.status, "success")
        self.assertGreater(result.counts["entity_mentions"], 0)
        self.assertGreater(result.counts["assertions"], 0)
        self.assertGreater(result.counts["events"], 0)
        assertions = list(self.db.scalars(select(Assertion)).all())
        self.assertTrue(assertions)
        self.assertTrue(all(item.evidence_count >= 1 for item in assertions))
        self.assertTrue(any(item.status == "published" for item in assertions))
        evidence = list(self.db.scalars(select(Evidence)).all())
        self.assertTrue(evidence)
        self.assertTrue(all(item.char_end > item.char_start for item in evidence))
        chunks = list(self.db.scalars(select(ReportChunk)).all())
        self.assertTrue(chunks)
        mentions = list(self.db.scalars(select(EntityMention)).all())
        self.assertTrue(all(item.entity_id for item in mentions))
        outbox = list(self.db.scalars(select(GraphOutbox)).all())
        self.assertTrue(outbox)
        self.assertTrue(any(item.aggregate_type == "assertion" for item in outbox))

    def test_outbox_is_idempotent_and_projection_can_be_rebuilt_and_reconciled(
        self,
    ) -> None:
        self.ingest()
        adapter = InMemoryGraphProjectionAdapter()
        first = process_outbox(
            self.db,
            adapter,
            space_id=SPACE_ID,
            limit=1000,
        )
        self.assertGreater(first.succeeded, 0)
        self.assertEqual(first.failed, 0)
        states = list(self.db.scalars(select(GraphSyncState)).all())
        self.assertTrue(states)
        second = process_outbox(
            self.db,
            adapter,
            space_id=SPACE_ID,
            limit=1000,
        )
        self.assertEqual(second.processed, 0)
        rebuilt = rebuild_projection(
            self.db,
            space_id=SPACE_ID,
            projection_version="rebuild-test-1",
        )
        self.assertEqual(rebuilt.status, "staged")
        rebuild_types = {
            item.aggregate_type for item in self.db.scalars(select(GraphOutbox)).all()
        }
        self.assertTrue(
            {
                "entity",
                "assertion",
                "event",
                "report",
                "report_chunk",
                "evidence",
                "alias",
                "time_point",
            }.issubset(rebuild_types)
        )
        rebuilt_adapter = InMemoryGraphProjectionAdapter()
        rebuilt_result = process_outbox(
            self.db,
            rebuilt_adapter,
            space_id=SPACE_ID,
            projection_version=rebuilt.version,
            limit=100000,
        )
        self.assertGreater(rebuilt_result.processed, 0)
        self.assertTrue(rebuilt_adapter.documents)
        report = reconcile(
            self.db,
            space_id=SPACE_ID,
            projection_version=rebuilt.version,
        )
        self.assertTrue(report["consistent"])

    def test_projection_versions_use_independent_resources_and_query_routing(
        self,
    ) -> None:
        self.ingest()
        version_one = rebuild_projection(
            self.db,
            space_id=SPACE_ID,
            projection_version="projection-v1",
        )
        version_two = rebuild_projection(
            self.db,
            space_id=SPACE_ID,
            projection_version="projection-v2",
        )
        with self.assertRaisesRegex(ValueError, "已存在"):
            rebuild_projection(
                self.db,
                space_id=SPACE_ID,
                projection_version="projection-v2",
            )
        live_resource = BKNRestGraphProjectionAdapter(
            space_id=SPACE_ID,
            projection_version="live",
        ).resource_id
        resource_one = BKNRestGraphProjectionAdapter(
            space_id=SPACE_ID,
            projection_version=version_one.version,
            resource_id=version_one.resource_id,
        ).resource_id
        resource_two = BKNRestGraphProjectionAdapter(
            space_id=SPACE_ID,
            projection_version=version_two.version,
            resource_id=version_two.resource_id,
        ).resource_id
        self.assertEqual(len({live_resource, resource_one, resource_two}), 3)
        with self.assertRaisesRegex(ValueError, "版本与图适配器版本不一致"):
            process_outbox(
                self.db,
                BKNRestGraphProjectionAdapter(
                    space_id=SPACE_ID,
                    projection_version=version_one.version,
                    resource_id=version_one.resource_id,
                ),
                space_id=SPACE_ID,
                projection_version=version_two.version,
            )

        adapter_one = InMemoryGraphProjectionAdapter()
        adapter_two = InMemoryGraphProjectionAdapter()
        first = process_outbox(
            self.db,
            adapter_one,
            space_id=SPACE_ID,
            projection_version=version_one.version,
        )
        second = process_outbox(
            self.db,
            adapter_two,
            space_id=SPACE_ID,
            projection_version=version_two.version,
        )
        self.assertGreater(first.processed, 0)
        self.assertGreater(second.processed, 0)
        self.assertTrue(adapter_one.documents)
        self.assertTrue(adapter_two.documents)
        outbox_versions = set(
            self.db.scalars(
                select(GraphOutbox.projection_version).where(
                    GraphOutbox.projection_version.in_(
                        (version_one.version, version_two.version)
                    )
                )
            ).all()
        )
        self.assertEqual(
            outbox_versions,
            {version_one.version, version_two.version},
        )
        with self.assertRaisesRegex(ValueError, "尚未完成"):
            activate_projection_version(
                self.db,
                space_id=SPACE_ID,
                projection_id=version_one.id,
            )
        version_one.status = "ready"
        version_two.status = "ready"
        self.db.commit()

        activate_projection_version(
            self.db,
            space_id=SPACE_ID,
            projection_id=version_two.id,
        )
        routed_two = _adapter(self.db, SPACE_ID)
        self.assertIsInstance(
            routed_two,
            BKNRestGraphProjectionAdapter,
        )
        self.assertEqual(routed_two.resource_id, resource_two)
        stored_one = self.db.get(GraphProjectionVersion, version_one.id)
        self.assertNotEqual(stored_one.status, "active")
        live_statuses = set(
            self.db.scalars(
                select(GraphOutbox.status).where(
                    GraphOutbox.projection_version == "live"
                )
            ).all()
        )
        self.assertEqual(live_statuses, {"cancelled"})

        activate_projection_version(
            self.db,
            space_id=SPACE_ID,
            projection_id=version_one.id,
        )
        routed_one = _adapter(self.db, SPACE_ID)
        self.assertEqual(routed_one.resource_id, resource_one)
        stored_two = self.db.get(GraphProjectionVersion, version_two.id)
        self.assertEqual(stored_two.status, "inactive")
        assertion = self.db.scalar(select(Assertion).limit(1))
        decide_review(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            payload=ReviewRequest(
                target_type="assertion",
                target_id=assertion.id,
                decision="publish",
                reason="验证激活版本承接增量投影",
            ),
        )
        latest_event = self.db.scalar(
            select(GraphOutbox)
            .where(
                GraphOutbox.aggregate_type == "assertion",
                GraphOutbox.aggregate_id == assertion.id,
            )
            .order_by(GraphOutbox.created_at.desc())
            .limit(1)
        )
        self.assertEqual(
            latest_event.projection_version,
            version_one.version,
        )

    def test_graph_projection_uses_the_callers_access_token(self) -> None:
        adapter = BKNRestGraphProjectionAdapter(
            space_id=SPACE_ID,
            access_token="user-token",
        )
        self.assertEqual(
            adapter.headers["Authorization"],
            "Bearer user-token",
        )

    def test_projection_delta_catches_changes_after_snapshot(self) -> None:
        self.ingest()
        projection = rebuild_projection(
            self.db,
            space_id=SPACE_ID,
            projection_version="projection-delta",
        )
        assertion = self.db.scalar(select(Assertion).limit(1))
        decide_review(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            payload=ReviewRequest(
                target_type="assertion",
                target_id=assertion.id,
                decision="publish",
                reason="快照后的增量变更",
            ),
        )
        staged = stage_projection_delta(
            self.db,
            space_id=SPACE_ID,
            projection_version=projection.version,
            since=projection.started_at,
        )
        self.assertGreater(staged, 0)
        targeted = self.db.scalar(
            select(GraphOutbox)
            .where(
                GraphOutbox.projection_version == projection.version,
                GraphOutbox.aggregate_type == "assertion",
                GraphOutbox.aggregate_id == assertion.id,
            )
            .order_by(GraphOutbox.version.desc())
            .limit(1)
        )
        self.assertIsNotNone(targeted)

    def test_outbox_dead_letter_and_replay(self) -> None:
        self.ingest()
        adapter = InMemoryGraphProjectionAdapter()
        adapter.failures.append(RuntimeError("graph unavailable"))
        result = process_outbox(
            self.db,
            adapter,
            space_id=SPACE_ID,
            max_attempts=1,
        )
        self.assertEqual(result.dead_lettered, 1)
        dead_letter = self.db.scalar(select(GraphDeadLetter))
        self.assertIsNotNone(dead_letter)
        replayed = replay_dead_letter(
            self.db,
            space_id=SPACE_ID,
            dead_letter_id=dead_letter.id,
        )
        self.assertEqual(replayed.status, "pending")
        retried = process_outbox(
            self.db,
            adapter,
            space_id=SPACE_ID,
            max_attempts=2,
        )
        self.assertGreaterEqual(retried.succeeded, 1)

    def test_dead_letter_replay_retargets_active_projection(self) -> None:
        self.ingest()
        adapter = InMemoryGraphProjectionAdapter()
        adapter.failures.append(RuntimeError("graph unavailable"))
        process_outbox(
            self.db,
            adapter,
            space_id=SPACE_ID,
            max_attempts=1,
        )
        dead_letter = self.db.scalar(select(GraphDeadLetter))
        self.assertIsNotNone(dead_letter)
        projection = rebuild_projection(
            self.db,
            space_id=SPACE_ID,
            projection_version="projection-replay",
        )
        projection.status = "ready"
        self.db.commit()
        activate_projection_version(
            self.db,
            space_id=SPACE_ID,
            projection_id=projection.id,
        )

        replayed = replay_dead_letter(
            self.db,
            space_id=SPACE_ID,
            dead_letter_id=dead_letter.id,
        )

        self.assertEqual(
            replayed.projection_version,
            projection.version,
        )
        self.assertEqual(replayed.status, "pending")
        self.db.refresh(dead_letter)
        self.assertTrue(dead_letter.replayed)

    def test_stale_processing_outbox_is_reclaimed(self) -> None:
        self.ingest()
        events = list(
            self.db.scalars(
                select(GraphOutbox).where(GraphOutbox.status == "pending").limit(3)
            ).all()
        )
        self.assertTrue(events)
        for event in events:
            event.status = "processing"
            event.locked_by = "crashed-worker"
            event.locked_at = utc_now() - timedelta(days=1)
        self.db.commit()

        result = process_outbox(
            self.db,
            InMemoryGraphProjectionAdapter(),
            space_id=SPACE_ID,
            limit=3,
        )

        self.assertEqual(result.processed, 3)
        self.assertGreaterEqual(result.succeeded + result.skipped, 1)
        self.db.expire_all()
        for event in events:
            refreshed = self.db.get(GraphOutbox, event.id)
            self.assertIn(refreshed.status, {"synced", "failed"})
            self.assertEqual(refreshed.locked_by, "")
            self.assertIsNone(refreshed.locked_at)

    def test_review_can_publish_and_withdraw_assertion(self) -> None:
        self.ingest()
        assertion = self.db.scalar(
            select(Assertion).where(Assertion.status == "review").limit(1)
        )
        if assertion is None:
            assertion = self.db.scalar(select(Assertion).limit(1))
        previous_version = assertion.version
        response = decide_review(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            payload=ReviewRequest(
                target_type="assertion",
                target_id=assertion.id,
                decision="publish",
                reason="人工确认证据充分",
            ),
        )
        self.assertEqual(response["new_status"], "published")
        self.db.refresh(assertion)
        self.assertGreater(assertion.version, previous_version)
        self.assertEqual(assertion.status, "published")

    def test_batch_review_publishes_all_selected_assertions(self) -> None:
        self.ingest()
        assertions = list(self.db.scalars(select(Assertion).limit(2)).all())
        self.assertGreaterEqual(len(assertions), 2)
        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=False,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        with patch(
            "app.report_graph.router._sync_projection_now",
            return_value=SimpleNamespace(
                processed=2,
                succeeded=2,
                skipped=0,
                failed=0,
                dead_lettered=0,
            ),
        ):
            response = TestClient(app).post(
                "/api/report-graph/reviews/batch",
                json={
                    "items": [
                        {
                            "target_type": "assertion",
                            "target_id": assertion.id,
                        }
                        for assertion in assertions
                    ],
                    "decision": "publish",
                    "reason": "批量确认",
                },
            )

        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["processed"], 2)
        self.db.expire_all()
        for assertion in assertions:
            self.assertEqual(self.db.get(Assertion, assertion.id).status, "published")

    def test_graph_collections_scope_reports_and_share_storage(self) -> None:
        default_result = self.ingest()
        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=False,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        client = TestClient(app)
        collections = client.get("/api/report-graph/graph-collections")
        self.assertEqual(collections.status_code, 200, collections.text)
        self.assertTrue(collections.json()[0]["is_default"])

        created = client.post(
            "/api/report-graph/graph-collections",
            json={
                "name": "台湾周边海上态势",
                "description": "独立领域图谱",
            },
        )
        self.assertEqual(created.status_code, 201, created.text)
        graph_id = created.json()["id"]

        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://graph-{len(self.storage_values) + 1}"
            self.storage_values[uri] = content
            return uri

        with (
            patch.object(storage, "save_bytes", side_effect=save_bytes),
            patch.object(
                storage,
                "read_bytes",
                side_effect=lambda uri: self.storage_values[uri],
            ),
        ):
            scoped = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="scoped-report.txt",
                content=SAMPLE_TEXT + "\n同一数据库中的另一领域.".encode("utf-8"),
                options=ReportIngestOptions(
                    title="领域图谱报文",
                    graph_id=graph_id,
                    issued_at=ANCHOR,
                    received_at=ANCHOR,
                ),
                viewer=VIEWER,
            )

        self.assertEqual(scoped.report.graph_id, graph_id)
        self.assertEqual(
            self.db.get(Report, default_result.report.id).graph_id,
            "default",
        )
        default_reports = client.get(
            "/api/report-graph/reports",
            headers={"x-data-ingestion-graph": "default"},
        )
        scoped_reports = client.get(
            "/api/report-graph/reports",
            headers={"x-data-ingestion-graph": graph_id},
        )
        self.assertEqual(default_reports.json()["total"], 1)
        self.assertEqual(scoped_reports.json()["total"], 1)
        self.assertEqual(
            scoped_reports.json()["entries"][0]["id"],
            scoped.report.id,
        )

    def test_quality_evaluation_meets_built_in_gate(self) -> None:
        run = run_evaluation(self.db, space_id=SPACE_ID)
        self.assertTrue(run.gate_passed, run.metrics)
        self.assertGreaterEqual(run.metrics["entity_recall"], 0.8)
        self.assertGreaterEqual(run.metrics["evidence_coverage"], 0.95)

    def test_router_and_sql_migration_cover_all_new_tables(self) -> None:
        paths = {item.path for item in router.routes if hasattr(item, "path")}
        self.assertIn("/api/report-graph/reports", paths)
        self.assertIn("/api/report-graph/entities/{entity_id}/subgraph", paths)
        self.assertIn("/api/report-graph/sync/rebuild", paths)
        self.assertIn("/api/report-graph/reviews", paths)
        self.assertIn("/api/report-graph/reviews/batch", paths)
        self.assertIn("/api/report-graph/graph-collections", paths)
        sql_path = (
            Path(__file__).resolve().parents[1]
            / "migrations"
            / "report_graph"
            / "001-report-graph.sql"
        )
        sql = sql_path.read_text(encoding="utf-8")
        report_tables = {
            table.name
            for table in Base.metadata.tables.values()
            if table.name.startswith("report_graph_")
        }
        self.assertTrue(report_tables)
        for table_name in report_tables:
            self.assertIn(
                f"CREATE TABLE IF NOT EXISTS {table_name}",
                sql,
            )
        sqlite = sqlite3.connect(":memory:")
        try:
            sqlite.executescript(sql)
            existing_tables = {
                row[0]
                for row in sqlite.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                ).fetchall()
            }
            self.assertTrue(report_tables.issubset(existing_tables))
            for table_name in report_tables:
                model_columns = {
                    column.name for column in Base.metadata.tables[table_name].columns
                }
                sql_columns = {
                    row[1]
                    for row in sqlite.execute(
                        f"PRAGMA table_info({table_name})"
                    ).fetchall()
                }
                self.assertTrue(
                    model_columns.issubset(sql_columns),
                    f"{table_name}: {sorted(model_columns - sql_columns)}",
                )
        finally:
            sqlite.close()

    def test_candidate_entities_do_not_enter_outbox(self) -> None:
        self.ingest()
        candidates = list(
            self.db.scalars(select(Entity).where(Entity.status == "candidate")).all()
        )
        queued_entity_ids = {
            item.aggregate_id
            for item in self.db.scalars(
                select(GraphOutbox).where(GraphOutbox.aggregate_type == "entity")
            ).all()
        }
        self.assertFalse(any(item.id in queued_entity_ids for item in candidates))

    def test_same_input_and_versions_reuse_completed_extraction(self) -> None:
        first = self.ingest()
        with (
            patch.object(
                storage, "save_bytes", side_effect=AssertionError("must not store")
            ),
            patch.object(
                storage, "read_bytes", side_effect=AssertionError("must not read")
            ),
        ):
            reused = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="renamed.txt",
                content=SAMPLE_TEXT,
                options=ReportIngestOptions(
                    title="should reuse",
                    issued_at=ANCHOR,
                    classification="secret",
                    security_scope="east",
                ),
                viewer=VIEWER,
            )
        self.assertTrue(reused.reused)
        self.assertEqual(reused.run.id, first.run.id)

    def test_different_security_context_does_not_reuse_extraction(self) -> None:
        first = self.ingest()
        with patch.object(
            storage,
            "save_bytes",
            return_value="memory://changed",
        ):
            changed = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report.txt",
                content=SAMPLE_TEXT,
                options=ReportIngestOptions(
                    title="different context",
                    issued_at=ANCHOR,
                    classification="top_secret",
                    security_scope="east",
                ),
                viewer=VIEWER,
            )
        self.assertFalse(changed.reused)
        self.assertNotEqual(changed.report.id, first.report.id)

    def test_received_signal_is_normalized_to_sender_direction(self) -> None:
        content = "海锋一号接收云雀二号识别信号。".encode("utf-8")

        def save_bytes(_kind, _run_id, _filename, value):
            uri = f"memory://{len(self.storage_values) + 1}"
            self.storage_values[uri] = value
            return uri

        with (
            patch.object(storage, "save_bytes", side_effect=save_bytes),
            patch.object(
                storage,
                "read_bytes",
                side_effect=lambda uri: self.storage_values[uri],
            ),
        ):
            created = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="signal.txt",
                content=content,
                options=ReportIngestOptions(
                    title="信号交互",
                    issued_at=ANCHOR,
                ),
                viewer=VIEWER,
            )
            process_extraction_run(
                self.db,
                run_id=created.run.id,
                space_id=SPACE_ID,
            )

        relation = self.db.scalar(
            select(RelationMention).where(RelationMention.predicate_raw == "接收")
        )
        self.assertIsNotNone(relation)
        self.assertEqual(relation.canonical_predicate, "发送识别信号")
        self.assertTrue(relation.inverse_applied)
        link = self.db.scalar(
            select(AssertionRelationMention).where(
                AssertionRelationMention.relation_mention_id == relation.id
            )
        )
        self.assertIsNotNone(link)
        assertion = self.db.get(Assertion, link.assertion_id)
        self.assertIsNotNone(assertion)
        subject = self.db.get(Entity, assertion.subject_entity_id)
        obj = self.db.get(Entity, assertion.object_entity_id)
        self.assertEqual(subject.canonical_name, "云雀二号")
        self.assertEqual(obj.canonical_name, "海锋一号")
