# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import datetime
from pathlib import Path
import unittest
from unittest.mock import patch
import sqlite3
from zoneinfo import ZoneInfo

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.models import Base
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.document import parse_report_file, segment_document
from app.report_graph.evaluation import run_evaluation
from app.report_graph.graph_projection import (
    InMemoryGraphProjectionAdapter,
    process_outbox,
    rebuild_projection,
    reconcile,
    replay_dead_letter,
)
from app.report_graph.models import (
    Assertion,
    Entity,
    EntityMention,
    Evidence,
    GraphDeadLetter,
    GraphOutbox,
    GraphSyncState,
    ReportChunk,
)
from app.report_graph.repository import decide_review
from app.report_graph.router import router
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
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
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

    def ingest(self):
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
                content=SAMPLE_TEXT,
                options=ReportIngestOptions(
                    title="东海方向情况通报",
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
        self.assertTrue(
            any(item.aggregate_type == "assertion" for item in outbox)
        )

    def test_outbox_is_idempotent_and_projection_can_be_rebuilt_and_reconciled(self) -> None:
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
        self.assertEqual(rebuilt.status, "ready")
        rebuild_types = {
            item.aggregate_type
            for item in self.db.scalars(select(GraphOutbox)).all()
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
        process_outbox(
            self.db,
            adapter,
            space_id=SPACE_ID,
            limit=100000,
        )
        report = reconcile(self.db, space_id=SPACE_ID)
        self.assertTrue(report["consistent"])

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
                    column.name
                    for column in Base.metadata.tables[table_name].columns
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
            self.db.scalars(
                select(Entity).where(Entity.status == "candidate")
            ).all()
        )
        queued_entity_ids = {
            item.aggregate_id
            for item in self.db.scalars(
                select(GraphOutbox).where(
                    GraphOutbox.aggregate_type == "entity"
                )
            ).all()
        }
        self.assertFalse(
            any(item.id in queued_entity_ids for item in candidates)
        )

    def test_same_input_and_versions_reuse_completed_extraction(self) -> None:
        first = self.ingest()
        with (
            patch.object(storage, "save_bytes", side_effect=AssertionError("must not store")),
            patch.object(storage, "read_bytes", side_effect=AssertionError("must not read")),
        ):
            reused = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="renamed.txt",
                content=SAMPLE_TEXT,
                options=ReportIngestOptions(
                    title="should reuse",
                    issued_at=ANCHOR,
                ),
                viewer=VIEWER,
            )
        self.assertTrue(reused.reused)
        self.assertEqual(reused.run.id, first.run.id)
