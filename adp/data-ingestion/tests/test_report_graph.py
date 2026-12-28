# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from email.header import Header
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from typing import Any
import threading
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch
import sqlite3
from zoneinfo import ZoneInfo

from fastapi import FastAPI
from sqlalchemy import create_engine, event, func, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker
from starlette.testclient import TestClient

from app.config import TEXT_PREVIEW_MAX_CHARS
from app.database import get_db
from app.data_asset_batch_service import create_no_agent_report_run
from app.models import Base
from app.models import utc_now
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.alignment import align_entity, align_event
from app.report_graph.document import (
    ParsedDocument,
    TextBlock,
    parse_report_file,
    segment_document,
)
from app.report_graph.deterministic import extract_image_records_from_ocr
from app.report_graph.extractor import (
    ExtractionBundle,
    ExtractionEvidence,
    ExtractionMention,
    ExtractionRelation,
    StructuredModelExtractor,
    _canonicalize_bundle,
    _repair_model_payload,
)
from app.report_graph.graph_projection import (
    BKNRestGraphProjectionAdapter,
    GraphProjectionAuthRequired,
    InMemoryGraphProjectionAdapter,
    OutboxProcessResult,
    activate_projection_version,
    current_projection_version,
    process_outbox,
    rebuild_projection,
    reconcile,
    replay_dead_letter,
    stage_projection_delta,
)
from app.report_graph.locks import graph_write_guard
from app.report_graph.models import (
    Assertion,
    AssertionRelationMention,
    Entity,
    EntityMention,
    EntityResolutionCandidate,
    EntityResolutionDecision,
    Evidence,
    EventAlignment,
    ExtractionRun,
    GraphDeadLetter,
    GraphOutbox,
    GraphProjectionVersion,
    GraphSyncState,
    HardCase,
    RelationMention,
    RelationLexicon,
    Report,
    ReportAcl,
    ReportChunk,
    ReportEvent,
    ReportGraphCollection,
    ReportGraphCollectionVersion,
    ReportVersion,
    TermLexicon,
)
from app.report_graph.repository import (
    MANUAL_EDIT_REPORT_TYPE,
    _serialize_evidence,
    create_graph_collection,
    create_manual_assertion,
    create_manual_entity,
    decide_review,
    decide_entity_alignment,
    decide_event_alignment,
    delete_manual_assertions_batch,
    delete_report,
    event_detail,
    graph_overview,
    list_assertions,
    list_entity_alignments,
    list_entities,
    list_event_alignments,
    list_events,
    list_reports,
    purge_orphan_graph_records,
    report_detail,
    report_chunks_page,
    report_events_page,
    subgraph,
    timeline,
)
from app.report_graph.revisions import record_fact_revision
from app.report_graph.router import (
    _adapter,
    _parse_datetime,
    _report_extraction_guard,
    _sync_projection_now,
    router,
)
from app.report_graph.schemas import (
    EntityAlignmentDecisionRequest,
    EventAlignmentDecisionRequest,
    ManualAssertionCreateRequest,
    ManualEntityCreateRequest,
    ReportIngestOptions,
    ReviewRequest,
)
from app.report_graph.lexicon import seed_default_lexicon
from app.report_graph.security import Viewer
from app.report_graph.service import (
    _contextual_time_expression,
    _infer_report_datetime,
    _relation_time_expression,
    create_report_run,
    process_extraction_run,
    recover_interrupted_extraction_runs,
    report_status_for_warnings,
)
from app.report_graph.service import (
    _find_legacy_published_assertion,
    _refresh_fact_conflict_counts,
    repair_informational_report_statuses,
    repair_legacy_iso_range_assertion_times,
)
from app.report_graph.temporal import parse_temporal_expression
from app.report_graph.warning_policy import visible_report_warnings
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

    def test_evidence_serialization_uses_display_limit(self) -> None:
        evidence = Evidence(
            space_id=SPACE_ID,
            report_id="report-1",
            chunk_id="chunk-1",
            char_start=0,
            char_end=5000,
            quote="证" * 5000,
        )
        serialized = _serialize_evidence(evidence)
        self.assertIsNotNone(serialized)
        self.assertEqual(
            len(serialized["quote"]),
            TEXT_PREVIEW_MAX_CHARS,
        )

    def test_informational_warnings_do_not_mark_report_as_warning(self) -> None:
        informational = [
            {"code": "facts_require_review", "message": "review expected"},
            {
                "code": "non_canonical_entities_filtered",
                "message": "attributes retained",
            },
        ]
        self.assertEqual(report_status_for_warnings(informational), "success")
        self.assertEqual(
            report_status_for_warnings(
                [
                    *informational,
                    {"code": "model_rule_fallback", "message": "model fallback"},
                ]
            ),
            "warning",
        )
        self.assertEqual(
            visible_report_warnings(
                [
                    {
                        "code": "quality_gate_nonblocking",
                        "message": "legacy global notice",
                    },
                    *informational,
                ]
            ),
            informational,
        )

    def test_graph_reads_sort_ids_without_large_payload_columns(self) -> None:
        self.ingest()
        entity_id = self.db.scalar(select(Entity.id).limit(1))
        self.assertIsNotNone(entity_id)
        captured: list[str] = []

        def capture_sql(
            _connection,
            _cursor,
            statement,
            _parameters,
            _context,
            _executemany,
        ) -> None:
            captured.append(statement)

        event.listen(self.engine, "before_cursor_execute", capture_sql)
        try:
            list_entities(
                self.db,
                space_id=SPACE_ID,
                viewer=VIEWER,
                page=1,
                page_size=20,
                graph_id="default",
            )
            list_assertions(
                self.db,
                space_id=SPACE_ID,
                viewer=VIEWER,
                page=1,
                page_size=20,
                graph_id="default",
            )
            list_events(
                self.db,
                space_id=SPACE_ID,
                viewer=VIEWER,
                page=1,
                page_size=20,
                graph_id="default",
            )
            graph_overview(
                self.db,
                space_id=SPACE_ID,
                viewer=VIEWER,
                graph_id="default",
                include_unreviewed=True,
            )
            subgraph(
                self.db,
                space_id=SPACE_ID,
                viewer=VIEWER,
                entity_id=entity_id,
                graph_id="default",
                include_unreviewed=True,
            )
            timeline(
                self.db,
                space_id=SPACE_ID,
                viewer=VIEWER,
                graph_id="default",
                include_history=True,
                include_superseded=True,
            )
        finally:
            event.remove(self.engine, "before_cursor_execute", capture_sql)

        payload_columns = (
            "ATTRIBUTES_JSON",
            "PARTICIPANT_ENTITY_IDS",
            "AFTER_SNAPSHOT",
            "BEFORE_SNAPSHOT",
        )
        sorted_payload_queries: list[str] = []
        for statement in captured:
            normalized = f" {' '.join(statement.split())} ".upper()
            if " ORDER BY " not in normalized:
                continue
            selected_columns = normalized.split(" FROM ", 1)[0]
            ordered_columns = normalized.split(" ORDER BY ", 1)[1]
            if any(
                column in selected_columns or column in ordered_columns
                for column in payload_columns
            ):
                sorted_payload_queries.append(statement)
        self.assertEqual(sorted_payload_queries, [])

    def test_entity_attribute_evidence_is_bounded_for_large_reports(self) -> None:
        rows = [
            "Announce,AnnounceNo,Unit,Date,Start,End,Coords,Height",
            *[
                f'实弹射击,R-18,海军司令部,2026-12-{day:02d},'
                "000000,060000,"
                '"[[119.2,22.8],[119.3,22.8],[119.3,22.7],'
                '[119.2,22.7]]",25000呎'
                for day in range(1, 26)
            ],
        ]
        result = self.ingest(
            filename="many-shooting-windows.csv",
            content="\n".join(rows).encode("utf-8"),
        )
        self.assertIn(result.run.status, {"success", "success_with_warnings"})
        location = self.db.scalar(
            select(Entity).where(
                Entity.space_id == SPACE_ID,
                Entity.entity_type == "Location",
                Entity.deleted_at.is_(None),
            )
        )
        self.assertIsNotNone(location)
        attribute_evidence = (location.attributes_json or {}).get(
            "_attribute_evidence"
        )
        self.assertIsInstance(attribute_evidence, dict)
        self.assertTrue(attribute_evidence)
        self.assertLessEqual(
            max(len(entries) for entries in attribute_evidence.values()),
            20,
        )

    def test_rules_and_agent_runs_show_only_current_run_chunks(self) -> None:
        text = "2026年12月3日，东海舰队下辖第3驱逐舰支队，驻泊在宁波基地。"
        rules_result = self.ingest(
            filename="dual-pipeline.txt",
            content=text.encode("utf-8"),
        )
        start = text.index("东海舰队")
        payload = {
            "mentions": [
                {
                    "mention_id": "m1",
                    "surface": "东海舰队",
                    "candidate_type": "Organization",
                    "candidate_types": ["Organization"],
                    "attributes": {},
                    "evidence": {
                        "quote": "东海舰队",
                        "char_start": start,
                        "char_end": start + len("东海舰队"),
                    },
                    "confidence": 0.95,
                }
            ],
            "relations": [],
            "events": [
                {
                    "event_id": "e1",
                    "event_type": "activity",
                    "title": "东海舰队驻泊",
                    "participant_mention_ids": ["m1"],
                    "relation_ids": [],
                    "attributes": {},
                    "confidence": 0.95,
                }
            ],
        }

        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://{len(self.storage_values) + 1}"
            self.storage_values[uri] = content
            return uri

        def runner(_text, _schema):
            return payload

        with (
            patch.object(storage, "save_bytes", side_effect=save_bytes),
            patch.object(
                storage,
                "read_bytes",
                side_effect=lambda uri: self.storage_values[uri],
            ),
        ):
            agent_created = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="dual-pipeline.txt",
                content=text.encode("utf-8"),
                options=ReportIngestOptions(
                    title="东海方向情况通报",
                    graph_id="default",
                    report_type="intelligence",
                    issuer="东海舰队",
                    issued_at=ANCHOR,
                    received_at=ANCHOR,
                    classification="secret",
                    security_scope="east",
                    extraction_mode="auto",
                    model_id="agent-test-model",
                    model_name="Agent Test",
                    model_resolution="platform_default",
                ),
                viewer=VIEWER,
            )
            agent_result = process_extraction_run(
                self.db,
                run_id=agent_created.run.id,
                space_id=SPACE_ID,
                model_runner=runner,
            )

        self.assertNotEqual(agent_created.run.id, rules_result.run.id)
        self.assertEqual(agent_created.report.id, rules_result.report.id)
        self.assertEqual(
            agent_created.run.report_version_id,
            rules_result.run.report_version_id,
        )
        self.assertIn(
            agent_result.run.status,
            {"success", "success_with_warnings"},
            agent_result.run.error_message,
        )
        current_chunk_ids = list(
            self.db.scalars(
                select(ReportChunk.id).where(
                    ReportChunk.report_version_id
                    == agent_created.run.report_version_id,
                    ReportChunk.extraction_run_id == agent_created.run.id,
                )
            ).all()
        )
        all_chunk_count = int(
            self.db.scalar(
                select(func.count(ReportChunk.id)).where(
                    ReportChunk.report_version_id
                    == agent_created.run.report_version_id
                )
            )
            or 0
        )
        self.assertGreater(all_chunk_count, len(current_chunk_ids))

        detail = report_detail(
            self.db,
            space_id=SPACE_ID,
            report_id=agent_created.report.id,
            viewer=VIEWER,
        )
        chunk_page = report_chunks_page(
            self.db,
            space_id=SPACE_ID,
            report_id=agent_created.report.id,
            viewer=VIEWER,
            page=1,
            page_size=20,
        )
        self.assertEqual(
            {item["id"] for item in detail["chunks"]},
            set(current_chunk_ids),
        )
        self.assertEqual(
            {item["id"] for item in chunk_page["entries"]},
            set(current_chunk_ids),
        )
        self.assertEqual(chunk_page["total"], len(current_chunk_ids))

    def ingest(
        self,
        *,
        content: bytes = SAMPLE_TEXT,
        title: str = "东海方向情况通报",
        graph_id: str = "default",
        filename: str = "report.txt",
        document_key: str = "",
        issued_at: datetime | None = ANCHOR,
        timezone: str = "Asia/Shanghai",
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
                filename=filename,
                content=content,
                options=ReportIngestOptions(
                    title=title,
                    graph_id=graph_id,
                    document_key=document_key,
                    report_type="intelligence",
                    issuer="东海舰队",
                    issued_at=issued_at,
                    received_at=ANCHOR,
                    classification="secret",
                    security_scope="east",
                    timezone=timezone,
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
            self.assertFalse(chunk.metadata.get("document_truncated", False))

    def test_rfc2047_upload_filename_is_parsed_as_supported_text(self) -> None:
        result = self.ingest(filename=Header("情报通报.txt", "utf-8").encode())

        self.assertIn(result.run.status, {"success", "success_with_warnings"})
        self.assertTrue(result.report.current_version_id)

    def test_graph_collection_version_starts_at_first_ingest_result(self) -> None:
        collection = create_graph_collection(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            name="首入库版本测试图谱",
        )
        graph_id = collection["id"]
        self.assertEqual(collection["current_version_number"], 0)
        self.assertEqual(
            list(
                self.db.scalars(
                    select(ReportGraphCollectionVersion).where(
                        ReportGraphCollectionVersion.space_id == SPACE_ID,
                        ReportGraphCollectionVersion.graph_id == graph_id,
                    )
                ).all()
            ),
            [],
        )

        self.ingest(
            graph_id=graph_id,
            content=SAMPLE_TEXT + b"\nfirst graph version",
            filename="first-version.txt",
        )
        self.db.expire_all()
        collection_row = self.db.get(ReportGraphCollection, graph_id)
        self.assertIsNotNone(collection_row)
        assert collection_row is not None
        self.assertEqual(collection_row.current_version_number, 1)
        versions = list(
            self.db.scalars(
                select(ReportGraphCollectionVersion)
                .where(
                    ReportGraphCollectionVersion.space_id == SPACE_ID,
                    ReportGraphCollectionVersion.graph_id == graph_id,
                )
                .order_by(ReportGraphCollectionVersion.version_number.asc())
            ).all()
        )
        self.assertEqual(len(versions), 1)
        self.assertEqual(versions[0].version_number, 1)
        self.assertEqual(versions[0].operation_type, "ingest_report")

        self.ingest(
            graph_id=graph_id,
            content=SAMPLE_TEXT + b"\nsecond graph version",
            filename="second-version.txt",
        )
        self.db.expire_all()
        collection_row = self.db.get(ReportGraphCollection, graph_id)
        assert collection_row is not None
        self.assertEqual(collection_row.current_version_number, 2)

    def test_no_data_image_finishes_with_warning_instead_of_failed(self) -> None:
        parsed = ParsedDocument(
            text="",
            media_type="image/jpeg",
            page_count=1,
            blocks=[],
            metadata={"parser": "image-annotation"},
            warnings=[
                {
                    "code": "image_annotations_not_found",
                    "message": "未检测到可关联的舰船舷号和标注框。",
                }
            ],
        )

        with patch(
            "app.report_graph.service.DOCUMENT_CACHE.get_or_create",
            return_value=parsed,
        ):
            result = self.ingest(
                filename="cloud-covered.jpg",
                content=b"\xff\xd8\xff\xd9",
            )

        self.assertEqual(
            result.run.status,
            "success_with_warnings",
            result.run.error_message,
        )
        self.assertEqual(result.run.counts["chunks"], 0)
        self.assertEqual(result.run.counts["events"], 0)
        self.assertEqual(
            result.run.stage_status["segment"]["no_data"],
            True,
        )

    def test_image_annotation_relations_are_published_with_port_location(self) -> None:
        deterministic = extract_image_records_from_ocr(
            filename="port.jpg",
            width=1200,
            height=800,
            observed_at="2026-06-01T10:00:00+08:00",
            ocr_lines=[
                {
                    "text": "左营港 态势标注",
                    "x": 600,
                    "y": 30,
                    "width": 220,
                    "height": 24,
                    "score": 0.96,
                    "source": "rapidocr",
                },
                {
                    "text": "A-3101",
                    "x": 310,
                    "y": 610,
                    "width": 72,
                    "height": 18,
                    "score": 0.9,
                    "source": "rapidocr",
                },
            ],
            rectangles=[[280, 590, 95, 40]],
        )
        parsed = ParsedDocument(
            text=deterministic.text,
            media_type=deterministic.media_type,
            page_count=deterministic.page_count,
            blocks=deterministic.blocks,
            metadata=deterministic.metadata,
            warnings=deterministic.warnings,
            deterministic_records=deterministic.records,
        )

        with patch(
            "app.report_graph.service.DOCUMENT_CACHE.get_or_create",
            return_value=parsed,
        ):
            result = self.ingest(
                filename="port.jpg",
                content=b"\xff\xd8\xff\xd9",
            )

        self.assertIn(result.run.status, {"success", "success_with_warnings"})
        self.assertEqual(result.counts["relations"], 1)
        self.assertEqual(result.counts["events"], 1)
        names = {
            item.canonical_name
            for item in self.db.scalars(
                select(Entity).where(Entity.space_id == SPACE_ID)
            ).all()
        }
        self.assertTrue({"A-3101", "左营港"} <= names)
        assertion = self.db.scalar(
            select(Assertion).where(Assertion.space_id == SPACE_ID)
        )
        assert assertion is not None
        self.assertEqual(assertion.status, "published")

    def test_ocr_pdf_relations_require_manual_review(self) -> None:
        parsed = ParsedDocument(
            text=(
                "2026年12月4日，台湾海军成功舰从高雄港出发，"
                "驶往台湾南部海域。"
            ),
            media_type="application/pdf",
            page_count=1,
            blocks=[
                TextBlock(
                    start=0,
                    end=200,
                    page=1,
                    paragraph=1,
                )
            ],
            metadata={
                "parser": "pypdf+rapidocr-ocr",
                "ocr_used": True,
            },
            warnings=[
                {
                    "code": "pdf_ocr_review_required",
                    "message": "OCR 结果必须人工复核。",
                }
            ],
        )

        with patch(
            "app.report_graph.service.DOCUMENT_CACHE.get_or_create",
            return_value=parsed,
        ):
            result = self.ingest(
                filename="ocr-report.pdf",
                content=b"%PDF",
            )

        self.assertEqual(result.run.status, "success_with_warnings")
        assertions = self.db.scalars(
            select(Assertion).where(Assertion.space_id == SPACE_ID)
        ).all()
        self.assertTrue(assertions)
        self.assertTrue(all(item.status != "published" for item in assertions))

    def test_deterministic_shooting_bulletin_builds_entities_relations_and_event(
        self,
    ) -> None:
        content = (
            "Announce,AnnounceNo,Unit,Date,Start,End,Coords,Height,Url\n"
            "实弹射击,R-18,海军司令部,2026-12-05,000000,090000,"
            '"[[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.7],'
            '[119.2,22.8]]",25000呎,https://example.test/notice\n'
        ).encode("utf-8-sig")

        result = self.ingest(
            content=content,
            title="射击公告",
            filename="shooting.csv",
        )

        self.assertIn(result.run.status, {"success", "success_with_warnings"})
        self.assertGreaterEqual(result.counts.get("events", 0), 1)
        self.assertGreaterEqual(result.counts.get("relations", 0), 2)
        names = {
            item.canonical_name
            for item in self.db.scalars(
                select(Entity).where(Entity.space_id == SPACE_ID)
            ).all()
        }
        self.assertTrue(
            {"海军司令部", "R-18限制区", "实弹射击"} <= names,
            f"status={result.run.status} counts={result.counts} names={sorted(names)} "
            f"warnings={result.run.warnings}",
        )
        event = self.db.scalar(
            select(ReportEvent).where(ReportEvent.title.contains("R-18"))
        )
        assert event is not None
        self.assertEqual(event.event_type, "实弹射击")
        self.assertIsNotNone(event.location_entity_id)
        self.assertTrue(event.participant_entity_ids)
        assertions = self.db.scalars(
            select(Assertion).where(Assertion.space_id == SPACE_ID)
        ).all()
        self.assertEqual(len(assertions), 2)
        self.assertTrue(all(item.event_id == event.id for item in assertions))
        self.assertTrue(
            all(item.status == "published" for item in assertions),
            [(item.id, item.status) for item in assertions],
        )

    def test_event_without_valid_entity_still_persists_for_review(self) -> None:
        content = "2026年12月5日，在某责任区进行联合演练。".encode("utf-8")

        result = self.ingest(
            content=content,
            title="泛化地点事件",
            filename="generic-event.txt",
        )

        self.assertIn(result.run.status, {"success", "success_with_warnings"})
        event = self.db.scalar(
            select(ReportEvent).where(
                ReportEvent.title.contains("联合演练"),
                ReportEvent.deleted_at.is_(None),
            )
        )
        assert event is not None
        self.assertEqual(event.status, "review")
        self.assertEqual(event.review_status, "pending")
        self.assertFalse(event.participant_entity_ids)
        self.assertIsNone(event.location_entity_id)

    def test_naive_report_time_uses_declared_timezone(self) -> None:
        parsed = _parse_datetime(
            "2026-10-20T18:10:00",
            "issued_at",
            timezone="Asia/Shanghai",
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed.isoformat(), "2026-10-20T10:10:00+00:00")

    def test_repairs_a_chunk_limit_warning_when_chunk_count_is_below_limit(
        self,
    ) -> None:
        report = Report(
            id="spurious-chunk-report",
            space_id=SPACE_ID,
            graph_id="default",
            current_version_id="spurious-chunk-version",
            title="短报文",
            parse_status="warning",
            owner_subject=VIEWER.subject,
        )
        self.db.add(report)
        version = ReportVersion(
            id="spurious-chunk-version",
            report_id=report.id,
            version_number=1,
            original_name="short.txt",
            file_fingerprint="spurious-chunk-fingerprint",
        )
        self.db.add(version)
        run = ExtractionRun(
            id="spurious-chunk-run",
            space_id=SPACE_ID,
            report_id=report.id,
            report_version_id=version.id,
            dedupe_key="spurious-chunk-dedupe",
            status="success_with_warnings",
            stage_status={
                "segment": {
                    "status": "success",
                    "chunk_count": 1,
                    "max_chunks": 2000,
                    "truncated": True,
                    "warnings": [{"code": "chunk_limit", "message": "误报"}],
                }
            },
            warnings=[
                {"code": "facts_require_review", "message": "待审核"},
                {"code": "chunk_limit", "message": "误报"},
            ],
        )
        self.db.add(run)
        self.db.flush()
        self.db.add(
            ReportChunk(
                id="spurious-chunk",
                space_id=SPACE_ID,
                report_id=report.id,
                report_version_id=version.id,
                extraction_run_id=run.id,
                chunk_index=0,
                char_start=0,
                char_end=1613,
                text="短报文",
                text_hash=sha256(b"short").hexdigest(),
                chunk_metadata={
                    "document_truncated": True,
                    "max_chunks": 2000,
                },
            )
        )
        self.db.commit()

        self.assertGreaterEqual(repair_informational_report_statuses(self.db), 1)
        self.db.refresh(run)
        self.assertEqual(run.status, "success")
        self.assertNotIn("chunk_limit", {item["code"] for item in run.warnings})
        self.assertFalse(run.stage_status["segment"]["truncated"])
        self.assertEqual(run.stage_status["segment"]["warnings"], [])

    def test_repairs_historical_successful_ocr_notice(self) -> None:
        report = Report(
            id="ocr-success-report",
            space_id=SPACE_ID,
            graph_id="default",
            current_version_id="ocr-success-version",
            title="扫描报文",
            parse_status="warning",
            owner_subject=VIEWER.subject,
        )
        self.db.add(report)
        version = ReportVersion(
            id="ocr-success-version",
            report_id=report.id,
            version_number=1,
            original_name="scan.pdf",
            file_fingerprint="ocr-success-fingerprint",
            parse_warnings=[
                {
                    "code": "pdf_ocr",
                    "message": "PDF 无文本层页面已通过 OCR 识别：1。",
                }
            ],
        )
        self.db.add(version)
        notice = {
            "code": "pdf_ocr",
            "message": "PDF 无文本层页面已通过 OCR 识别：1。",
        }
        run = ExtractionRun(
            id="ocr-success-run",
            space_id=SPACE_ID,
            report_id=report.id,
            report_version_id=version.id,
            dedupe_key="ocr-success-dedupe",
            status="success_with_warnings",
            stage_status={"validate": {"status": "success", "warnings": [notice]}},
            warnings=[notice],
        )
        self.db.add(run)
        self.db.commit()

        self.assertGreaterEqual(repair_informational_report_statuses(self.db), 1)
        self.db.refresh(run)
        self.assertEqual(run.status, "success")
        self.assertEqual(run.warnings, [])
        self.assertEqual(run.stage_status["validate"]["warnings"], [])
        self.assertEqual(version.parse_warnings, [])

    def test_scanned_pdf_without_ocr_text_reports_ocr_required(self) -> None:
        values: dict[str, bytes] = {}

        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://{len(values) + 1}"
            values[uri] = content
            return uri

        empty = ParsedDocument(
            text="",
            media_type="application/pdf",
            page_count=1,
            blocks=[],
            metadata={"ocr_required": True},
            warnings=[
                {
                    "code": "ocr_required",
                    "message": "PDF 无可用文本层",
                }
            ],
        )
        with (
            patch.object(storage, "save_bytes", side_effect=save_bytes),
            patch.object(
                storage,
                "read_bytes",
                side_effect=lambda uri: values[uri],
            ),
            patch(
                "app.report_graph.service.parse_report_file",
                return_value=empty,
            ),
        ):
            created = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="scan.pdf",
                content=b"%PDF-1.4 fake",
                options=ReportIngestOptions(title="scan"),
                viewer=VIEWER,
            )
            result = process_extraction_run(
                self.db,
                run_id=created.run.id,
                space_id=SPACE_ID,
            )
        self.assertEqual(result.run.status, "ocr_required")
        self.assertIn("OCR_REQUIRED", result.run.error_message)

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

    def test_model_payload_repair_reanchors_mismatched_quote_to_surface(self) -> None:
        text = "2025-12-16 A-3101 位于苏澳南侧仓库码头，执行近岸警戒。"
        payload = {
            "mentions": [
                {
                    "mention_id": "m1",
                    "surface": "A-3101",
                    "candidate_type": "Equipment",
                    "candidate_types": ["Equipment"],
                    "attributes": {},
                    "evidence": {
                        "quote": "苏澳南侧仓库码头",
                        "char_start": text.index("苏澳"),
                        "char_end": text.index("苏澳") + len("苏澳南侧仓库码头"),
                    },
                    "confidence": 0.9,
                }
            ],
            "relations": [],
            "events": [],
        }

        repaired = _repair_model_payload(payload, text)

        self.assertEqual([item["mention_id"] for item in repaired["mentions"]], ["m1"])
        evidence = repaired["mentions"][0]["evidence"]
        self.assertIn("A-3101", evidence["quote"])
        self.assertEqual(
            text[evidence["char_start"] : evidence["char_end"]],
            evidence["quote"],
        )

    def test_model_payload_repair_drops_unlocatable_surface(self) -> None:
        payload = {
            "mentions": [
                {
                    "mention_id": "m1",
                    "surface": "不存在的舰名",
                    "candidate_type": "Equipment",
                    "candidate_types": ["Equipment"],
                    "attributes": {},
                    "evidence": {
                        "quote": "A-3101",
                        "char_start": 0,
                        "char_end": 6,
                    },
                    "confidence": 0.9,
                }
            ],
            "relations": [],
            "events": [],
        }

        repaired = _repair_model_payload(payload, "A-3101 位于码头。")

        self.assertEqual(repaired["mentions"], [])

    def test_non_canonical_entities_are_filtered_before_persistence(self) -> None:
        evidence = ExtractionEvidence(
            quote="海锋一号",
            char_start=0,
            char_end=4,
            page_number=1,
            paragraph_number=1,
        )
        bundle = ExtractionBundle(
            mentions=[
                ExtractionMention(
                    mention_id="m1",
                    surface="海锋一号",
                    candidate_type="Equipment",
                    candidate_types=("Equipment",),
                    attributes={},
                    evidence=evidence,
                    confidence=0.95,
                ),
                ExtractionMention(
                    mention_id="m2",
                    surface="12月4日18:20",
                    candidate_type="Other",
                    candidate_types=("Other",),
                    attributes={},
                    evidence=ExtractionEvidence(
                        quote="12月4日18:20",
                        char_start=5,
                        char_end=16,
                        page_number=1,
                        paragraph_number=1,
                    ),
                    confidence=0.99,
                ),
                ExtractionMention(
                    mention_id="m3",
                    surface="该锚地",
                    candidate_type="Facility",
                    candidate_types=("Facility",),
                    attributes={},
                    evidence=ExtractionEvidence(
                        quote="该锚地",
                        char_start=17,
                        char_end=20,
                        page_number=1,
                        paragraph_number=1,
                    ),
                    confidence=0.99,
                ),
                ExtractionMention(
                    mention_id="m4",
                    surface="云雀二号",
                    candidate_type="Equipment",
                    candidate_types=("Equipment",),
                    attributes={},
                    evidence=ExtractionEvidence(
                        quote="云雀二号",
                        char_start=21,
                        char_end=25,
                        page_number=1,
                        paragraph_number=1,
                    ),
                    confidence=0.95,
                ),
            ],
            relations=[
                ExtractionRelation(
                    relation_id="r1",
                    subject_mention_id="m1",
                    predicate_raw="伴航",
                    object_mention_id="m4",
                    time_expression="",
                    modality="actual",
                    source_stance="own_assessment",
                    speaker_mention_id="m3",
                    roles={},
                    evidence=ExtractionEvidence(
                        quote="伴航",
                        char_start=5,
                        char_end=7,
                        page_number=1,
                        paragraph_number=1,
                    ),
                    confidence=0.9,
                    credibility=0.9,
                    certainty=0.9,
                )
            ],
        )

        filtered, dropped = _canonicalize_bundle(bundle)

        self.assertEqual(dropped, 2)
        self.assertEqual(
            [item.surface for item in filtered.mentions],
            ["海锋一号", "云雀二号"],
        )
        attached = filtered.mentions[0].attributes["extracted_attributes"]
        self.assertEqual(
            attached["time_reference"][0]["value"],
            "12月4日18:20",
        )
        attached_locations = filtered.mentions[1].attributes["extracted_attributes"]
        self.assertEqual(
            attached_locations["location_reference"][0]["value"],
            "该锚地",
        )
        self.assertEqual(len(filtered.relations), 1)
        self.assertIsNone(filtered.relations[0].speaker_mention_id)

    def test_composite_entity_boundaries_and_type_overrides_are_applied(self) -> None:
        values = [
            ("完成阵地", "Facility"),
            ("为临海舰", "Equipment"),
            ("在2026年10月20日18时以前仍属临海舰", "Equipment"),
            ("东经120度12分并靠泊白鹭岛保障基地", "Facility"),
            ("中国海军海风-2026防空分队将海风-21地空导弹阵地", "Facility"),
            ("日期区", "Location"),
            ("港口", "Facility"),
            ("甲型无人艇保障组", "Organization"),
            ("海蓝观察站", "Facility"),
        ]
        mentions = []
        for index, (surface, candidate_type) in enumerate(values):
            start = index * 20
            mentions.append(
                ExtractionMention(
                    mention_id=f"m{index + 1}",
                    surface=surface,
                    candidate_type=candidate_type,
                    candidate_types=(candidate_type,),
                    attributes={},
                    evidence=ExtractionEvidence(
                        quote=surface,
                        char_start=start,
                        char_end=start + len(surface),
                        page_number=1,
                        paragraph_number=1,
                    ),
                    confidence=0.9,
                )
            )

        filtered, dropped = _canonicalize_bundle(
            ExtractionBundle(mentions=mentions, relations=[], events=[])
        )

        self.assertEqual(dropped, 7)
        self.assertEqual(
            [(item.surface, item.candidate_type) for item in filtered.mentions],
            [
                ("甲型无人艇保障组", "Equipment"),
                ("海蓝观察站", "Organization"),
            ],
        )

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

    def test_generic_model_mentions_are_filtered_before_validation(self) -> None:
        text = (
            "台湾海军通常围绕海域掌握开展工作，用于检查系统。"
            "台湾海军在责任区活动，协同单位参与。"
        )

        def mention(
            mention_id: str,
            surface: str,
            candidate_type: str,
        ) -> dict:
            start = text.index(surface)
            return {
                "mention_id": mention_id,
                "surface": surface,
                "candidate_type": candidate_type,
                "candidate_types": [candidate_type],
                "attributes": {},
                "evidence": {
                    "quote": surface,
                    "char_start": start,
                    "char_end": start + len(surface),
                },
                "confidence": 0.78,
            }

        repaired = _repair_model_payload(
            {
                "mentions": [
                    mention("m1", "台湾海军", "Organization"),
                    mention("m2", "台湾海军通常围绕海域", "Location"),
                    mention("m3", "用于检查系统", "Equipment"),
                    mention("m4", "责任区", "Location"),
                    mention("m5", "协同单位", "Organization"),
                ],
                "relations": [],
                "events": [],
            },
            text,
        )

        self.assertEqual(
            [item["mention_id"] for item in repaired["mentions"]],
            ["m1"],
        )

    def test_generic_rule_fallback_mentions_are_filtered(self) -> None:
        text = (
            "台湾海军通常围绕海域掌握开展工作，用于检查系统。"
            "台湾海军在责任区活动，协同单位参与。"
            "测试海域甲和测试港区丙属于测试海域和测试港区。"
        )

        def mention(
            mention_id: str,
            surface: str,
            candidate_type: str,
        ) -> ExtractionMention:
            start = text.index(surface)
            return ExtractionMention(
                mention_id=mention_id,
                surface=surface,
                candidate_type=candidate_type,
                candidate_types=(candidate_type,),
                attributes={},
                evidence=ExtractionEvidence(
                    quote=surface,
                    char_start=start,
                    char_end=start + len(surface),
                    page_number=1,
                    paragraph_number=1,
                ),
                confidence=0.78,
            )

        canonical, dropped = _canonicalize_bundle(
            ExtractionBundle(
                mentions=[
                    mention("m1", "台湾海军", "Organization"),
                    mention("m2", "台湾海军通常围绕海域", "Location"),
                    mention("m3", "用于检查系统", "Equipment"),
                    mention("m4", "责任区", "Location"),
                    mention("m5", "协同单位", "Organization"),
                    mention("m6", "测试海域甲", "Location"),
                    mention("m7", "测试港区丙", "Facility"),
                    mention("m8", "测试海域", "Location"),
                    mention("m9", "测试港区", "Facility"),
                ]
            )
        )

        self.assertEqual(
            [item.mention_id for item in canonical.mentions],
            ["m1", "m6", "m7"],
        )
        self.assertEqual(dropped, 6)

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

    def test_reconcile_route_uses_current_graph_projection(self) -> None:
        self.ingest()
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
        response = TestClient(app).post("/api/report-graph/sync/reconcile")
        self.assertEqual(response.status_code, 200, response.text)
        payload = response.json()
        self.assertIn("consistent", payload)
        self.assertIn("drift_count", payload)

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
            filename="independent-report.txt",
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
        self.assertEqual(
            returned_ids,
            {item.id for item in first_entities if item.review_status == "approved"},
        )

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
        connected_ids = {
            value
            for edge in overview["edges"]
            for value in (edge["source"], edge["target"])
            if value
        }
        self.assertEqual(
            {item["id"] for item in overview["nodes"]},
            connected_ids,
        )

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

    def test_graph_overview_paginates_fixed_node_pages(self) -> None:
        created = self.ingest()
        source_assertion = self.db.scalar(select(Assertion).limit(1))
        self.assertIsNotNone(source_assertion)
        source_mention = self.db.scalar(
            select(EntityMention).where(
                EntityMention.report_id == created.report.id,
                EntityMention.entity_id.is_not(None),
            )
        )
        self.assertIsNotNone(source_mention)
        anchor_id = source_assertion.subject_entity_id
        self.db.add_all(
            [
                Entity(
                    space_id=SPACE_ID,
                    graph_id="default",
                    entity_type="Equipment",
                    canonical_name=f"分页测试实体{i:03d}",
                    canonical_key=f"pagination-entity-{i:03d}",
                    status="active",
                    review_status="approved",
                    confidence=0.9 - i * 0.001,
                )
                for i in range(60)
            ]
        )
        self.db.flush()
        entities = list(
            self.db.scalars(
                select(Entity)
                .where(Entity.canonical_key.like("pagination-entity-%"))
                .order_by(Entity.canonical_key.asc())
            ).all()
        )
        for index, entity in enumerate(entities):
            self.db.add(
                EntityMention(
                    space_id=SPACE_ID,
                    report_id=source_mention.report_id,
                    report_version_id=source_mention.report_version_id,
                    extraction_run_id=source_mention.extraction_run_id,
                    chunk_id=source_mention.chunk_id,
                    surface_form=entity.canonical_name,
                    candidate_types=["Equipment"],
                    normalized_form=entity.canonical_name,
                    entity_id=entity.id,
                    evidence_id=source_mention.evidence_id,
                    status="active",
                )
            )
            self.db.add(
                Assertion(
                    space_id=SPACE_ID,
                    graph_id="default",
                    subject_entity_id=anchor_id,
                    predicate_id=source_assertion.predicate_id,
                    object_entity_id=entity.id,
                    extraction_run_id=source_assertion.extraction_run_id,
                    report_version_id=source_assertion.report_version_id,
                    confidence=0.9,
                    status="published",
                    assertion_key=f"pagination-{index:03d}",
                    fact_key=f"pagination-fact-{index:03d}",
                )
            )
        self.db.commit()

        first_page = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            page=1,
            page_size=50,
            include_unreviewed=True,
        )
        pages = [
            graph_overview(
                self.db,
                space_id=SPACE_ID,
                viewer=VIEWER,
                graph_id="default",
                page=page,
                page_size=50,
                include_unreviewed=True,
            )
            for page in range(1, first_page["total_pages"] + 1)
        ]
        self.assertEqual(first_page["seed_node_count"], 50)
        self.assertGreaterEqual(first_page["rendered_node_count"], 50)
        self.assertTrue(first_page["has_next"])
        self.assertEqual(len(pages), first_page["total_pages"])
        self.assertFalse(pages[-1]["has_next"])
        seed_node_ids = [node_id for page in pages for node_id in page["seed_node_ids"]]
        self.assertEqual(len(seed_node_ids), len(set(seed_node_ids)))
        self.assertEqual(
            len(seed_node_ids),
            pages[0]["total_nodes"],
        )
        for page in pages:
            node_ids = {node["id"] for node in page["nodes"]}
            self.assertEqual(len(node_ids), len(page["nodes"]))
            for edge in page["edges"]:
                self.assertIn(edge["source"], node_ids)
                self.assertTrue(not edge["target"] or edge["target"] in node_ids)
        subgraph_page = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=anchor_id,
            graph_id="default",
            hops=1,
            page=1,
            page_size=1,
            max_nodes=2,
            include_unreviewed=True,
        )
        subgraph_node_ids = {node["id"] for node in subgraph_page["nodes"]}
        self.assertGreater(len(subgraph_node_ids), 2)
        for edge in subgraph_page["edges"]:
            self.assertIn(edge["source"], subgraph_node_ids)
            self.assertTrue(
                not edge["target"] or edge["target"] in subgraph_node_ids
            )

    def test_evidence_graph_pages_expand_context_around_semantic_seeds(self) -> None:
        self.ingest()
        full = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            page=1,
            page_size=500,
            mode="evidence",
            evidence_depth="evidence",
            include_unreviewed=True,
        )
        semantic_ids = {
            node["id"] for node in full["nodes"] if node["kind"] in {"entity", "event"}
        }
        first_page = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            page=1,
            page_size=2,
            mode="evidence",
            evidence_depth="evidence",
            include_unreviewed=True,
        )
        pages = [
            graph_overview(
                self.db,
                space_id=SPACE_ID,
                viewer=VIEWER,
                graph_id="default",
                page=page,
                page_size=2,
                mode="evidence",
                evidence_depth="evidence",
                include_unreviewed=True,
            )
            for page in range(1, first_page["total_pages"] + 1)
        ]

        self.assertEqual(first_page["total_nodes"], len(semantic_ids))
        self.assertEqual(
            {node_id for page in pages for node_id in page["seed_node_ids"]},
            semantic_ids,
        )
        for page in pages:
            node_ids = {node["id"] for node in page["nodes"]}
            self.assertEqual(len(node_ids), len(page["nodes"]))
            self.assertTrue(
                any(
                    node["kind"] in {"assertion", "evidence", "report", "report_chunk"}
                    for node in page["nodes"]
                )
            )
            for edge in page["edges"]:
                self.assertIn(edge["source"], node_ids)
                self.assertTrue(not edge["target"] or edge["target"] in node_ids)

    def test_graph_overview_omits_non_canonical_and_generic_entities(self) -> None:
        self.ingest()
        assertion = self.db.scalar(select(Assertion).limit(1))
        self.assertIsNotNone(assertion)
        entity = self.db.get(Entity, assertion.subject_entity_id)
        self.assertIsNotNone(entity)
        entity.entity_type = "Other"
        entity.canonical_name = "12月4日18:20"
        generic = Entity(
            space_id=SPACE_ID,
            graph_id="default",
            entity_type="Facility",
            canonical_name="该锚地",
            canonical_key="facility:该锚地",
            status="active",
            review_status="approved",
            confidence=0.99,
        )
        self.db.add(generic)
        self.db.commit()

        overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            max_nodes=200,
        )
        visible_ids = {item["id"] for item in overview["nodes"]}
        self.assertNotIn(entity.id, visible_ids)
        self.assertNotIn(generic.id, visible_ids)
        listed_ids = {
            item["id"]
            for item in list_entities(
                self.db,
                space_id=SPACE_ID,
                viewer=VIEWER,
                page=1,
                page_size=200,
            )["entries"]
        }
        self.assertNotIn(entity.id, listed_ids)
        self.assertNotIn(generic.id, listed_ids)
        self.assertTrue(
            all(
                item["entity_type"]
                in {
                    "Person",
                    "Organization",
                    "Country",
                    "Location",
                    "Facility",
                    "Equipment",
                    "Event",
                }
                for item in overview["nodes"]
            )
        )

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
            f"/api/report-graph/reports/{result.report.id}/chunks",
            f"/api/report-graph/reports/{result.report.id}/mentions",
            f"/api/report-graph/reports/{result.report.id}/assertions",
            f"/api/report-graph/reports/{result.report.id}/events",
            f"/api/report-graph/reports/{result.report.id}/timeline",
            "/api/report-graph/timeline",
            "/api/report-graph/entities",
            f"/api/report-graph/entities/{entity.id}",
            f"/api/report-graph/entities/{entity.id}/subgraph",
            "/api/report-graph/entity-alignments",
            "/api/report-graph/graph-overview",
            "/api/report-graph/assertions",
            f"/api/report-graph/assertions/{assertion.id}",
            "/api/report-graph/events",
            f"/api/report-graph/events/{event.id}",
            "/api/report-graph/event-alignments",
            f"/api/report-graph/evidence/{evidence.id}",
            "/api/report-graph/hard-cases",
            "/api/report-graph/terms",
            "/api/report-graph/sync",
            "/api/report-graph/sync/dead-letters",
        ]
        for url in urls:
            response = client.get(url)
            self.assertEqual(
                response.status_code,
                200,
                f"{url}: {response.text}",
            )
        canonical_graph = client.get(
            f"/api/report-graph/entities/{entity.id}/subgraph",
            params={
                "hops": 1,
                "max_nodes": 250,
                "page": 1,
                "page_size": 100,
                "mode": "canonical",
            },
        )
        evidence_graph = client.get(
            f"/api/report-graph/entities/{entity.id}/subgraph",
            params={
                "hops": 2,
                "max_nodes": 250,
                "mode": "evidence",
                "evidence_depth": "evidence",
            },
        )
        three_hop_graph = client.get(
            f"/api/report-graph/entities/{entity.id}/subgraph",
            params={"hops": 3, "max_nodes": 250, "mode": "canonical"},
        )
        self.assertEqual(canonical_graph.status_code, 200, canonical_graph.text)
        self.assertEqual(evidence_graph.status_code, 200, evidence_graph.text)
        self.assertEqual(three_hop_graph.status_code, 200, three_hop_graph.text)
        self.assertNotIn(
            "evidence",
            {item["kind"] for item in canonical_graph.json()["nodes"]},
        )
        self.assertEqual(canonical_graph.json()["page"], 1)
        self.assertEqual(canonical_graph.json()["page_size"], 100)
        self.assertIn("seed_node_ids", canonical_graph.json())
        self.assertIn(
            "evidence",
            {item["kind"] for item in evidence_graph.json()["nodes"]},
        )
        self.assertGreaterEqual(
            len(three_hop_graph.json()["nodes"]),
            len(canonical_graph.json()["nodes"]),
        )
        entity_detail = client.get(f"/api/report-graph/entities/{entity.id}").json()
        self.assertTrue(
            all(isinstance(alias, str) for alias in entity_detail["aliases"])
        )
        self.assertIn("alias_records", entity_detail)
        self.assertIn("attribute_evidence", entity_detail)
        self.assertTrue(entity_detail["mentions"])
        self.assertTrue(all(item["report_title"] for item in entity_detail["mentions"]))
        self.assertTrue(
            all(
                item["extraction_run_id"] == result.run.id
                for item in entity_detail["mentions"]
            )
        )
        self.assertLessEqual(len(entity_detail["resolution_decisions"]), 1)
        self.assertEqual(
            client.get("/api/report-graph/audit").status_code,
            403,
        )

    def test_retry_after_rule_fallback_uses_current_platform_model(self) -> None:
        result = self.ingest()
        result.run.stage_status = {
            "rule_profile": {
                "source": "default",
                "version": "report-graph-default-rules-v5",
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
        full_range = parse_temporal_expression(
            "2026-12-04 05:30 至 2026-12-04 07:00",
            ANCHOR,
            timezone="Asia/Shanghai",
        )
        self.assertEqual(full_range.expression_type, "absolute_range")
        self.assertEqual(
            full_range.normalized_start.isoformat(),
            "2026-12-03T21:30:00+00:00",
        )
        self.assertEqual(
            full_range.normalized_end.isoformat(),
            "2026-12-03T23:00:00+00:00",
        )
        iso_offset_range = parse_temporal_expression(
            "2020-12-18T07:00:00+08:00~2020-12-18T17:00:00+08:00",
            ANCHOR,
            timezone="Asia/Shanghai",
        )
        self.assertEqual(iso_offset_range.expression_type, "absolute_range")
        self.assertEqual(
            iso_offset_range.normalized_start.isoformat(),
            "2020-12-17T23:00:00+00:00",
        )
        self.assertEqual(
            iso_offset_range.normalized_end.isoformat(),
            "2020-12-18T09:00:00+00:00",
        )
        iso_fractional_range = parse_temporal_expression(
            "2020-12-18T07:00:00.000Z~2020-12-18T09:00:00.000Z",
            ANCHOR,
            timezone="Asia/Shanghai",
        )
        self.assertEqual(
            iso_fractional_range.normalized_start.isoformat(),
            "2020-12-18T07:00:00+00:00",
        )
        self.assertEqual(
            iso_fractional_range.normalized_end.isoformat(),
            "2020-12-18T09:00:00+00:00",
        )
        dashed = parse_temporal_expression(
            "12-04 20:10",
            ANCHOR,
            timezone="Asia/Shanghai",
        )
        self.assertEqual(
            dashed.normalized_start.isoformat(),
            "2026-12-04T12:10:00+00:00",
        )

    def test_repair_legacy_iso_range_assertion_times_is_idempotent(self) -> None:
        assertion = Assertion(
            space_id=SPACE_ID,
            graph_id="default",
            subject_entity_id="entity-subject",
            predicate_id="predicate-fire",
            object_entity_id="entity-zone",
            extraction_run_id="run-temporal-repair",
            report_version_id="version-temporal-repair",
            valid_from=datetime(2020, 12, 17, 16, 0, tzinfo=UTC),
            valid_to=datetime(2020, 12, 12, 16, 0, tzinfo=UTC),
            occurred_at=datetime(2020, 12, 17, 16, 0, tzinfo=UTC),
            lower_bound=datetime(2020, 12, 17, 16, 0, tzinfo=UTC),
            upper_bound=datetime(2020, 12, 12, 16, 0, tzinfo=UTC),
            time_granularity="range",
            timezone="Asia/Shanghai",
            time_raw_text=(
                "2020-12-18T07:00:00+08:00~2020-12-18T17:00:00+08:00"
            ),
            time_inferred_by="explicit_date_range",
            validity_state="closed",
            time_precision="range",
            status="published",
            assertion_key="repair-assertion-key",
            fact_key="repair-fact-key",
        )
        self.db.add(assertion)
        self.db.commit()

        self.assertEqual(repair_legacy_iso_range_assertion_times(self.db), 1)
        self.db.refresh(assertion)
        self.assertEqual(
            assertion.valid_from.isoformat(),
            "2020-12-17T23:00:00+00:00",
        )
        self.assertEqual(
            assertion.valid_to.isoformat(),
            "2020-12-18T09:00:00+00:00",
        )
        self.assertEqual(
            assertion.time_inferred_by,
            "explicit_datetime_range",
        )
        self.assertEqual(repair_legacy_iso_range_assertion_times(self.db), 0)

    def test_relative_time_uses_issued_at_from_report_header(self) -> None:
        result = self.ingest(
            content=(
                "签发时间：2026-12-05 08:30\n\n"
                "昨日凌晨，蓝鲸联合演训指挥部所属海锋一号离开东岸甲训练港。"
            ).encode("utf-8"),
            issued_at=None,
        )

        self.assertEqual(
            result.report.issued_at.astimezone(
                ZoneInfo("Asia/Shanghai")
            ).isoformat(),
            "2026-12-05T08:30:00+08:00",
        )
        event = self.db.scalar(
            select(ReportEvent).where(
                ReportEvent.title.contains("海锋一号"),
                ReportEvent.time_start.is_not(None),
            )
        )
        assert event is not None
        self.assertEqual(
            event.time_start.astimezone(ZoneInfo("Asia/Shanghai")).isoformat(),
            "2026-12-04T00:00:00+08:00",
        )

    def test_relative_time_uses_declared_header_timezone(self) -> None:
        inferred = _infer_report_datetime(
            "签发时间：2026-12-05 08:30（Asia/Shanghai）",
            timezone="UTC",
        )
        self.assertIsNotNone(inferred)
        assert inferred is not None
        self.assertEqual(
            inferred.isoformat(),
            "2026-12-05T00:30:00+00:00",
        )
        result = self.ingest(
            content=(
                "签发时间：2026-12-05 08:30（Asia/Shanghai）\n\n"
                "昨日凌晨，海锋一号离开东岸甲训练港。"
            ).encode("utf-8"),
            issued_at=None,
            timezone="UTC",
        )
        event = self.db.scalar(
            select(ReportEvent).where(
                ReportEvent.title.contains("海锋一号"),
                ReportEvent.time_start.is_not(None),
            )
        )
        assert event is not None
        self.assertEqual(
            event.time_start.isoformat(),
            "2026-12-03T16:00:00+00:00",
        )

    def test_clock_only_sentence_inherits_date_from_same_paragraph(self) -> None:
        self.ingest(
            content=(
                "签发时间：2026-12-05 08:30（Asia/Shanghai）\n\n"
                "2026年12月4日00:10，海锋一号开始巡逻。"
                "07:00与云雀二号会合。"
            ).encode("utf-8"),
            issued_at=None,
        )
        event = self.db.scalar(
            select(ReportEvent).where(
                ReportEvent.time_start.is_not(None),
                ReportEvent.time_start
                == datetime(
                    2026,
                    12,
                    3,
                    23,
                    0,
                    tzinfo=UTC,
                ),
            )
        )
        assert event is not None
        self.assertEqual(
            event.time_start.astimezone(ZoneInfo("Asia/Shanghai")).isoformat(),
            "2026-12-04T07:00:00+08:00",
        )

    def test_clock_only_expression_does_not_cross_line_boundaries(self) -> None:
        same_line = "2026年12月4日00:10开始巡逻，07:00会合。"
        same_line_start = same_line.index("07:00")
        self.assertEqual(
            _contextual_time_expression(
                "07:00",
                SimpleNamespace(char_start=same_line_start),
                same_line,
            ),
            "2026年12月4日 07:00",
        )
        next_line = "2026年12月4日00:10开始巡逻。\n07:00会合。"
        next_line_start = next_line.index("07:00")
        self.assertEqual(
            _contextual_time_expression(
                "07:00",
                SimpleNamespace(char_start=next_line_start),
                next_line,
            ),
            "07:00",
        )

    def test_event_time_fallback_does_not_borrow_from_adjacent_line(self) -> None:
        text = "12-04 18:20 海燕三号 离开东岸乙锚地\n海燕三号隶属东岸演练保障队"
        start = text.index("海燕三号隶属")
        evidence = SimpleNamespace(
            char_start=start,
            char_end=len(text),
            quote="海燕三号隶属东岸演练保障队",
        )
        relation = SimpleNamespace(
            time_expression="",
            evidence=evidence,
        )

        self.assertEqual(
            _relation_time_expression(relation, text),
            "",
        )

    def test_relation_lexicon_repairs_entered_alias_mapping(self) -> None:
        seed_default_lexicon(self.db, SPACE_ID)
        relation_term = self.db.scalar(
            select(RelationLexicon).where(
                RelationLexicon.space_id == SPACE_ID,
                RelationLexicon.surface_form == "进入",
            )
        )
        assert relation_term is not None
        relation_term.canonical_predicate_name = "经过"
        self.db.commit()

        seed_default_lexicon(self.db, SPACE_ID)
        self.db.refresh(relation_term)

        self.assertEqual(
            relation_term.canonical_predicate_name,
            "进入",
        )

    def test_end_to_end_extraction_persists_facts_evidence_and_outbox(self) -> None:
        result = self.ingest()
        self.assertIn(
            result.run.status,
            {"success", "success_with_warnings"},
        )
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

    def test_timeline_only_returns_published_items_with_time(self) -> None:
        self.ingest()

        result = timeline(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
        )

        self.assertGreater(result["total"], 0)
        self.assertTrue(all(item["start"] is not None for item in result["entries"]))
        self.assertTrue(
            all(
                item["status"] in {"published", "approved"}
                for item in result["entries"]
            )
        )

    def test_event_reextraction_requires_review_before_enriching_legacy_event(
        self,
    ) -> None:
        legacy = ReportEvent(
            space_id=SPACE_ID,
            graph_id="default",
            event_type="patrol",
            title="海锋一号巡逻",
            time_start=None,
            time_end=None,
            participant_entity_ids=["entity-a"],
            status="active",
            review_status="approved",
            confidence=0.9,
        )
        self.db.add(legacy)
        self.db.commit()

        result = align_event(
            self.db,
            space_id=SPACE_ID,
            graph_id="default",
            event_type="patrol",
            title="海锋一号巡逻",
            time_start=ANCHOR,
            time_end=ANCHOR + timedelta(minutes=1),
            location_entity_id=None,
            participant_entity_ids=["entity-a"],
            evidence_id="not-needed-for-legacy-match",
            confidence=0.8,
        )

        self.assertFalse(result.merged)
        self.assertIsNotNone(result.alignment)
        self.assertEqual(result.alignment.target_event_id, legacy.id)
        self.assertEqual(result.alignment.review_status, "pending")
        self.assertEqual(result.event.review_status, "pending")
        self.assertIn("自动阈值 0.950", result.rationale)
        self.assertIsNone(legacy.time_start)

    def test_event_alignment_auto_merge_requires_all_safe_conditions(self) -> None:
        self.ingest()
        evidence = self.db.scalar(select(Evidence).limit(1))
        self.assertIsNotNone(evidence)
        location_id = self.db.scalar(select(Entity.id).limit(1))
        self.assertIsNotNone(location_id)
        target = ReportEvent(
            space_id=SPACE_ID,
            graph_id="default",
            event_type="exercise",
            title="联合演训",
            time_start=ANCHOR,
            time_end=ANCHOR + timedelta(hours=1),
            location_entity_id=location_id,
            participant_entity_ids=["event-safe-entity"],
            status="active",
            review_status="approved",
            confidence=0.99,
        )
        self.db.add(target)
        self.db.commit()

        result = align_event(
            self.db,
            space_id=SPACE_ID,
            graph_id="default",
            event_type="exercise",
            title="联合演训",
            time_start=ANCHOR,
            time_end=ANCHOR + timedelta(hours=1),
            location_entity_id=location_id,
            participant_entity_ids=["event-safe-entity"],
            evidence_id=evidence.id,
            confidence=0.99,
        )

        self.assertTrue(result.merged)
        self.assertEqual(result.event.id, target.id)
        self.assertIsNotNone(result.alignment)
        self.assertEqual(result.alignment.review_status, "approved")
        self.assertIn("自动阈值 0.950", result.rationale)

    def test_reextraction_finds_legacy_published_fact_without_assertion_key(
        self,
    ) -> None:
        report_version_id = "version-reextract"
        legacy = Assertion(
            space_id=SPACE_ID,
            graph_id="default",
            subject_entity_id="entity-subject",
            predicate_id="predicate-patrol",
            object_entity_id="entity-object",
            event_id="event-patrol",
            extraction_run_id="run-legacy",
            report_version_id=report_version_id,
            modality="actual",
            source_stance="own_assessment",
            status="published",
            assertion_key="legacy-without-time",
            fact_key="fact-without-time",
        )
        current = Assertion(
            space_id=SPACE_ID,
            graph_id="default",
            subject_entity_id="entity-subject",
            predicate_id="predicate-patrol",
            object_entity_id="entity-object",
            event_id="event-patrol",
            extraction_run_id="run-current",
            report_version_id=report_version_id,
            occurred_at=ANCHOR,
            modality="actual",
            source_stance="own_assessment",
            status="review",
            assertion_key="current-with-time",
            fact_key="fact-with-time",
        )
        self.db.add_all([legacy, current])
        self.db.commit()

        matched = _find_legacy_published_assertion(
            self.db,
            space_id=SPACE_ID,
            graph_id="default",
            report_version_id=report_version_id,
            subject_entity_id="entity-subject",
            predicate_id="predicate-patrol",
            object_entity_id="entity-object",
            event_id="event-patrol",
            modality="actual",
            source_stance="own_assessment",
            exclude_id=current.id,
        )

        self.assertIsNotNone(matched)
        self.assertEqual(matched.id, legacy.id)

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
            projection_version=rebuilt.storage_version,
            limit=100000,
        )
        self.assertGreater(rebuilt_result.processed, 0)
        self.assertTrue(rebuilt_adapter.documents)
        self.db.add(
            GraphOutbox(
                space_id=SPACE_ID,
                graph_id="default",
                projection_version=rebuilt.storage_version,
                aggregate_type="entity",
                aggregate_id="historical-only",
                operation="upsert",
                version=1,
                payload={"historical": True},
                payload_hash="historical-only",
                status="synced",
            )
        )
        self.db.commit()
        report = reconcile(
            self.db,
            space_id=SPACE_ID,
            projection_version=rebuilt.storage_version,
        )
        self.assertTrue(report["consistent"])
        self.assertEqual(report["historical_outbox_ignored"], 1)
        state = self.db.scalar(
            select(GraphSyncState).where(
                GraphSyncState.projection_version == rebuilt.storage_version
            )
        )
        self.assertIsNotNone(state)
        state_type = state.aggregate_type
        self.db.delete(state)
        self.db.commit()
        drifted = reconcile(
            self.db,
            space_id=SPACE_ID,
            projection_version=rebuilt.storage_version,
        )
        self.assertFalse(drifted["consistent"])
        self.assertGreater(drifted["drift_count"], 0)
        self.assertIn(state_type, drifted["count_drift"])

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
            projection_version=version_one.storage_version,
            resource_id=version_one.resource_id,
        ).resource_id
        resource_two = BKNRestGraphProjectionAdapter(
            space_id=SPACE_ID,
            projection_version=version_two.storage_version,
            resource_id=version_two.resource_id,
        ).resource_id
        self.assertEqual(len({live_resource, resource_one, resource_two}), 3)
        with self.assertRaisesRegex(ValueError, "版本与图适配器版本不一致"):
            process_outbox(
                self.db,
                BKNRestGraphProjectionAdapter(
                    space_id=SPACE_ID,
                    projection_version=version_one.storage_version,
                    resource_id=version_one.resource_id,
                ),
                space_id=SPACE_ID,
                projection_version=version_two.storage_version,
            )

        adapter_one = InMemoryGraphProjectionAdapter()
        adapter_two = InMemoryGraphProjectionAdapter()
        first = process_outbox(
            self.db,
            adapter_one,
            space_id=SPACE_ID,
            projection_version=version_one.storage_version,
        )
        second = process_outbox(
            self.db,
            adapter_two,
            space_id=SPACE_ID,
            projection_version=version_two.storage_version,
        )
        self.assertGreater(first.processed, 0)
        self.assertGreater(second.processed, 0)
        self.assertTrue(adapter_one.documents)
        self.assertTrue(adapter_two.documents)
        outbox_versions = set(
            self.db.scalars(
                select(GraphOutbox.projection_version).where(
                    GraphOutbox.projection_version.in_(
                        (version_one.storage_version, version_two.storage_version)
                    )
                )
            ).all()
        )
        self.assertEqual(
            outbox_versions,
            {version_one.storage_version, version_two.storage_version},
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
            version_one.storage_version,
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

    def test_projection_without_user_token_is_deferred_without_401_dead_letters(
        self,
    ) -> None:
        self.ingest()
        projection_version = current_projection_version(
            self.db,
            space_id=SPACE_ID,
            graph_id="default",
        )
        result = _sync_projection_now(
            self.db,
            space_id=SPACE_ID,
            graph_id="default",
            access_token="",
        )

        self.assertEqual(result.failed, 0)
        self.assertEqual(result.dead_lettered, 0)
        self.assertGreater(result.deferred, 0)
        self.assertEqual(result.reason, "graph_projection_auth_required")
        outbox = list(
            self.db.scalars(
                select(GraphOutbox).where(
                    GraphOutbox.space_id == SPACE_ID,
                    GraphOutbox.graph_id == "default",
                    GraphOutbox.projection_version == projection_version,
                )
            ).all()
        )
        self.assertTrue(outbox)
        self.assertTrue(all(item.status == "pending" for item in outbox))
        self.assertTrue(
            all(item.retry_count == 0 for item in outbox)
        )
        self.assertFalse(
            list(
                self.db.scalars(
                    select(GraphDeadLetter).where(
                        GraphDeadLetter.space_id == SPACE_ID
                    )
                ).all()
            )
        )

    def test_gateway_401_is_deferred_after_one_attempt(self) -> None:
        self.ingest()
        projection_version = current_projection_version(
            self.db,
            space_id=SPACE_ID,
            graph_id="default",
        )

        class AuthExpiredAdapter:
            calls = 0

            def __init__(self) -> None:
                self.projection_version = projection_version

            def upsert(self, **kwargs: Any) -> None:
                self.calls += 1
                raise GraphProjectionAuthRequired("oauth info is not active")

        adapter = AuthExpiredAdapter()
        with patch("app.report_graph.router._adapter", return_value=adapter):
            result = _sync_projection_now(
                self.db,
                space_id=SPACE_ID,
                graph_id="default",
                access_token="expired-token",
            )

        self.assertEqual(adapter.calls, 1)
        self.assertEqual(result.processed, 1)
        self.assertEqual(result.failed, 0)
        self.assertEqual(result.deferred, 1)
        self.assertEqual(result.reason, "graph_projection_auth_required")
        remaining = list(
            self.db.scalars(
                select(GraphOutbox).where(
                    GraphOutbox.space_id == SPACE_ID,
                    GraphOutbox.status == "pending",
                )
            ).all()
        )
        self.assertTrue(remaining)
        self.assertFalse(
            list(
                self.db.scalars(
                    select(GraphOutbox).where(
                        GraphOutbox.space_id == SPACE_ID,
                        GraphOutbox.status == "failed",
                    )
                ).all()
            )
        )

    def test_projection_adapter_classifies_401_as_auth_required(self) -> None:
        class UnauthorizedResponse:
            status_code = 401
            text = '{"error_code":"Public.Unauthorized"}'
            content = b"unauthorized"
            is_error = True

        class FakeClient:
            def request(self, *args: Any, **kwargs: Any) -> UnauthorizedResponse:
                return UnauthorizedResponse()

        adapter = BKNRestGraphProjectionAdapter(
            space_id=SPACE_ID,
            graph_id="default",
            access_token="expired-token",
            client=FakeClient(),  # type: ignore[arg-type]
        )
        with self.assertRaises(GraphProjectionAuthRequired):
            adapter._ensure_schema()

    def test_projection_adapter_does_not_reuse_internal_token_as_oauth(self) -> None:
        adapter = BKNRestGraphProjectionAdapter(
            space_id=SPACE_ID,
            graph_id="default",
        )

        self.assertNotIn("Authorization", adapter.headers)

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

    def test_outbox_retries_mysql_deadlock_with_bounded_backoff(self) -> None:
        deadlock = OperationalError(
            "UPDATE report_graph_outbox",
            {},
            Exception(
                1213,
                "Deadlock found when trying to get lock; try restarting transaction",
            ),
        )
        expected = OutboxProcessResult(
            processed=1,
            succeeded=1,
            skipped=0,
            failed=0,
            dead_lettered=0,
            deferred=0,
            reason="",
        )
        with patch(
            "app.report_graph.graph_projection._process_outbox_once",
            side_effect=[deadlock, expected],
        ) as run_once:
            result = process_outbox(
                self.db,
                InMemoryGraphProjectionAdapter(),
                space_id=SPACE_ID,
                worker_id="deadlock-test",
            )

        self.assertIs(result, expected)
        self.assertEqual(run_once.call_count, 2)
        first_worker = run_once.call_args_list[0].kwargs["worker_id"]
        retry_worker = run_once.call_args_list[1].kwargs["worker_id"]
        self.assertEqual(first_worker, "deadlock-test")
        self.assertEqual(retry_worker, "deadlock-test#retry1")

    def test_outbox_does_not_retry_non_deadlock_failure(self) -> None:
        with patch(
            "app.report_graph.graph_projection._process_outbox_once",
            side_effect=RuntimeError("projection failure"),
        ) as run_once:
            with self.assertRaisesRegex(RuntimeError, "projection failure"):
                process_outbox(
                    self.db,
                    InMemoryGraphProjectionAdapter(),
                    space_id=SPACE_ID,
                    worker_id="non-deadlock",
                )
        self.assertEqual(run_once.call_count, 1)

    def test_outbox_opens_circuit_after_consecutive_projection_failures(
        self,
    ) -> None:
        self.ingest()
        adapter = InMemoryGraphProjectionAdapter()
        adapter.failures.extend(
            RuntimeError(f"projection unavailable {index}")
            for index in range(5)
        )

        result = process_outbox(
            self.db,
            adapter,
            space_id=SPACE_ID,
            limit=1000,
            max_attempts=8,
        )

        self.assertEqual(result.processed, 3)
        self.assertEqual(result.failed, 3)
        self.assertEqual(
            result.reason,
            "graph_projection_consecutive_failures",
        )
        remaining = self.db.scalar(
            select(func.count(GraphOutbox.id)).where(
                GraphOutbox.space_id == SPACE_ID,
                GraphOutbox.status == "pending",
            )
        )
        self.assertGreater(int(remaining or 0), 0)

    def test_graph_write_lock_is_reentrant_for_nested_guards(self) -> None:
        with graph_write_guard(
            self.db,
            space_id=SPACE_ID,
            graph_id="nested-lock-test",
            owner_key="outer",
        ):
            with graph_write_guard(
                self.db,
                space_id=SPACE_ID,
                graph_id="nested-lock-test",
                owner_key="inner",
            ):
                self.assertTrue(True)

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
            projection.storage_version,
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

    def test_review_publish_queues_time_point_projection(self) -> None:
        self.ingest()
        assertion = self.db.scalar(select(Assertion).limit(1))
        assert assertion is not None
        timestamp = datetime(2031, 1, 2, 3, 4, tzinfo=UTC)
        assertion.status = "review"
        assertion.occurred_at = timestamp
        assertion.valid_from = timestamp
        assertion.time_granularity = "second"
        self.db.commit()

        time_id = sha256(
            f"{SPACE_ID}:default:{timestamp.isoformat()}:second".encode("utf-8")
        ).hexdigest()[:16]
        self.db.query(GraphOutbox).filter(
            GraphOutbox.space_id == SPACE_ID,
            GraphOutbox.projection_version == current_projection_version(
                self.db,
                space_id=SPACE_ID,
                graph_id="default",
            ),
            GraphOutbox.aggregate_type == "time_point",
            GraphOutbox.aggregate_id == time_id,
        ).delete(synchronize_session=False)
        self.db.commit()

        result = decide_review(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            payload=ReviewRequest(
                target_type="assertion",
                target_id=assertion.id,
                decision="publish",
                reason="审核发布后应同步时间点投影",
            ),
        )
        self.assertEqual(result["new_status"], "published")
        queued = list(
            self.db.scalars(
                select(GraphOutbox).where(
                    GraphOutbox.space_id == SPACE_ID,
                    GraphOutbox.aggregate_type == "time_point",
                    GraphOutbox.aggregate_id == time_id,
                )
            ).all()
        )
        self.assertEqual(len(queued), 1)
        self.assertEqual(queued[0].status, "pending")
        self.assertEqual(queued[0].version, 1)
        self.assertEqual(
            queued[0].payload.get("time"),
            timestamp.isoformat(),
        )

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

    def test_batch_review_continues_after_an_invalid_item(self) -> None:
        self.ingest()
        assertion = self.db.scalar(select(Assertion).limit(1))
        self.assertIsNotNone(assertion)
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
                processed=1,
                succeeded=1,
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
                            "target_type": "entity",
                            "target_id": "missing-entity",
                        },
                        {
                            "target_type": "assertion",
                            "target_id": assertion.id,
                        },
                    ],
                    "decision": "publish",
                    "reason": "批量确认",
                },
            )

        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["processed"], 1)
        self.assertEqual(response.json()["failed"], 1)
        self.assertIn("candidate_id", response.json()["errors"][0])
        self.db.expire_all()
        self.assertEqual(
            self.db.get(Assertion, assertion.id).status,
            "published",
        )

    def test_review_remains_saved_when_projection_sync_fails(self) -> None:
        self.ingest()
        assertion = self.db.scalar(
            select(Assertion).where(Assertion.status == "review").limit(1)
        ) or self.db.scalar(select(Assertion).limit(1))
        self.assertIsNotNone(assertion)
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
            side_effect=RuntimeError("projection unavailable"),
        ):
            response = TestClient(app).post(
                "/api/report-graph/reviews",
                json={
                    "target_type": "assertion",
                    "target_id": assertion.id,
                    "decision": "publish",
                    "reason": "同步失败仍应保存审核",
                },
            )

        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertTrue(body["saved"])
        self.assertIn("projection unavailable", body["sync"]["error"])
        self.db.expire_all()
        self.assertEqual(
            self.db.get(Assertion, assertion.id).status,
            "published",
        )

    def test_batch_review_accepts_event_without_relations(self) -> None:
        created = self.ingest()
        assertion = self.db.scalar(
            select(Assertion).where(
                Assertion.report_version_id == created.run.report_version_id
            )
        )
        self.assertIsNotNone(assertion)
        participant = self.db.get(Entity, assertion.subject_entity_id)
        self.assertIsNotNone(participant)
        event = ReportEvent(
            space_id=SPACE_ID,
            graph_id="default",
            event_type="行动事件",
            title="批量审核独立事件",
            participant_entity_ids=[participant.id],
            status="candidate",
            review_status="pending",
            confidence=0.8,
        )
        self.db.add(event)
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
        with patch(
            "app.report_graph.router._sync_projection_now",
            return_value=SimpleNamespace(
                processed=1,
                succeeded=1,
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
                            "target_type": "event",
                            "target_id": event.id,
                        }
                    ],
                    "decision": "approve",
                    "reason": "独立事件批量确认",
                },
            )

        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["processed"], 1)
        self.assertEqual(response.json()["failed"], 0)
        self.db.refresh(event)
        self.assertEqual(event.review_status, "approved")
        approved_version = event.version
        repeated = decide_review(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            payload=ReviewRequest(
                target_type="event",
                target_id=event.id,
                decision="approve",
                reason="重复提交应幂等",
            ),
        )
        self.assertTrue(repeated["idempotent"])
        self.db.refresh(event)
        self.assertEqual(event.version, approved_version)

    def test_deleting_report_keeps_independent_event_from_another_report(self) -> None:
        first = self.ingest(
            title="第一份报文",
        )
        second = self.ingest(
            content=SAMPLE_TEXT + "第二份报文补充。".encode("utf-8"),
            title="第二份报文",
            filename="independent-event-report.txt",
        )
        first_assertion = self.db.scalar(
            select(Assertion).where(
                Assertion.report_version_id == first.run.report_version_id
            )
        )
        second_assertion = self.db.scalar(
            select(Assertion).where(
                Assertion.report_version_id == second.run.report_version_id
            )
        )
        assert first_assertion is not None
        assert second_assertion is not None
        first_event = ReportEvent(
            space_id=SPACE_ID,
            graph_id="default",
            event_type="独立事件",
            title="只属于第一份报文的事件",
            participant_entity_ids=[first_assertion.subject_entity_id],
            status="candidate",
            review_status="pending",
        )
        second_event = ReportEvent(
            space_id=SPACE_ID,
            graph_id="default",
            event_type="独立事件",
            title="只属于第二份报文的事件",
            participant_entity_ids=[second_assertion.subject_entity_id],
            status="candidate",
            review_status="pending",
        )
        self.db.add_all([first_event, second_event])
        self.db.flush()
        record_fact_revision(
            self.db,
            target=first_event,
            change_type="initial",
            report_version_id=first.run.report_version_id,
            initial=True,
        )
        record_fact_revision(
            self.db,
            target=second_event,
            change_type="initial",
            report_version_id=second.run.report_version_id,
            initial=True,
        )
        self.db.commit()

        delete_report(
            self.db,
            space_id=SPACE_ID,
            report_id=first.report.id,
            viewer=VIEWER,
        )
        self.db.expire_all()

        self.assertIsNone(self.db.get(ReportEvent, first_event.id))
        retained = self.db.get(ReportEvent, second_event.id)
        self.assertIsNotNone(retained)
        self.assertEqual(retained.title, "只属于第二份报文的事件")

    def test_running_report_cannot_be_deleted(self) -> None:
        created = self.ingest()
        created.run.status = "running"
        self.db.commit()

        with self.assertRaisesRegex(ValueError, "运行中的报文不能删除"):
            delete_report(
                self.db,
                space_id=SPACE_ID,
                report_id=created.report.id,
                viewer=VIEWER,
            )

        self.db.expire_all()
        self.assertIsNotNone(self.db.get(Report, created.report.id))

    def test_hidden_report_independent_event_is_not_listed_or_readable(self) -> None:
        visible_report = Report(
            id="visible-report",
            space_id=SPACE_ID,
            graph_id="default",
            current_version_id="visible-version",
            title="可见报文",
            parse_status="success",
            owner_subject="report-owner",
        )
        hidden_report = Report(
            id="hidden-report",
            space_id=SPACE_ID,
            graph_id="default",
            current_version_id="hidden-version",
            title="隐藏报文",
            parse_status="success",
            owner_subject="report-owner",
        )
        self.db.add_all([visible_report, hidden_report])
        self.db.flush()
        visible_version = ReportVersion(
            id="visible-version",
            report_id=visible_report.id,
            version_number=1,
            original_name="visible.txt",
            file_fingerprint="visible-fingerprint",
        )
        hidden_version = ReportVersion(
            id="hidden-version",
            report_id=hidden_report.id,
            version_number=1,
            original_name="hidden.txt",
            file_fingerprint="hidden-fingerprint",
        )
        self.db.add_all([visible_version, hidden_version])
        self.db.flush()
        visible_report.current_version_id = visible_version.id
        hidden_report.current_version_id = hidden_version.id
        visible_event = ReportEvent(
            id="visible-event",
            space_id=SPACE_ID,
            graph_id="default",
            event_type="独立事件",
            title="可见独立事件",
            status="candidate",
            review_status="pending",
        )
        hidden_event = ReportEvent(
            id="hidden-event",
            space_id=SPACE_ID,
            graph_id="default",
            event_type="独立事件",
            title="隐藏独立事件",
            status="candidate",
            review_status="pending",
        )
        self.db.add_all([visible_event, hidden_event])
        self.db.flush()
        record_fact_revision(
            self.db,
            target=visible_event,
            change_type="initial",
            report_version_id=visible_version.id,
            initial=True,
        )
        record_fact_revision(
            self.db,
            target=hidden_event,
            change_type="initial",
            report_version_id=hidden_version.id,
            initial=True,
        )
        self.db.add_all(
            [
                ReportAcl(
                    space_id=SPACE_ID,
                    report_id=visible_report.id,
                    subject=VIEWER.subject,
                    can_view=True,
                    can_review=False,
                    can_export=False,
                ),
                ReportAcl(
                    space_id=SPACE_ID,
                    report_id=hidden_report.id,
                    subject=VIEWER.subject,
                    can_view=False,
                    can_review=False,
                    can_export=False,
                ),
            ]
        )
        self.db.commit()

        listed = list_events(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            page=1,
            page_size=100,
            status="pending",
        )
        listed_ids = {item["id"] for item in listed["entries"]}
        self.assertIn(visible_event.id, listed_ids)
        self.assertNotIn(hidden_event.id, listed_ids)
        with self.assertRaises(LookupError):
            event_detail(
                self.db,
                space_id=SPACE_ID,
                viewer=VIEWER,
                event_id=hidden_event.id,
            )

    def test_event_alignment_cannot_expose_or_merge_hidden_target_event(self) -> None:
        visible_report = Report(
            id="alignment-visible-report",
            space_id=SPACE_ID,
            graph_id="default",
            current_version_id="alignment-visible-version",
            title="可见对齐来源",
            parse_status="success",
            owner_subject="report-owner",
        )
        hidden_report = Report(
            id="alignment-hidden-report",
            space_id=SPACE_ID,
            graph_id="default",
            current_version_id="alignment-hidden-version",
            title="隐藏对齐目标",
            parse_status="success",
            owner_subject="report-owner",
        )
        self.db.add_all([visible_report, hidden_report])
        self.db.flush()
        visible_version = ReportVersion(
            id="alignment-visible-version",
            report_id=visible_report.id,
            version_number=1,
            original_name="alignment-visible.txt",
            file_fingerprint="alignment-visible-fingerprint",
        )
        hidden_version = ReportVersion(
            id="alignment-hidden-version",
            report_id=hidden_report.id,
            version_number=1,
            original_name="alignment-hidden.txt",
            file_fingerprint="alignment-hidden-fingerprint",
        )
        self.db.add_all([visible_version, hidden_version])
        self.db.flush()
        source_event = ReportEvent(
            id="alignment-source-event",
            space_id=SPACE_ID,
            graph_id="default",
            event_type="行动事件",
            title="可见来源事件",
            status="candidate",
            review_status="pending",
        )
        target_event = ReportEvent(
            id="alignment-target-event",
            space_id=SPACE_ID,
            graph_id="default",
            event_type="行动事件",
            title="隐藏目标事件",
            status="candidate",
            review_status="pending",
        )
        alignment = EventAlignment(
            id="hidden-target-alignment",
            space_id=SPACE_ID,
            graph_id="default",
            source_event_id=source_event.id,
            target_event_id=target_event.id,
            same_event=True,
            method="rules",
            score=0.95,
            review_status="pending",
        )
        self.db.add_all([source_event, target_event, alignment])
        self.db.flush()
        record_fact_revision(
            self.db,
            target=source_event,
            change_type="initial",
            report_version_id=visible_version.id,
            initial=True,
        )
        record_fact_revision(
            self.db,
            target=target_event,
            change_type="initial",
            report_version_id=hidden_version.id,
            initial=True,
        )
        self.db.add_all(
            [
                ReportAcl(
                    space_id=SPACE_ID,
                    report_id=visible_report.id,
                    subject=VIEWER.subject,
                    can_view=True,
                    can_review=True,
                    can_export=False,
                ),
                ReportAcl(
                    space_id=SPACE_ID,
                    report_id=hidden_report.id,
                    subject=VIEWER.subject,
                    can_view=False,
                    can_review=False,
                    can_export=False,
                ),
            ]
        )
        self.db.commit()

        listed = list_event_alignments(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            page=1,
            page_size=20,
        )
        self.assertEqual(listed["entries"], [])
        with self.assertRaises(PermissionError):
            decide_event_alignment(
                self.db,
                space_id=SPACE_ID,
                graph_id="default",
                viewer=VIEWER,
                payload=EventAlignmentDecisionRequest(
                    alignment_id=alignment.id,
                    decision="approve",
                    reason="不应越权",
                ),
            )

    def test_report_detail_and_event_page_include_independent_event(self) -> None:
        report = Report(
            id="independent-detail-report",
            space_id=SPACE_ID,
            graph_id="default",
            current_version_id="independent-detail-version",
            title="独立事件报文",
            parse_status="success",
            owner_subject=VIEWER.subject,
        )
        self.db.add(report)
        self.db.flush()
        version = ReportVersion(
            id="independent-detail-version",
            report_id=report.id,
            version_number=1,
            original_name="independent-detail.txt",
            file_fingerprint="independent-detail-fingerprint",
        )
        self.db.add(version)
        self.db.flush()
        run = ExtractionRun(
            id="independent-detail-run",
            space_id=SPACE_ID,
            report_id=report.id,
            report_version_id=version.id,
            dedupe_key="independent-detail-dedupe",
            status="success_with_warnings",
            warnings=[{"code": "facts_require_review", "message": "待审核 1 项"}],
        )
        self.db.add(run)
        self.db.flush()
        event = ReportEvent(
            id="independent-detail-event",
            space_id=SPACE_ID,
            graph_id="default",
            event_type="独立事件",
            title="只通过事件来源登记的事件",
            time_start=ANCHOR,
            status="active",
            review_status="approved",
        )
        self.db.add(event)
        self.db.flush()
        record_fact_revision(
            self.db,
            target=event,
            change_type="initial",
            report_version_id=version.id,
            initial=True,
        )
        self.db.commit()

        detail = report_detail(
            self.db,
            space_id=SPACE_ID,
            report_id=report.id,
            viewer=VIEWER,
        )
        page = report_events_page(
            self.db,
            space_id=SPACE_ID,
            report_id=report.id,
            viewer=VIEWER,
            page=1,
            page_size=20,
        )
        timeline_result = timeline(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            report_id=report.id,
            graph_id="default",
            page=1,
            page_size=20,
        )
        reports = list_reports(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            page=1,
            page_size=20,
            graph_id="default",
        )
        report_summary = next(
            item for item in reports["entries"] if item["id"] == report.id
        )

        self.assertEqual([item["id"] for item in detail["events"]], [event.id])
        self.assertEqual(page["total"], 1)
        self.assertEqual([item["id"] for item in page["entries"]], [event.id])
        self.assertIn(
            event.id,
            {item["id"] for item in timeline_result["entries"]},
        )
        self.assertEqual(report_summary["event_count"], 1)
        self.assertEqual(report_summary["time_count"], 1)
        self.assertEqual(detail["latest_run"]["id"], run.id)
        self.assertEqual(
            detail["latest_run"]["warnings"][0]["code"], "facts_require_review"
        )
        self.assertEqual(detail["graph_sync_status"], "not_started")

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

        default_report = self.db.get(Report, default_result.report.id)
        default_acl = self.db.scalar(
            select(ReportAcl).where(ReportAcl.report_id == default_report.id)
        )
        self.assertIsNotNone(default_acl)
        default_report.owner_subject = "analyst-2"
        default_acl.subject = "analyst-2"
        self.db.commit()
        scoped_collections = {
            item["id"]: item
            for item in client.get("/api/report-graph/graph-collections").json()
        }
        self.assertEqual(scoped_collections["default"]["report_count"], 0)
        self.assertEqual(scoped_collections[graph_id]["report_count"], 1)

    def test_delete_graph_collection_requires_confirmation_and_removes_graph_data(
        self,
    ) -> None:
        self.ingest()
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

        default_delete = client.delete(
            "/api/report-graph/graph-collections/default",
            params={"confirm": "true"},
        )
        self.assertEqual(default_delete.status_code, 409, default_delete.text)
        self.assertIn("默认图谱库不能删除", default_delete.json()["detail"])

        created = client.post(
            "/api/report-graph/graph-collections",
            json={"name": "待清理图谱库", "description": "删除能力测试"},
        )
        self.assertEqual(created.status_code, 201, created.text)
        graph_id = created.json()["id"]

        scoped = self.ingest(
            content=SAMPLE_TEXT,
            title="待随图谱删除的报文",
            graph_id=graph_id,
            filename="delete-graph-report.txt",
        )

        missing_confirm = client.delete(
            f"/api/report-graph/graph-collections/{graph_id}"
        )
        self.assertEqual(missing_confirm.status_code, 400, missing_confirm.text)

        missing_reason = client.delete(
            f"/api/report-graph/graph-collections/{graph_id}",
            params={"confirm": "true"},
        )
        self.assertEqual(missing_reason.status_code, 409, missing_reason.text)

        soft_deleted = client.delete(
            f"/api/report-graph/graph-collections/{graph_id}",
            params={"confirm": "true", "reason": "测试软删除"},
        )
        self.assertEqual(soft_deleted.status_code, 200, soft_deleted.text)
        self.assertEqual(soft_deleted.json()["mode"], "soft")
        self.db.expire_all()
        collection = self.db.get(ReportGraphCollection, graph_id)
        self.assertIsNotNone(collection)
        self.assertEqual(collection.lifecycle_status, "deleted")
        self.assertEqual(collection.delete_reason, "测试软删除")
        self.assertIsNotNone(self.db.get(Report, scoped.report.id))

        active_ids = {
            item["id"]
            for item in client.get("/api/report-graph/graph-collections").json()
        }
        self.assertNotIn(graph_id, active_ids)
        all_ids = {
            item["id"]
            for item in client.get(
                "/api/report-graph/graph-collections",
                params={"include_deleted": "true"},
            ).json()
        }
        self.assertIn(graph_id, all_ids)

        versions = client.get(
            f"/api/report-graph/graph-collections/{graph_id}/versions"
        )
        self.assertEqual(versions.status_code, 200, versions.text)
        self.assertEqual(
            [item["operation_type"] for item in versions.json()[:3]],
            ["delete_collection", "ingest_report"],
        )

        restored = client.post(
            f"/api/report-graph/graph-collections/{graph_id}/restore",
            params={"confirm": "true", "reason": "测试恢复"},
        )
        self.assertEqual(restored.status_code, 200, restored.text)
        self.assertEqual(restored.json()["lifecycle_status"], "active")
        self.db.expire_all()
        self.assertEqual(
            self.db.get(ReportGraphCollection, graph_id).lifecycle_status,
            "active",
        )

        self.assertEqual(
            client.delete(
                f"/api/report-graph/graph-collections/{graph_id}",
                params={"confirm": "true", "reason": "再次移入已删除"},
            ).status_code,
            200,
        )
        with patch.object(storage, "delete") as storage_delete:
            deleted = client.delete(
                f"/api/report-graph/graph-collections/{graph_id}",
                params={
                    "confirm": "true",
                    "permanent": "true",
                    "reason": "永久清理测试图谱",
                },
            )
        self.assertEqual(deleted.status_code, 200, deleted.text)
        body = deleted.json()
        self.assertEqual(body["mode"], "hard")
        self.assertEqual(body["deleted_graph_id"], graph_id)
        self.assertEqual(body["deleted_reports"], 1)
        self.assertIn(scoped.report.id, body["deleted_report_ids"])
        storage_delete.assert_called_once()

        self.db.expire_all()
        self.assertIsNone(self.db.get(ReportGraphCollection, graph_id))
        self.assertIsNone(self.db.get(Report, scoped.report.id))
        self.assertEqual(
            self.db.scalar(
                select(func.count(ReportGraphCollectionVersion.id)).where(
                    ReportGraphCollectionVersion.space_id == SPACE_ID,
                    ReportGraphCollectionVersion.graph_id == graph_id,
                )
            ),
            0,
        )
        remaining_ids = {
            item["id"]
            for item in client.get("/api/report-graph/graph-collections").json()
        }
        self.assertNotIn(graph_id, remaining_ids)

    def test_manual_graph_edits_create_versions_and_hide_internal_anchor(self) -> None:
        self.ingest()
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

        created_graph = client.post(
            "/api/report-graph/graph-collections",
            json={"name": "人工编辑测试图谱", "description": "manual graph"},
        )
        self.assertEqual(created_graph.status_code, 201, created_graph.text)
        graph_id = created_graph.json()["id"]
        graph_headers = {"x-data-ingestion-graph": graph_id}

        left = client.post(
            "/api/report-graph/entities",
            headers=graph_headers,
            json={
                "entity_type": "Organization",
                "canonical_name": "人工节点甲",
                "attributes": {"code": "M-1"},
                "reason": "人工建点",
            },
        )
        self.assertEqual(left.status_code, 201, left.text)
        right = client.post(
            "/api/report-graph/entities",
            headers=graph_headers,
            json={
                "entity_type": "InspectionFacility",
                "canonical_name": "人工节点乙",
                "reason": "人工建点",
            },
        )
        self.assertEqual(right.status_code, 201, right.text)
        self.assertEqual(right.json()["entity_type"], "InspectionFacility")
        left_id = left.json()["id"]
        right_id = right.json()["id"]
        left_row = self.db.get(Entity, left_id)
        self.assertIsNotNone(left_row)
        self.assertTrue(left_row.is_manual)
        # Visibility must be based on the indexed boolean column, not a
        # JSON_EXTRACT expression that can exhaust MySQL's sort buffer.
        left_row.attributes_json = {
            "code": "M-1",
            "_manual": True,
            "_attribute_evidence": {"code": [{"evidence_id": "ev-1"}]},
        }
        self.db.commit()
        listed_before_update = client.get(
            "/api/report-graph/entities",
            headers=graph_headers,
        )
        self.assertEqual(listed_before_update.status_code, 200, listed_before_update.text)
        self.assertEqual(listed_before_update.json()["total"], 2)
        self.assertEqual(
            {
                item["canonical_name"]
                for item in listed_before_update.json()["entries"]
            },
            {"人工节点甲", "人工节点乙"},
        )
        overview_before_update = client.get(
            "/api/report-graph/graph-overview",
            headers=graph_headers,
        )
        self.assertEqual(
            overview_before_update.status_code,
            200,
            overview_before_update.text,
        )
        self.assertEqual(
            {
                item["label"]
                for item in overview_before_update.json()["nodes"]
            },
            {"人工节点甲", "人工节点乙"},
        )
        self.assertTrue(
            all(
                item.get("is_manual") is True
                for item in overview_before_update.json()["nodes"]
            )
        )

        updated = client.put(
            f"/api/report-graph/entities/{left_id}",
            headers=graph_headers,
            json={
                "entity_type": "InspectionOrganization",
                "canonical_name": "人工节点甲（修订）",
                "attributes": {"code": "M-2", "note": "人工修改"},
                "reason": "人工修订节点",
            },
        )
        self.assertEqual(updated.status_code, 200, updated.text)
        self.assertEqual(updated.json()["canonical_name"], "人工节点甲（修订）")
        self.assertEqual(updated.json()["entity_type"], "InspectionOrganization")
        self.assertEqual(updated.json()["attributes"]["code"], "M-2")
        self.db.refresh(left_row)
        self.assertEqual(left_row.attributes_json["code"], "M-2")
        self.assertEqual(
            left_row.attributes_json["_attribute_evidence"],
            {"code": [{"evidence_id": "ev-1"}]},
        )
        self.assertTrue(left_row.attributes_json["_manual"])
        capabilities = client.get(
            "/api/report-graph/capabilities",
            headers=graph_headers,
        )
        self.assertEqual(capabilities.status_code, 200, capabilities.text)
        self.assertIn("InspectionFacility", capabilities.json()["entity_types"])
        self.assertIn("InspectionOrganization", capabilities.json()["entity_types"])
        self.assertIn(
            "InspectionFacility",
            capabilities.json()["graph_entity_types"],
        )
        self.assertNotIn("unknown", capabilities.json()["graph_entity_types"])

        relation = client.post(
            "/api/report-graph/assertions",
            headers=graph_headers,
            json={
                "subject_entity_id": left_id,
                "predicate": "驻泊于",
                "object_entity_id": right_id,
                "valid_from": "2027-01-01T00:00:00+00:00",
                "valid_to": "2027-02-01T00:00:00+00:00",
                "confidence": 0.8,
                "reason": "人工建关系",
            },
        )
        self.assertEqual(relation.status_code, 201, relation.text)
        self.assertEqual(relation.json()["time_precision"], "range")
        assertion_id = relation.json()["id"]
        updated_relation = client.put(
            f"/api/report-graph/assertions/{assertion_id}",
            headers=graph_headers,
            json={
                "predicate": "位于",
                "confidence": 0.9,
                "reason": "人工修订关系",
            },
        )
        self.assertEqual(updated_relation.status_code, 200, updated_relation.text)
        self.assertEqual(updated_relation.json()["predicate"], "位于")

        deleted_relation = client.delete(
            f"/api/report-graph/assertions/{assertion_id}",
            headers=graph_headers,
            params={"reason": "人工删除关系"},
        )
        self.assertEqual(deleted_relation.status_code, 200, deleted_relation.text)
        deleted_entity = client.delete(
            f"/api/report-graph/entities/{right_id}",
            headers=graph_headers,
            params={"reason": "人工删除节点"},
        )
        self.assertEqual(deleted_entity.status_code, 200, deleted_entity.text)

        versions = client.get(
            f"/api/report-graph/graph-collections/{graph_id}/versions"
        )
        self.assertEqual(versions.status_code, 200, versions.text)
        operations = [item["operation_type"] for item in versions.json()]
        self.assertEqual(
            operations[:7],
            [
                "manual_entity_delete",
                "manual_assertion_delete",
                "manual_assertion_update",
                "manual_assertion_create",
                "manual_entity_update",
                "manual_entity_create",
                "manual_entity_create",
            ],
        )

        graph_list = client.get("/api/report-graph/graph-collections").json()
        graph_row = next(item for item in graph_list if item["id"] == graph_id)
        self.assertEqual(graph_row["current_version_number"], 7)
        self.assertEqual(graph_row["report_count"], 0)
        reports = client.get(
            "/api/report-graph/reports",
            headers={"x-data-ingestion-graph": graph_id},
        )
        self.assertEqual(reports.status_code, 200, reports.text)
        self.assertEqual(reports.json()["total"], 0)

        self.ingest(
            content=SAMPLE_TEXT + b"\nmanual graph ingest",
            title="人工编辑图谱入库",
            graph_id=graph_id,
            filename="manual-graph-ingest.txt",
        )
        versions_after_ingest = client.get(
            f"/api/report-graph/graph-collections/{graph_id}/versions"
        ).json()
        self.assertEqual(
            versions_after_ingest[0]["operation_type"],
            "ingest_report",
        )
        self.assertEqual(
            versions_after_ingest[0]["snapshot"]["change"]["filename"],
            "manual-graph-ingest.txt",
        )

        anchor = self.db.scalar(
            select(Report).where(
                Report.space_id == SPACE_ID,
                Report.graph_id == graph_id,
                Report.report_type == MANUAL_EDIT_REPORT_TYPE,
            )
        )
        self.assertIsNotNone(anchor)
        self.assertEqual(anchor.owner_subject, VIEWER.subject)
        # Simulate an internal anchor created by the previous implementation
        # (empty owner) or by a different editor. The collection owner can
        # still permanently remove the whole graph.
        anchor.owner_subject = ""
        self.db.commit()

        self.assertEqual(
            client.delete(
                f"/api/report-graph/graph-collections/{graph_id}",
                params={"confirm": "true", "reason": "人工编辑图谱软删除"},
            ).status_code,
            200,
        )
        with patch.object(storage, "delete"):
            deleted = client.delete(
                f"/api/report-graph/graph-collections/{graph_id}",
                params={
                    "confirm": "true",
                    "permanent": "true",
                    "reason": "人工编辑图谱硬删除",
                },
            )
        self.assertEqual(deleted.status_code, 200, deleted.text)
        self.assertEqual(deleted.json()["mode"], "hard")
        self.assertEqual(deleted.json()["deleted_reports"], 1)
        self.db.expire_all()
        self.assertIsNone(self.db.get(ReportGraphCollection, graph_id))

    def test_manual_assertion_batch_delete_creates_one_version(self) -> None:
        collection = create_graph_collection(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            name="批量删除关系测试图谱",
        )
        graph_id = collection["id"]
        left = create_manual_entity(
            self.db,
            space_id=SPACE_ID,
            graph_id=graph_id,
            viewer=VIEWER,
            payload=ManualEntityCreateRequest(
                entity_type="Organization",
                canonical_name="批量节点甲",
                reason="测试建点",
            ),
        )
        right = create_manual_entity(
            self.db,
            space_id=SPACE_ID,
            graph_id=graph_id,
            viewer=VIEWER,
            payload=ManualEntityCreateRequest(
                entity_type="Facility",
                canonical_name="批量节点乙",
                reason="测试建点",
            ),
        )
        first = create_manual_assertion(
            self.db,
            space_id=SPACE_ID,
            graph_id=graph_id,
            viewer=VIEWER,
            payload=ManualAssertionCreateRequest(
                subject_entity_id=left["id"],
                predicate="关联",
                object_entity_id=right["id"],
                occurred_at=datetime(2027, 3, 1, tzinfo=UTC),
                reason="测试建关系一",
            ),
        )
        self.assertEqual(first["validity_state"], "open")
        self.assertEqual(first["time_precision"], "exact")
        second = create_manual_assertion(
            self.db,
            space_id=SPACE_ID,
            graph_id=graph_id,
            viewer=VIEWER,
            payload=ManualAssertionCreateRequest(
                subject_entity_id=left["id"],
                predicate="连接",
                object_entity_id=right["id"],
                reason="测试建关系二",
            ),
        )
        result = delete_manual_assertions_batch(
            self.db,
            space_id=SPACE_ID,
            graph_id=graph_id,
            assertion_ids=[first["id"], second["id"]],
            viewer=VIEWER,
            reason="删除整条聚合连线",
        )
        self.assertEqual(result["deleted_count"], 2)
        self.assertEqual(result["current_version_number"], 5)
        self.db.expire_all()
        for assertion_id in (first["id"], second["id"]):
            assertion = self.db.get(Assertion, assertion_id)
            self.assertEqual(assertion.status, "withdrawn")
            self.assertIsNotNone(assertion.deleted_at)
        latest = self.db.scalar(
            select(ReportGraphCollectionVersion)
            .where(
                ReportGraphCollectionVersion.space_id == SPACE_ID,
                ReportGraphCollectionVersion.graph_id == graph_id,
            )
            .order_by(ReportGraphCollectionVersion.version_number.desc())
            .limit(1)
        )
        self.assertEqual(latest.operation_type, "manual_assertion_delete")
        self.assertEqual(latest.snapshot_json["change"]["deleted_count"], 2)

    def test_router_and_sql_migration_cover_all_new_tables(self) -> None:
        paths = {item.path for item in router.routes if hasattr(item, "path")}
        self.assertIn("/api/report-graph/reports", paths)
        self.assertIn("/api/report-graph/entities/{entity_id}/subgraph", paths)
        self.assertIn("/api/report-graph/assertions/batch-delete", paths)
        self.assertIn("/api/report-graph/sync/rebuild", paths)
        self.assertIn("/api/report-graph/reviews", paths)
        self.assertIn("/api/report-graph/reviews/batch", paths)
        self.assertIn("/api/report-graph/graph-collections", paths)
        self.assertNotIn("/api/report-graph/evaluation", paths)
        self.assertNotIn("/api/report-graph/evaluation/run", paths)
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

    def test_same_filename_changed_content_creates_next_document_version(
        self,
    ) -> None:
        first = self.ingest(document_key="document-version-key")
        changed_text = (
            "2026年12月3日凌晨，东海舰队下辖第3驱逐舰支队，驻泊在宁波基地。"
            "张三于2026年12月3日调往北部战区。"
        ).encode("utf-8")

        changed = self.ingest(
            content=changed_text,
            document_key="document-version-key",
        )

        versions = list(
            self.db.scalars(
                select(ReportVersion)
                .where(ReportVersion.report_id == first.report.id)
                .order_by(ReportVersion.version_number.asc())
            ).all()
        )
        self.assertEqual(changed.report.id, first.report.id)
        self.assertEqual([item.version_number for item in versions], [1, 2])
        self.assertEqual(changed.report.current_version_id, versions[1].id)
        self.assertEqual(versions[0].status, "superseded")
        self.assertEqual(versions[1].status, "active")
        detail = report_detail(
            self.db,
            space_id=SPACE_ID,
            report_id=first.report.id,
            viewer=VIEWER,
        )
        self.assertEqual(len(detail["versions"]), 2)
        self.assertEqual(detail["version_changes"]["to_version_number"], 2)
        self.assertTrue(detail["version_changes"]["added"])
        self.assertTrue(detail["version_changes"]["removed"])

    def test_same_filename_without_stable_identity_creates_independent_reports(
        self,
    ) -> None:
        first = self.ingest()
        second = self.ingest(content=(SAMPLE_TEXT + "另一份独立文件。".encode("utf-8")))
        self.assertNotEqual(first.report.id, second.report.id)
        self.assertNotEqual(
            first.report.document_key,
            second.report.document_key,
        )
        self.assertEqual(
            self.db.scalar(
                select(func.count(ReportVersion.id)).where(
                    ReportVersion.report_id == first.report.id
                )
            ),
            1,
        )
        self.assertEqual(
            self.db.scalar(
                select(func.count(ReportVersion.id)).where(
                    ReportVersion.report_id == second.report.id
                )
            ),
            1,
        )

    def test_explicit_document_key_links_renamed_changed_document(self) -> None:
        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://{len(self.storage_values) + 1}"
            self.storage_values[uri] = content
            return uri

        base_options = {
            "title": "远海行动通报",
            "issued_at": ANCHOR,
            "classification": "secret",
            "security_scope": "east",
            "document_key": "operation-alpha-message",
        }
        with patch.object(storage, "save_bytes", side_effect=save_bytes):
            first = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report-v1.txt",
                content=SAMPLE_TEXT,
                options=ReportIngestOptions(**base_options),
                viewer=VIEWER,
            )
            second = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="renamed-report-v2.txt",
                content=(SAMPLE_TEXT + "补充：新增海上补给关系。".encode("utf-8")),
                options=ReportIngestOptions(**base_options),
                viewer=VIEWER,
            )

        versions = list(
            self.db.scalars(
                select(ReportVersion)
                .where(ReportVersion.report_id == first.report.id)
                .order_by(ReportVersion.version_number.asc())
            ).all()
        )
        self.assertEqual(second.report.id, first.report.id)
        self.assertEqual([item.version_number for item in versions], [1, 2])
        self.assertEqual(versions[1].original_name, "renamed-report-v2.txt")

    def test_no_agent_same_filename_revision_shares_report_versions(self) -> None:
        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://{len(self.storage_values) + 1}"
            self.storage_values[uri] = content
            return uri

        with patch.object(storage, "save_bytes", side_effect=save_bytes):
            first = asyncio.run(
                create_no_agent_report_run(
                    self.db,
                    space_id=SPACE_ID,
                    graph_id="default",
                    filename="no-agent-report.txt",
                    content=SAMPLE_TEXT,
                    viewer=VIEWER,
                    batch_id="batch-1",
                    batch_index=1,
                    batch_size=1,
                )
            )
            second = asyncio.run(
                create_no_agent_report_run(
                    self.db,
                    space_id=SPACE_ID,
                    graph_id="default",
                    filename="no-agent-report.txt",
                    content=(SAMPLE_TEXT + "第二版新增核对结果。".encode("utf-8")),
                    viewer=VIEWER,
                    batch_id="batch-2",
                    batch_index=1,
                    batch_size=1,
                    target_report_id=first.report.id,
                )
            )
        self.assertEqual(second.report.id, first.report.id)
        self.assertEqual(
            self.db.scalar(
                select(func.count(ReportVersion.id)).where(
                    ReportVersion.report_id == first.report.id
                )
            ),
            2,
        )

    def test_failed_new_document_version_keeps_previous_current_version(
        self,
    ) -> None:
        first = self.ingest(document_key="failed-version-document")
        first_version_id = first.report.current_version_id
        changed_text = (
            "2026年12月3日凌晨，东海舰队下辖第3驱逐舰支队，驻泊在宁波基地。"
            "张三于2026年12月3日调往北部战区。"
        ).encode("utf-8")

        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://{len(self.storage_values) + 1}"
            self.storage_values[uri] = content
            return uri

        with patch.object(storage, "save_bytes", side_effect=save_bytes):
            pending = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report.txt",
                content=changed_text,
                options=ReportIngestOptions(
                    title="失败的新版本",
                    issued_at=ANCHOR,
                    received_at=ANCHOR,
                    classification="secret",
                    security_scope="east",
                    document_key="failed-version-document",
                ),
                viewer=VIEWER,
            )
        self.assertEqual(pending.report.current_version_id, first_version_id)
        with (
            patch.object(
                storage,
                "read_bytes",
                side_effect=lambda uri: self.storage_values[uri],
            ),
            patch(
                "app.report_graph.service.parse_report_file",
                side_effect=RuntimeError("模拟新版本解析失败"),
            ),
        ):
            failed = process_extraction_run(
                self.db,
                run_id=pending.run.id,
                space_id=SPACE_ID,
            )
        self.assertEqual(failed.run.status, "failed")
        self.assertEqual(failed.report.current_version_id, first_version_id)
        self.assertEqual(
            self.db.get(ReportVersion, pending.run.report_version_id).status,
            "failed",
        )

    def test_rule_change_adds_extraction_run_without_document_version(
        self,
    ) -> None:
        first = self.ingest()
        first_version_id = self.db.scalar(
            select(ReportVersion.id).where(ReportVersion.report_id == first.report.id)
        )

        with (
            patch.object(storage, "save_bytes") as save_bytes,
            patch.object(storage, "read_bytes") as read_bytes,
        ):
            second = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report.txt",
                content=SAMPLE_TEXT,
                options=ReportIngestOptions(
                    title="另一规则抽取",
                    issued_at=ANCHOR,
                    received_at=ANCHOR,
                    classification="secret",
                    security_scope="east",
                    extraction_mode="rules",
                    rule_source="user",
                    rule_version="user-rule-v2",
                    rule_checksum="a" * 64,
                ),
                viewer=VIEWER,
            )
            save_bytes.assert_not_called()
            read_bytes.assert_not_called()

        self.assertEqual(second.report.id, first.report.id)
        self.assertEqual(second.run.report_version_id, first_version_id)
        self.assertEqual(
            self.db.scalar(
                select(func.count(ReportVersion.id)).where(
                    ReportVersion.report_id == first.report.id
                )
            ),
            1,
        )
        self.assertEqual(
            self.db.scalar(
                select(func.count(ExtractionRun.id)).where(
                    ExtractionRun.report_id == first.report.id
                )
            ),
            2,
        )

    def test_newer_pending_version_prevents_older_activation(self) -> None:
        first = self.ingest(document_key="concurrent-version-document")
        first_version_id = first.report.current_version_id

        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://{len(self.storage_values) + 1}"
            self.storage_values[uri] = content
            return uri

        options = ReportIngestOptions(
            title="并发版本",
            issued_at=ANCHOR,
            received_at=ANCHOR,
            classification="secret",
            security_scope="east",
            document_key="concurrent-version-document",
        )
        with patch.object(storage, "save_bytes", side_effect=save_bytes):
            second = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report.txt",
                content=(SAMPLE_TEXT + "第二版。".encode("utf-8")),
                options=options,
                viewer=VIEWER,
            )
            third = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report.txt",
                content=(SAMPLE_TEXT + "第三版。".encode("utf-8")),
                options=options,
                viewer=VIEWER,
            )
        with patch.object(
            storage,
            "read_bytes",
            side_effect=lambda uri: self.storage_values[uri],
        ):
            processed_second = process_extraction_run(
                self.db,
                run_id=second.run.id,
                space_id=SPACE_ID,
            )
        self.assertEqual(
            processed_second.report.current_version_id,
            first_version_id,
        )
        self.assertEqual(
            self.db.get(ReportVersion, second.run.report_version_id).status,
            "ready",
        )
        with patch.object(
            storage,
            "read_bytes",
            side_effect=lambda uri: self.storage_values[uri],
        ):
            processed_third = process_extraction_run(
                self.db,
                run_id=third.run.id,
                space_id=SPACE_ID,
            )
        self.assertEqual(
            processed_third.report.current_version_id,
            third.run.report_version_id,
        )
        self.assertEqual(
            self.db.get(ReportVersion, first_version_id).status,
            "superseded",
        )
        self.assertEqual(
            self.db.get(ReportVersion, second.run.report_version_id).status,
            "superseded",
        )

    def test_new_document_version_retires_removed_relations(self) -> None:
        first = self.ingest(document_key="removed-relation-document")
        first_version_id = first.report.current_version_id
        first_assertions = list(
            self.db.scalars(
                select(Assertion).where(Assertion.report_version_id == first_version_id)
            ).all()
        )
        self.assertTrue(first_assertions)
        changed_text = (
            "2026年12月3日凌晨，东海舰队下辖第3驱逐舰支队，驻泊在宁波基地。"
        ).encode("utf-8")

        changed = self.ingest(
            content=changed_text,
            document_key="removed-relation-document",
        )

        changed_version_id = changed.report.current_version_id
        self.assertNotEqual(changed_version_id, first_version_id)
        retired = list(
            self.db.scalars(
                select(Assertion).where(
                    Assertion.id.in_([item.id for item in first_assertions])
                )
            ).all()
        )
        self.assertTrue(
            any(
                item.status == "withdrawn" and item.superseded_at is not None
                for item in retired
            )
        )
        self.assertTrue(
            self.db.scalar(
                select(func.count(GraphOutbox.id)).where(
                    GraphOutbox.aggregate_type == "assertion",
                    GraphOutbox.operation == "delete",
                    GraphOutbox.aggregate_id.in_([item.id for item in retired]),
                )
            )
        )
        detail = report_detail(
            self.db,
            space_id=SPACE_ID,
            report_id=first.report.id,
            viewer=VIEWER,
        )
        self.assertTrue(detail["version_changes"]["removed"])
        self.assertFalse(
            any("调往东海舰队" in item["title"] for item in detail["events"])
        )

    def test_same_input_reuses_active_extraction_without_duplicate_insert(self) -> None:
        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://{len(self.storage_values) + 1}"
            self.storage_values[uri] = content
            return uri

        options = ReportIngestOptions(
            title="active duplicate",
            issued_at=ANCHOR,
        )
        with patch.object(storage, "save_bytes", side_effect=save_bytes):
            first = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report.txt",
                content=SAMPLE_TEXT,
                options=options,
                viewer=VIEWER,
            )
        with patch.object(
            storage,
            "save_bytes",
            side_effect=AssertionError("active run must be reused"),
        ):
            reused = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report.txt",
                content=SAMPLE_TEXT,
                options=options,
                viewer=VIEWER,
            )
        self.assertTrue(reused.reused)
        self.assertEqual(reused.run.id, first.run.id)
        self.assertEqual(reused.run.status, "queued")
        self.assertEqual(
            self.db.scalar(
                select(func.count())
                .select_from(ExtractionRun)
                .where(ExtractionRun.dedupe_key == first.run.dedupe_key)
            ),
            1,
        )

    def test_same_input_requeues_failed_extraction_for_retry(self) -> None:
        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://{len(self.storage_values) + 1}"
            self.storage_values[uri] = content
            return uri

        options = ReportIngestOptions(
            title="failed duplicate",
            issued_at=ANCHOR,
        )
        with (
            patch.object(storage, "save_bytes", side_effect=save_bytes),
            patch.object(
                storage,
                "read_bytes",
                side_effect=lambda uri: self.storage_values[uri],
            ),
        ):
            first = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="broken.docx",
                content=b"not-a-docx",
                options=options,
                viewer=VIEWER,
            )
            failed = process_extraction_run(
                self.db,
                run_id=first.run.id,
                space_id=SPACE_ID,
            )
        self.assertEqual(failed.run.status, "failed")
        requeued = create_report_run(
            self.db,
            space_id=SPACE_ID,
            filename="broken.docx",
            content=b"not-a-docx",
            options=options,
            viewer=VIEWER,
        )
        self.assertFalse(requeued.reused)
        self.assertEqual(requeued.run.id, first.run.id)
        self.assertEqual(requeued.run.status, "queued")
        self.assertEqual(requeued.run.retry_count, 1)
        self.assertEqual(requeued.report.parse_status, "queued")

    def test_restart_recovery_marks_orphaned_extraction_runs_failed(self) -> None:
        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://{len(self.storage_values) + 1}"
            self.storage_values[uri] = content
            return uri

        with patch.object(storage, "save_bytes", side_effect=save_bytes):
            created = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report.txt",
                content=SAMPLE_TEXT,
                options=ReportIngestOptions(
                    title="interrupted run",
                    issued_at=ANCHOR,
                ),
                viewer=VIEWER,
            )
        self.assertEqual(
            recover_interrupted_extraction_runs(self.db),
            1,
        )
        self.db.refresh(created.run)
        self.db.refresh(created.report)
        self.assertEqual(created.run.status, "failed")
        self.assertIn("服务重启", created.run.error_message)
        self.assertEqual(created.report.parse_status, "failed")

    def test_entity_only_extraction_is_persisted_with_warning(self) -> None:
        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://{len(self.storage_values) + 1}"
            self.storage_values[uri] = content
            return uri

        text = "海锋一号"
        payload = {
            "mentions": [
                {
                    "mention_id": "m1",
                    "surface": text,
                    "candidate_type": "Equipment",
                    "candidate_types": ["Equipment"],
                    "attributes": {},
                    "evidence": {
                        "quote": text,
                        "char_start": 0,
                        "char_end": len(text),
                    },
                    "confidence": 0.9,
                }
            ],
            "relations": [],
            "events": [],
        }

        def runner(_text, _schema):
            return payload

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
                filename="entities.txt",
                content=text.encode("utf-8"),
                options=ReportIngestOptions(
                    title="实体清单",
                    issued_at=ANCHOR,
                ),
                viewer=VIEWER,
            )
            result = process_extraction_run(
                self.db,
                run_id=created.run.id,
                space_id=SPACE_ID,
                model_runner=runner,
            )
        self.assertEqual(result.run.status, "success_with_warnings")
        self.assertGreater(result.counts["entity_mentions"], 0)
        self.assertEqual(result.counts["relations"], 0)
        self.assertTrue(
            any(
                warning.get("code") == "entities_without_facts"
                for warning in result.run.warnings
            )
        )

    def _entity_alignment_fixture(
        self,
        *,
        target_count: int = 2,
    ) -> tuple[Entity, list[Entity], Any, Any]:
        ingested = self.ingest()
        evidence = self.db.scalar(select(Evidence).limit(1))
        self.assertIsNotNone(evidence)
        source = Entity(
            space_id=SPACE_ID,
            graph_id="default",
            entity_type="Facility",
            canonical_name="东岸甲训练港",
            canonical_key="facility:东岸甲训练港",
            status="review",
            review_status="pending",
            confidence=0.8,
        )
        targets = [
            Entity(
                space_id=SPACE_ID,
                graph_id="default",
                entity_type="Facility",
                canonical_name=f"东岸备选设施{index}",
                canonical_key=f"facility:东岸备选设施{index}",
                status="active",
                review_status="approved",
                confidence=1.0,
            )
            for index in range(1, target_count + 1)
        ]
        self.db.add_all([source, *targets])
        self.db.flush()
        self.db.add_all(
            [
                EntityMention(
                    space_id=SPACE_ID,
                    report_id=ingested.report.id,
                    report_version_id=ingested.run.report_version_id,
                    extraction_run_id=ingested.run.id,
                    chunk_id=evidence.chunk_id,
                    surface_form=entity.canonical_name,
                    candidate_types=[entity.entity_type],
                    normalized_form=entity.canonical_name,
                    entity_id=entity.id,
                    evidence_id=evidence.id,
                    status="review" if entity is source else "approved",
                )
                for entity in [source, *targets]
            ]
        )
        self.db.add_all(
            [
                EntityResolutionCandidate(
                    space_id=SPACE_ID,
                    graph_id="default",
                    source_entity_id=source.id,
                    candidate_entity_id=target.id,
                    rank=index,
                    recall_source="hybrid",
                    total_score=0.8,
                )
                for index, target in enumerate(targets, start=1)
            ]
        )
        self.db.commit()
        return source, targets, ingested, evidence

    def test_exact_realignment_does_not_create_self_candidate(self) -> None:
        first = align_entity(
            self.db,
            space_id=SPACE_ID,
            surface="东岸甲训练港",
            entity_type="Facility",
            extraction_confidence=0.5,
        )
        self.db.flush()
        second = align_entity(
            self.db,
            space_id=SPACE_ID,
            surface="东岸甲训练港",
            entity_type="Facility",
            extraction_confidence=1.0,
        )
        self.db.commit()

        self.assertEqual(second.entity.id, first.entity.id)
        self.assertEqual(second.method, "canonical_exact")
        self.assertEqual(
            self.db.scalar(
                select(func.count())
                .select_from(EntityResolutionCandidate)
                .where(
                    EntityResolutionCandidate.source_entity_id == first.entity.id,
                    EntityResolutionCandidate.candidate_entity_id == first.entity.id,
                )
            ),
            0,
        )
        self.db.refresh(first.entity)
        self.assertEqual(first.entity.status, "candidate")
        self.assertEqual(first.entity.review_status, "pending")

    def test_entity_alignment_list_excludes_low_confidence_and_self(
        self,
    ) -> None:
        source, targets, _, _ = self._entity_alignment_fixture(target_count=1)
        low_source = Entity(
            space_id=SPACE_ID,
            graph_id="default",
            entity_type="Equipment",
            canonical_name="海燕三号",
            canonical_key="equipment:海燕三号",
            status="candidate",
            review_status="pending",
            confidence=0.5,
        )
        self.db.add(low_source)
        self.db.flush()
        self.db.add_all(
            [
                EntityResolutionCandidate(
                    space_id=SPACE_ID,
                    graph_id="default",
                    source_entity_id=source.id,
                    candidate_entity_id=source.id,
                    rank=0,
                    recall_source="canonical_exact",
                    total_score=1.0,
                ),
                EntityResolutionCandidate(
                    space_id=SPACE_ID,
                    graph_id="default",
                    source_entity_id=low_source.id,
                    candidate_entity_id=targets[0].id,
                    rank=1,
                    recall_source="hybrid",
                    total_score=0.5,
                ),
                EntityResolutionCandidate(
                    space_id=SPACE_ID,
                    graph_id="default",
                    source_entity_id=source.id,
                    candidate_entity_id=low_source.id,
                    rank=2,
                    recall_source="hybrid",
                    total_score=0.1,
                ),
                EntityResolutionDecision(
                    space_id=SPACE_ID,
                    graph_id="default",
                    source_entity_id=source.id,
                    selected_entity_id=targets[0].id,
                    decision="review",
                    confidence=0.8,
                    automatic=False,
                    review_status="pending",
                ),
            ]
        )
        self.db.commit()

        page = list_entity_alignments(
            self.db,
            space_id=SPACE_ID,
            viewer=Viewer(
                subject="admin",
                is_admin=True,
                trace_id="alignment-review-test",
            ),
            graph_id="default",
            page=1,
            page_size=200,
        )

        self.assertEqual(page["total"], 1)
        self.assertEqual(page["entries"][0]["source_entity"]["id"], source.id)
        self.assertEqual(
            [item["candidate_entity_id"] for item in page["entries"][0]["candidates"]],
            [targets[0].id],
        )
        self.assertEqual(
            page["entries"][0]["decision"]["selected_entity_id"],
            targets[0].id,
        )
        approval_page = list_entities(
            self.db,
            space_id=SPACE_ID,
            viewer=Viewer(
                subject="admin",
                is_admin=True,
                trace_id="alignment-review-test",
            ),
            graph_id="default",
            page=1,
            page_size=200,
            status="review",
            exclude_aligned=True,
        )
        approval_ids = {item["id"] for item in approval_page["entries"]}
        self.assertNotIn(source.id, approval_ids)

    def test_entity_alignment_reject_keeps_source_separate(self) -> None:
        source, targets, _, _ = self._entity_alignment_fixture(target_count=1)
        result = decide_entity_alignment(
            self.db,
            space_id=SPACE_ID,
            graph_id="default",
            viewer=VIEWER,
            payload=EntityAlignmentDecisionRequest(
                source_entity_id=source.id,
                candidate_entity_id=targets[0].id,
                decision="reject",
                reason="不是同一设施",
            ),
        )

        self.db.refresh(source)
        self.assertEqual(result["decision"], "reject")
        self.assertEqual(source.status, "active")
        self.assertEqual(source.review_status, "approved")
        self.assertFalse(source.redirect_to_id)

    def test_entity_alignment_batch_cannot_bypass_hard_conflict(self) -> None:
        source, targets, _, _ = self._entity_alignment_fixture(target_count=1)
        candidate = self.db.scalar(
            select(EntityResolutionCandidate).where(
                EntityResolutionCandidate.source_entity_id == source.id,
                EntityResolutionCandidate.candidate_entity_id == targets[0].id,
            )
        )
        self.assertIsNotNone(candidate)
        candidate.evidence_json = {
            "policy": {
                "candidate_blockers": ["装备/设施实例编号明确不同，禁止自动合并"]
            }
        }
        self.db.commit()

        with self.assertRaisesRegex(ValueError, "不能批量确认"):
            decide_entity_alignment(
                self.db,
                space_id=SPACE_ID,
                graph_id="default",
                viewer=VIEWER,
                payload=EntityAlignmentDecisionRequest(
                    source_entity_id=source.id,
                    candidate_entity_id=targets[0].id,
                    decision="approve",
                    reason="批量确认",
                ),
                reject_hard_conflict=True,
            )

        self.db.refresh(source)
        self.assertEqual(source.status, "review")
        self.assertEqual(source.review_status, "pending")

    def test_entity_alignment_cannot_be_resolved_twice(self) -> None:
        source, targets, _, _ = self._entity_alignment_fixture()
        decide_entity_alignment(
            self.db,
            space_id=SPACE_ID,
            graph_id="default",
            viewer=VIEWER,
            payload=EntityAlignmentDecisionRequest(
                source_entity_id=source.id,
                candidate_entity_id=targets[0].id,
                decision="approve",
                reason="确认合并",
            ),
        )
        self.db.refresh(source)
        self.assertEqual(source.status, "merged")
        self.assertEqual(source.redirect_to_id, targets[0].id)

        with self.assertRaisesRegex(ValueError, "已处理"):
            decide_entity_alignment(
                self.db,
                space_id=SPACE_ID,
                graph_id="default",
                viewer=VIEWER,
                payload=EntityAlignmentDecisionRequest(
                    source_entity_id=source.id,
                    candidate_entity_id=targets[1].id,
                    decision="approve",
                    reason="重复提交",
                ),
            )
        self.assertFalse(targets[1].redirect_to_id)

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

    def test_sync_dead_letters_and_immediate_sync_are_graph_scoped(self) -> None:
        self.ingest(graph_id="graph-a")
        self.ingest(graph_id="graph-b")
        version_a = current_projection_version(
            self.db,
            space_id=SPACE_ID,
            graph_id="graph-a",
        )
        version_b = current_projection_version(
            self.db,
            space_id=SPACE_ID,
            graph_id="graph-b",
        )
        outbox_a = self.db.scalar(
            select(GraphOutbox)
            .where(
                GraphOutbox.graph_id == "graph-a",
                GraphOutbox.projection_version == version_a,
            )
            .limit(1)
        )
        outbox_b = self.db.scalar(
            select(GraphOutbox)
            .where(
                GraphOutbox.graph_id == "graph-b",
                GraphOutbox.projection_version == version_b,
            )
            .limit(1)
        )
        self.assertIsNotNone(outbox_a)
        self.assertIsNotNone(outbox_b)
        outbox_a.status = "failed"
        outbox_b.status = "failed"
        self.db.add_all(
            [
                GraphDeadLetter(
                    space_id=SPACE_ID,
                    graph_id="graph-a",
                    projection_version=version_a,
                    outbox_id=outbox_a.id,
                    aggregate_type=outbox_a.aggregate_type,
                    aggregate_id=outbox_a.aggregate_id,
                    version=outbox_a.version,
                    payload=outbox_a.payload,
                    error="graph-a failed",
                    retry_count=8,
                ),
                GraphDeadLetter(
                    space_id=SPACE_ID,
                    graph_id="graph-b",
                    projection_version=version_b,
                    outbox_id=outbox_b.id,
                    aggregate_type=outbox_b.aggregate_type,
                    aggregate_id=outbox_b.aggregate_id,
                    version=outbox_b.version,
                    payload=outbox_b.payload,
                    error="graph-b failed",
                    retry_count=8,
                ),
            ]
        )
        self.db.commit()

        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.data_graph_id = request.headers.get(
                "x-data-ingestion-graph",
                "default",
            )
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=False,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        client = TestClient(app)
        headers = {"x-data-ingestion-graph": "graph-a"}

        sync = client.get("/api/report-graph/sync", headers=headers)
        self.assertEqual(sync.status_code, 200, sync.text)
        self.assertEqual(sync.json()["active_projection_version"], version_a)
        self.assertEqual(sync.json()["failed"], 1)
        self.assertEqual(sync.json()["dead_letter_count"], 1)
        self.assertEqual(len(sync.json()["failure_details"]), 1)
        self.assertEqual(sync.json()["failure_details"][0]["count"], 1)

        dead_letters = client.get(
            "/api/report-graph/sync/dead-letters",
            headers=headers,
        )
        self.assertEqual(dead_letters.status_code, 200, dead_letters.text)
        self.assertEqual(dead_letters.json()["total"], 1)

        adapter = InMemoryGraphProjectionAdapter()
        with patch(
            "app.report_graph.router._adapter",
            return_value=adapter,
        ):
            processed = client.post(
                "/api/report-graph/sync/process",
                headers=headers,
                json={"limit": 1000, "worker_id": "qa", "max_attempts": 2},
            )
        self.assertEqual(processed.status_code, 200, processed.text)
        self.db.expire_all()
        graph_b_pending = self.db.scalar(
            select(func.count(GraphOutbox.id)).where(
                GraphOutbox.graph_id == "graph-b",
                GraphOutbox.status == "pending",
            )
        )
        graph_a_synced = self.db.scalar(
            select(func.count(GraphOutbox.id)).where(
                GraphOutbox.graph_id == "graph-a",
                GraphOutbox.status == "synced",
            )
        )
        self.assertGreater(int(graph_a_synced or 0), 0)
        self.assertGreater(int(graph_b_pending or 0), 0)

    def test_audit_requires_dedicated_audit_role(self) -> None:
        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.data_graph_id = "default"
            roles = (
                ["audit_reader"]
                if request.headers.get("x-test-audit-reader") == "true"
                else []
            )
            request.state.caller = SimpleNamespace(
                subject="viewer",
                is_admin=False,
                roles=roles,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        client = TestClient(app)
        self.assertEqual(client.get("/api/report-graph/audit").status_code, 403)
        allowed = client.get(
            "/api/report-graph/audit",
            headers={"x-test-audit-reader": "true"},
        )
        self.assertEqual(allowed.status_code, 200, allowed.text)

    def test_graph_overview_hides_unreviewed_by_default(self) -> None:
        self.ingest()
        candidate = self.db.scalar(select(Entity).limit(1))
        self.assertIsNotNone(candidate)
        candidate.status = "candidate"
        candidate.review_status = "pending"
        self.db.commit()

        default_view = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            max_nodes=200,
        )
        review_view = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            max_nodes=200,
            include_unreviewed=True,
        )
        self.assertNotIn(candidate.id, {item["id"] for item in default_view["nodes"]})
        self.assertIn(candidate.id, {item["id"] for item in review_view["nodes"]})

    def test_rejected_graph_records_stay_hidden_even_when_unreviewed_are_included(
        self,
    ) -> None:
        created = self.ingest()
        assertion = self.db.scalar(
            select(Assertion).where(
                Assertion.report_version_id == created.run.report_version_id,
                Assertion.event_id.is_not(None),
            )
        )
        self.assertIsNotNone(assertion)
        entity = self.db.get(Entity, assertion.subject_entity_id)
        event = self.db.get(ReportEvent, assertion.event_id)
        self.assertIsNotNone(entity)
        self.assertIsNotNone(event)

        entity.review_status = "rejected"
        entity.status = "rejected"
        assertion.status = "rejected"
        event.review_status = "rejected"
        event.status = "rejected"
        self.db.commit()

        overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            page_size=500,
            include_unreviewed=True,
            mode="evidence",
            evidence_depth="evidence",
        )
        node_ids = {item["id"] for item in overview["nodes"]}
        self.assertNotIn(entity.id, node_ids)
        self.assertNotIn(assertion.id, node_ids)
        self.assertNotIn(event.id, node_ids)
        self.assertFalse(
            any(
                edge["id"] == assertion.id or edge.get("event_id") == event.id
                for edge in overview["edges"]
            )
        )

    def test_evidence_graph_defaults_to_summary_and_expands_on_demand(self) -> None:
        created = self.ingest()
        assertion = self.db.scalar(
            select(Assertion).where(
                Assertion.report_version_id == created.run.report_version_id
            )
        )
        self.assertIsNotNone(assertion)
        root = self.db.get(Entity, assertion.subject_entity_id)
        self.assertIsNotNone(root)

        summary = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=root.id,
            hops=2,
            mode="evidence",
            evidence_depth="summary",
        )
        expanded = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=root.id,
            hops=2,
            mode="evidence",
            evidence_depth="evidence",
        )
        self.assertFalse(
            {"assertion", "evidence"}.intersection(
                {item["kind"] for item in summary["nodes"]}
            )
        )
        self.assertIn("assertion", {item["kind"] for item in expanded["nodes"]})
        self.assertIn("evidence", {item["kind"] for item in expanded["nodes"]})

    def test_subgraph_hides_unreviewed_events_by_default(self) -> None:
        created = self.ingest()
        source_assertion = self.db.scalar(
            select(Assertion).where(
                Assertion.report_version_id == created.run.report_version_id,
                Assertion.event_id.is_not(None),
            )
        )
        self.assertIsNotNone(source_assertion)
        event = self.db.get(ReportEvent, source_assertion.event_id)
        root = self.db.get(Entity, source_assertion.subject_entity_id)
        self.assertIsNotNone(event)
        self.assertIsNotNone(root)
        event.review_status = "pending"
        self.db.add(
            Assertion(
                space_id=SPACE_ID,
                graph_id="default",
                subject_entity_id=root.id,
                predicate_id=source_assertion.predicate_id,
                object_entity_id=None,
                event_id=event.id,
                extraction_run_id=created.run.id,
                report_version_id=created.run.report_version_id,
                confidence=0.95,
                credibility=0.9,
                status="published",
                assertion_key="event-only-subgraph-test",
                fact_key="event-only-subgraph-test",
            )
        )
        self.db.commit()

        default_view = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=root.id,
            hops=1,
            page=1,
            page_size=100,
            mode="evidence",
        )
        review_view = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=root.id,
            hops=1,
            page=1,
            page_size=100,
            include_unreviewed=True,
            mode="evidence",
        )
        default_overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            page=1,
            page_size=100,
        )
        review_overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            page=1,
            page_size=100,
            include_unreviewed=True,
        )
        self.assertNotIn(event.id, {item["id"] for item in default_view["nodes"]})
        self.assertNotIn(event.id, {item["id"] for item in default_overview["nodes"]})
        self.assertIn(event.id, {item["id"] for item in review_view["nodes"]})
        self.assertIn(event.id, {item["id"] for item in review_overview["nodes"]})

    def test_object_relations_keep_context_event_nodes_connected(self) -> None:
        created = self.ingest()
        assertion = self.db.scalar(
            select(Assertion).where(
                Assertion.report_version_id == created.run.report_version_id,
                Assertion.object_entity_id.is_not(None),
                Assertion.event_id.is_not(None),
            )
        )
        self.assertIsNotNone(assertion)
        root = self.db.get(Entity, assertion.subject_entity_id)
        event = self.db.get(ReportEvent, assertion.event_id)
        self.assertIsNotNone(root)
        self.assertIsNotNone(event)
        event.review_status = "approved"
        self.db.commit()
        neighborhood = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=root.id,
            hops=1,
            page=1,
            page_size=100,
        )
        overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            page=1,
            page_size=500,
        )
        self.assertIn(
            assertion.event_id, {item["id"] for item in neighborhood["nodes"]}
        )
        self.assertIn(assertion.event_id, {item["id"] for item in overview["nodes"]})
        self.assertTrue(
            any(
                edge["target"] == assertion.event_id
                and edge["label"] in {"关联事件", "参与事件", "事件地点"}
                for edge in neighborhood["edges"]
            )
        )
        self.assertTrue(
            any(
                edge["target"] == assertion.event_id
                and edge["label"] in {"关联事件", "参与事件", "事件地点"}
                for edge in overview["edges"]
            )
        )

    def test_graph_overview_can_hide_redundant_context_event_nodes(self) -> None:
        created = self.ingest()
        assertion = self.db.scalar(
            select(Assertion).where(
                Assertion.report_version_id == created.run.report_version_id,
                Assertion.object_entity_id.is_not(None),
                Assertion.event_id.is_not(None),
            )
        )
        self.assertIsNotNone(assertion)
        assert assertion is not None
        overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            page=1,
            page_size=500,
            include_unreviewed=True,
            include_events=False,
        )
        node_ids = {item["id"] for item in overview["nodes"]}
        self.assertNotIn(assertion.event_id, node_ids)
        self.assertFalse(
            any(
                edge.get("kind") == "event"
                or edge.get("target") == assertion.event_id
                for edge in overview["edges"]
            )
        )
        self.assertIn(assertion.subject_entity_id, node_ids)
        self.assertIn(assertion.object_entity_id, node_ids)

    def test_events_without_assertions_are_connected_through_participants(self) -> None:
        created = self.ingest()
        assertion = self.db.scalar(
            select(Assertion).where(
                Assertion.report_version_id == created.run.report_version_id
            )
        )
        self.assertIsNotNone(assertion)
        root = self.db.get(Entity, assertion.subject_entity_id)
        self.assertIsNotNone(root)
        event = ReportEvent(
            space_id=SPACE_ID,
            graph_id="default",
            event_type="联合演训",
            title="独立事件节点",
            participant_entity_ids=[root.id],
            status="active",
            review_status="approved",
            confidence=0.8,
        )
        self.db.add(event)
        self.db.commit()

        overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            page=1,
            page_size=500,
        )
        neighborhood = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=root.id,
            hops=1,
            page=1,
            page_size=100,
        )
        self.assertIn(event.id, {item["id"] for item in overview["nodes"]})
        self.assertIn(event.id, {item["id"] for item in neighborhood["nodes"]})
        self.assertTrue(
            any(
                edge["source"] == root.id
                and edge["target"] == event.id
                and edge["label"] == "参与事件"
                for edge in neighborhood["edges"]
            )
        )

    def test_event_without_assertions_can_be_reviewed_through_participant(self) -> None:
        created = self.ingest()
        assertion = self.db.scalar(
            select(Assertion).where(
                Assertion.report_version_id == created.run.report_version_id
            )
        )
        self.assertIsNotNone(assertion)
        participant = self.db.get(Entity, assertion.subject_entity_id)
        self.assertIsNotNone(participant)
        event = ReportEvent(
            space_id=SPACE_ID,
            graph_id="default",
            event_type="行动事件",
            title="无关系事实的独立事件",
            participant_entity_ids=[participant.id],
            status="candidate",
            review_status="pending",
            confidence=0.8,
        )
        self.db.add(event)
        self.db.commit()

        result = decide_review(
            self.db,
            space_id=SPACE_ID,
            graph_id="default",
            viewer=VIEWER,
            payload=ReviewRequest(
                target_type="event",
                target_id=event.id,
                decision="approve",
                reason="独立事件证据充分",
            ),
        )

        self.assertEqual(result["new_status"], "approved")
        self.db.refresh(event)
        self.assertEqual(event.review_status, "approved")
        self.assertEqual(event.status, "active")

    def test_subgraph_pages_keep_complete_edges_and_stable_seeds(self) -> None:
        created = self.ingest()
        assertion = self.db.scalar(
            select(Assertion).where(
                Assertion.report_version_id == created.run.report_version_id
            )
        )
        self.assertIsNotNone(assertion)
        root = self.db.get(Entity, assertion.subject_entity_id)
        self.assertIsNotNone(root)

        first = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=root.id,
            hops=3,
            page=1,
            page_size=2,
        )
        all_seed_ids: list[str] = []
        for page in range(1, (first["total_pages"] or 1) + 1):
            result = subgraph(
                self.db,
                space_id=SPACE_ID,
                viewer=VIEWER,
                entity_id=root.id,
                hops=3,
                page=page,
                page_size=2,
            )
            node_ids = {item["id"] for item in result["nodes"]}
            all_seed_ids.extend(result["seed_node_ids"])
            for edge in result["edges"]:
                self.assertIn(edge["source"], node_ids)
                self.assertTrue(not edge["target"] or edge["target"] in node_ids)
        self.assertEqual(len(all_seed_ids), len(set(all_seed_ids)))

    def test_entity_neighborhood_is_a_subset_of_graph_overview(self) -> None:
        created = self.ingest()
        assertion = self.db.scalar(
            select(Assertion).where(
                Assertion.report_version_id == created.run.report_version_id
            )
        )
        self.assertIsNotNone(assertion)
        root = self.db.get(Entity, assertion.subject_entity_id)
        self.assertIsNotNone(root)
        overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            graph_id="default",
            page=1,
            page_size=500,
        )
        neighborhood = subgraph(
            self.db,
            space_id=SPACE_ID,
            viewer=VIEWER,
            entity_id=root.id,
            hops=3,
            page=1,
            page_size=100,
        )
        overview_ids = {item["id"] for item in overview["nodes"]}
        neighborhood_ids = {item["id"] for item in neighborhood["nodes"]}
        neighborhood_only = [
            item
            for item in neighborhood["nodes"]
            if item["id"] in neighborhood_ids - overview_ids
        ]
        event_debug = [
            {
                "id": item["id"],
                "assertions": [
                    {
                        "id": value.id,
                        "status": value.status,
                        "confidence": value.confidence,
                        "report_version_id": value.report_version_id,
                    }
                    for value in self.db.scalars(
                        select(Assertion).where(Assertion.event_id == item["id"])
                    ).all()
                ],
            }
            for item in neighborhood_only
            if item["kind"] == "event"
        ]
        self.assertTrue(
            neighborhood_ids.issubset(overview_ids),
            (
                f"neighborhood-only={neighborhood_only} debug={event_debug} "
                f"overview_total={overview.get('total_nodes')} "
                f"overview_pages={overview.get('total_pages')} "
                f"overview_edges={[edge.get('assertion_id') for edge in overview.get('edges', [])]} "
                f"root={root.canonical_name}/{root.status}/{root.review_status}"
            ),
        )

    def test_default_lists_hide_unapproved_results(self) -> None:
        self.ingest()
        entity = self.db.scalar(select(Entity).limit(1))
        assertion = self.db.scalar(select(Assertion).limit(1))
        event = self.db.scalar(select(ReportEvent).limit(1))
        self.assertIsNotNone(entity)
        self.assertIsNotNone(assertion)
        self.assertIsNotNone(event)
        entity.status = "review"
        entity.review_status = "pending"
        assertion.status = "review"
        event.review_status = "pending"
        self.db.commit()

        common = {
            "space_id": SPACE_ID,
            "viewer": VIEWER,
            "page": 1,
            "page_size": 200,
        }
        self.assertNotIn(
            entity.id,
            {item["id"] for item in list_entities(self.db, **common)["entries"]},
        )
        self.assertNotIn(
            assertion.id,
            {item["id"] for item in list_assertions(self.db, **common)["entries"]},
        )
        self.assertNotIn(
            event.id,
            {item["id"] for item in list_events(self.db, **common)["entries"]},
        )
        self.assertIn(
            entity.id,
            {
                item["id"]
                for item in list_entities(
                    self.db,
                    **{**common, "status": "review"},
                )["entries"]
            },
        )
        self.assertIn(
            entity.id,
            {
                item["id"]
                for item in list_entities(
                    self.db,
                    **{**common, "status": "all"},
                )["entries"]
            },
        )
        self.assertIn(
            assertion.id,
            {
                item["id"]
                for item in list_assertions(
                    self.db,
                    **{**common, "status": "all"},
                )["entries"]
            },
        )
        self.assertIn(
            event.id,
            {
                item["id"]
                for item in list_events(
                    self.db,
                    **{**common, "status": "all"},
                )["entries"]
            },
        )

    def test_review_terms_hard_cases_and_dead_letters_are_server_paged(self) -> None:
        self.ingest()
        entities = list(self.db.scalars(select(Entity).limit(3)).all())
        for entity in entities:
            entity.status = "candidate"
            entity.review_status = "pending"
        self.db.add_all(
            [
                TermLexicon(
                    space_id=SPACE_ID,
                    surface_form=f"术语-{index}",
                    canonical_meaning=f"含义-{index}",
                    entity_type="Other",
                    aliases=[],
                    abbreviations=[],
                    phonetic_keys=[],
                    scope="default",
                    examples=[],
                    negative_examples=[],
                    review_status="approved",
                    version=1,
                )
                for index in range(12)
            ]
        )
        self.db.add_all(
            [
                HardCase(
                    space_id=SPACE_ID,
                    target_type="entity",
                    target_id=f"case-{index}",
                    reason="QA pagination",
                    notes="",
                    tags=[],
                    status="open",
                    created_by="qa",
                )
                for index in range(12)
            ]
        )
        outboxes = list(self.db.scalars(select(GraphOutbox).limit(2)).all())
        self.db.add_all(
            [
                GraphDeadLetter(
                    space_id=SPACE_ID,
                    graph_id=item.graph_id,
                    projection_version=item.projection_version,
                    outbox_id=item.id,
                    aggregate_type=item.aggregate_type,
                    aggregate_id=item.aggregate_id,
                    version=item.version,
                    payload=item.payload,
                    error="dead",
                    retry_count=8,
                )
                for item in outboxes
            ]
        )
        self.db.commit()

        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.data_graph_id = "default"
            request.state.caller = SimpleNamespace(
                subject=VIEWER.subject,
                is_admin=False,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        client = TestClient(app)
        review = client.get(
            "/api/report-graph/entities",
            params={"status": "review", "page": 2, "page_size": 1},
        )
        terms = client.get(
            "/api/report-graph/terms",
            params={"page": 2, "page_size": 10},
        )
        hard_cases = client.get(
            "/api/report-graph/hard-cases",
            params={"page": 2, "page_size": 10},
        )
        dead_letters = client.get(
            "/api/report-graph/sync/dead-letters",
            params={"page": 2, "page_size": 1},
        )
        self.assertEqual(review.status_code, 200, review.text)
        self.assertEqual(review.json()["total"], 3)
        self.assertEqual(len(review.json()["entries"]), 1)
        self.assertEqual(terms.status_code, 200, terms.text)
        self.assertGreaterEqual(terms.json()["total"], 12)
        self.assertEqual(
            len(terms.json()["entries"]),
            min(10, terms.json()["total"] - 10),
        )
        self.assertEqual(hard_cases.status_code, 200, hard_cases.text)
        self.assertEqual(hard_cases.json()["total"], 12)
        self.assertEqual(len(hard_cases.json()["entries"]), 2)
        self.assertEqual(dead_letters.status_code, 200, dead_letters.text)
        self.assertEqual(dead_letters.json()["total"], 2)
        self.assertEqual(len(dead_letters.json()["entries"]), 1)

    def test_cross_assertion_conflict_counts_share_fact_group(self) -> None:
        self.ingest()
        base = self.db.scalar(select(Assertion).limit(1))
        self.assertIsNotNone(base)
        conflicting = Assertion(
            space_id=base.space_id,
            graph_id=base.graph_id,
            subject_entity_id=base.subject_entity_id,
            predicate_id=base.predicate_id,
            object_entity_id=base.object_entity_id,
            event_id=base.event_id,
            extraction_run_id=base.extraction_run_id,
            report_version_id=base.report_version_id,
            time_granularity=base.time_granularity,
            timezone=base.timezone,
            time_raw_text=base.time_raw_text,
            time_inferred_by=base.time_inferred_by,
            modality="denied",
            source_stance="denied",
            reported_source="opponent denial",
            certainty=0.7,
            confidence=0.8,
            credibility=0.4,
            status="review",
            evidence_count=1,
            support_count=0,
            contradict_count=1,
            assertion_key="conflicting-assertion",
            fact_key=base.fact_key,
            relation_role_digest=base.relation_role_digest,
            version=1,
            graph_sync_status="pending",
        )
        base.support_count = 1
        base.contradict_count = 0
        base.evidence_count = 1
        self.db.add(conflicting)
        self.db.flush()
        _refresh_fact_conflict_counts(
            self.db,
            space_id=SPACE_ID,
            graph_id="default",
            fact_key=base.fact_key,
        )
        self.db.commit()
        self.db.refresh(base)
        self.db.refresh(conflicting)
        self.assertEqual(base.support_count, 1)
        self.assertEqual(base.contradict_count, 1)
        self.assertEqual(conflicting.support_count, 1)
        self.assertEqual(conflicting.contradict_count, 1)
        self.assertEqual(base.fact_key, conflicting.fact_key)

    def test_projection_resources_are_physically_scoped_to_graph_library(self) -> None:
        live_a = BKNRestGraphProjectionAdapter(
            space_id=SPACE_ID,
            graph_id="graph-a",
            projection_version="live",
        ).resource_id
        live_b = BKNRestGraphProjectionAdapter(
            space_id=SPACE_ID,
            graph_id="graph-b",
            projection_version="live",
        ).resource_id
        self.assertNotEqual(live_a, live_b)

        first = rebuild_projection(
            self.db,
            space_id=SPACE_ID,
            graph_id="graph-a",
            projection_version="same-version",
        )
        second = rebuild_projection(
            self.db,
            space_id=SPACE_ID,
            graph_id="graph-b",
            projection_version="same-version",
        )
        self.assertNotEqual(first.resource_id, second.resource_id)
        self.assertNotEqual(first.storage_version, second.storage_version)
        self.assertEqual(first.graph_id, "graph-a")
        self.assertEqual(second.graph_id, "graph-b")

    def test_projection_version_rollback_restores_previous_physical_resource(
        self,
    ) -> None:
        self.ingest()
        first = rebuild_projection(
            self.db,
            space_id=SPACE_ID,
            graph_id="default",
            projection_version="rollback-v1",
        )
        second = rebuild_projection(
            self.db,
            space_id=SPACE_ID,
            graph_id="default",
            projection_version="rollback-v2",
        )
        first.status = "ready"
        second.status = "ready"
        self.db.commit()
        activate_projection_version(
            self.db,
            space_id=SPACE_ID,
            projection_id=first.id,
        )
        activate_projection_version(
            self.db,
            space_id=SPACE_ID,
            projection_id=second.id,
        )
        rolled_back = activate_projection_version(
            self.db,
            space_id=SPACE_ID,
            projection_id=first.id,
            rollback=True,
        )
        self.db.expire_all()
        self.assertEqual(rolled_back.status, "active")
        self.assertEqual(
            self.db.get(GraphProjectionVersion, second.id).status,
            "rolled_back",
        )
        self.assertEqual(
            _adapter(self.db, SPACE_ID).resource_id,
            first.resource_id,
        )

    def test_projection_activation_rejects_a_different_graph(self) -> None:
        projection = rebuild_projection(
            self.db,
            space_id=SPACE_ID,
            graph_id="graph-a",
            projection_version="scoped-activation",
        )
        projection.status = "ready"
        self.db.commit()

        with self.assertRaisesRegex(LookupError, "投影版本不存在"):
            activate_projection_version(
                self.db,
                space_id=SPACE_ID,
                graph_id="graph-b",
                projection_id=projection.id,
            )

        activated = activate_projection_version(
            self.db,
            space_id=SPACE_ID,
            graph_id="graph-a",
            projection_id=projection.id,
        )
        self.assertEqual(activated.id, projection.id)
