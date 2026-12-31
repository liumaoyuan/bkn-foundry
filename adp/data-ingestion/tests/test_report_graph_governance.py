# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import asyncio
from datetime import datetime
import io
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

import httpx
from fastapi import HTTPException
from fastapi import BackgroundTasks, FastAPI
from sqlalchemy import create_engine, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.models import Base, Dataset, IngestionRun, StageRun
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.alignment import align_entity, canonical_entity_key
from app.report_graph.graph_projection import BKNRestGraphProjectionAdapter
from app.report_graph.models import (
    Assertion,
    Entity,
    EntityMergeHistory,
    EntityMention,
    EntityResolutionCandidate,
    EntitySplitHistory,
    EventAlignment,
    ExtractionRun,
    Report,
    ReportAcl,
    ReportEvent,
    ReportGraphCollection,
    ReportGraphCollectionVersion,
    ReportVersion,
    TermLexicon,
)
from app.report_graph.repository import (
    create_hard_case,
    decide_event_alignment,
    decide_review,
    entity_detail,
    ensure_default_graph_collection,
    graph_overview,
    list_hard_cases,
    list_entities,
    list_events,
    list_reports,
    report_detail,
    report_acls,
    resolve_hard_case,
    set_report_acl,
    merge_entities,
    split_entity,
)
from app.report_graph.router import _lookup_error
from app.report_graph.schemas import (
    EntityMergeRequest,
    EntitySplitRequest,
    EventAlignmentDecisionRequest,
    HardCaseRequest,
    ReportAclRequest,
    ReportIngestOptions,
    ReviewRequest,
)
from app.report_graph.security import (
    Viewer,
    can_export_report,
    can_view_report,
    visible_report_ids,
)
from app.report_graph.service import (
    create_report_run,
    process_extraction_run,
    retry_extraction_run,
)
from app.report_graph.template import REPORT_GRAPH_PIPELINE_TEMPLATE
from app.pipeline import _run_report_graph_pipeline
from app.main import create_run
from app.report_graph.router import router as report_graph_router
from app.storage import storage
from app.database import get_db
from starlette.datastructures import UploadFile
from starlette.requests import Request
from starlette.testclient import TestClient


SPACE_ID = "default"
OWNER = Viewer(subject="analyst-owner", is_admin=False, trace_id="trace-owner")
ADMIN = Viewer(subject="admin", is_admin=True, trace_id="trace-admin")
ANCHOR = datetime(2026, 12, 4, 9, 30, tzinfo=ZoneInfo("Asia/Shanghai"))
CONTENT = ("昨日凌晨，东海舰队下辖第3驱逐舰支队，张三调往东海舰队。").encode("utf-8")


class ReportGraphGovernanceTest(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.db: Session = self.factory()
        self.storage_values: dict[str, bytes] = {}

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def _storage_context(self):
        def save_bytes(_kind, _run_id, _filename, content, *_args, **_kwargs):
            uri = f"memory://{len(self.storage_values) + 1}"
            self.storage_values[uri] = content
            return uri

        return (
            patch.object(storage, "save_bytes", side_effect=save_bytes),
            patch.object(
                storage,
                "read_bytes",
                side_effect=lambda uri: self.storage_values[uri],
            ),
        )

    def _ingest(self, content: bytes = CONTENT, filename: str = "report.txt"):
        save_patch, read_patch = self._storage_context()
        with save_patch, read_patch:
            created = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename=filename,
                content=content,
                options=ReportIngestOptions(
                    title="治理测试报文",
                    issued_at=ANCHOR,
                    received_at=ANCHOR,
                ),
                viewer=OWNER,
            )
            return created, process_extraction_run(
                self.db,
                run_id=created.run.id,
                space_id=SPACE_ID,
            )

    def test_acl_restricts_and_grants_report_access(self) -> None:
        created, _ = self._ingest()
        report = self.db.get(Report, created.report.id)
        reader = Viewer(subject="reader")
        self.assertFalse(can_view_report(self.db, report, reader))
        set_report_acl(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            report_id=report.id,
            payload=ReportAclRequest(
                subject="reader",
                can_view=True,
                can_review=True,
                can_export=True,
            ),
        )
        self.assertTrue(can_view_report(self.db, report, reader))
        self.assertTrue(can_export_report(self.db, report, reader))
        entries = report_acls(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            report_id=report.id,
        )
        self.assertIn("reader", {item["subject"] for item in entries})

    def test_same_content_is_not_reused_across_report_owners(self) -> None:
        save_patch, read_patch = self._storage_context()
        other = Viewer(subject="other-owner")
        with save_patch, read_patch:
            first = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="same.txt",
                content=CONTENT,
                options=ReportIngestOptions(
                    title="第一份",
                    issued_at=ANCHOR,
                    classification="internal",
                ),
                viewer=OWNER,
            )
            process_extraction_run(
                self.db,
                run_id=first.run.id,
                space_id=SPACE_ID,
            )
            second = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="same.txt",
                content=CONTENT,
                options=ReportIngestOptions(
                    title="第二份",
                    issued_at=ANCHOR,
                    classification="secret",
                    security_scope="restricted",
                ),
                viewer=other,
            )

        self.assertFalse(second.reused)
        self.assertNotEqual(second.report.id, first.report.id)
        self.assertEqual(second.report.owner_subject, "other-owner")
        first_report = self.db.get(Report, first.report.id)
        self.assertEqual(first_report.owner_subject, OWNER.subject)
        self.assertEqual(first_report.classification, "internal")

    def test_auto_mode_keeps_agent_extraction_without_quality_gate(self) -> None:
        save_patch, read_patch = self._storage_context()
        with save_patch, read_patch:
            created = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="auto-report.txt",
                content=CONTENT,
                options=ReportIngestOptions(
                    title="auto 质量门槛不阻断",
                    extraction_mode="auto",
                ),
                viewer=OWNER,
            )
        self.assertEqual(created.run.status, "queued")
        self.assertNotIn("quality_gate", created.run.stage_status)
        self.assertEqual(created.run.warnings, [])

    def test_forced_model_extraction_mode_is_removed(self) -> None:
        with self.assertRaises(ValueError):
            ReportIngestOptions(extraction_mode="model")

    def test_rules_run_without_facts_is_failed_not_success(self) -> None:
        save_patch, read_patch = self._storage_context()
        with save_patch, read_patch:
            created = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="empty-facts.txt",
                content="这是一段不含实体、关系或事件的说明文字。".encode("utf-8"),
                options=ReportIngestOptions(
                    title="无事实报文",
                    extraction_mode="rules",
                ),
                viewer=OWNER,
            )
            result = process_extraction_run(
                self.db,
                run_id=created.run.id,
                space_id=SPACE_ID,
            )
        self.assertEqual(result.run.status, "failed")
        self.assertIn("抽取未识别到任何实体或事件", result.run.error_message)

    def test_report_counts_and_pending_detail_match_relational_rows(self) -> None:
        created, result = self._ingest(
            ("2026年12月1日，台湾海军“成功舰”从高雄港出发，向西南海域航行。").encode(
                "utf-8"
            ),
            filename="counts.txt",
        )
        self.assertIn(
            result.run.status,
            {"success", "success_with_warnings"},
            result.run.error_message,
        )
        self.assertGreater(result.counts["entities"], 0)
        listing = list_reports(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            page=1,
            page_size=20,
        )
        entry = listing["entries"][0]
        self.assertEqual(entry["id"], created.report.id)
        self.assertGreater(entry["entity_count"], 0)
        self.assertEqual(entry["entity_count"], result.counts["entities"])
        self.assertEqual(entry["relation_count"], result.counts["assertions"])
        self.assertEqual(entry["event_count"], result.counts["events"])
        detail = report_detail(
            self.db,
            space_id=SPACE_ID,
            report_id=created.report.id,
            viewer=OWNER,
        )
        self.assertEqual(
            detail["section_totals"]["review_items"],
            detail["pending_review_count"],
        )
        baseline_pending = detail["pending_review_count"]
        source_mention = self.db.scalar(
            select(EntityMention).where(
                EntityMention.report_id == created.report.id,
            )
        )
        self.assertIsNotNone(source_mention)
        event_only_entity = Entity(
            space_id=SPACE_ID,
            graph_id=created.report.graph_id,
            entity_type="Event",
            canonical_name="仅事件候选",
            canonical_key=f"event-only-{created.report.id}",
            status="candidate",
            review_status="pending",
            confidence=0.5,
        )
        self.db.add(event_only_entity)
        self.db.flush()
        self.db.add(
            EntityMention(
                space_id=SPACE_ID,
                report_id=source_mention.report_id,
                report_version_id=source_mention.report_version_id,
                extraction_run_id=source_mention.extraction_run_id,
                chunk_id=source_mention.chunk_id,
                surface_form="仅事件候选",
                candidate_types=["Event"],
                normalized_form="仅事件候选",
                entity_id=event_only_entity.id,
                evidence_id=source_mention.evidence_id,
                status="candidate",
            )
        )
        endpoint_assertion = self.db.scalar(
            select(Assertion)
            .where(
                Assertion.space_id == SPACE_ID,
                Assertion.report_version_id == source_mention.report_version_id,
            )
            .limit(1)
        )
        self.assertIsNotNone(endpoint_assertion)
        endpoint_assertion.object_entity_id = event_only_entity.id
        self.db.commit()
        overview = graph_overview(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            graph_id=created.report.graph_id,
            include_unreviewed=True,
            include_events=False,
        )
        event_entity_node = next(
            item
            for item in overview["nodes"]
            if item["id"] == event_only_entity.id
        )
        self.assertEqual(event_entity_node["kind"], "entity")
        self.assertEqual(event_entity_node["entity_type"], "Event")

        refreshed = list_reports(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            page=1,
            page_size=20,
            graph_id=created.report.graph_id,
        )
        self.assertEqual(
            refreshed["entries"][0]["pending_review_count"],
            baseline_pending,
        )
        review_entities = list_entities(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            page=1,
            page_size=200,
            status="review",
            graph_id=created.report.graph_id,
        )
        self.assertNotIn(
            event_only_entity.id,
            {item["id"] for item in review_entities["entries"]},
        )

    def test_missing_stored_source_maps_to_not_found(self) -> None:
        error = _lookup_error(FileNotFoundError("missing"))
        self.assertEqual(error.status_code, 404)

    def test_database_busy_error_does_not_expose_sql(self) -> None:
        error = _lookup_error(
            OperationalError(
                "SELECT secret FROM report_graph_entity",
                {},
                Exception("(1038, 'Out of sort memory')"),
            )
        )
        self.assertEqual(error.status_code, 503)
        self.assertEqual(error.detail, "图谱数据库查询繁忙，请稍后重试")
        self.assertNotIn("SELECT", str(error.detail))

    def test_acl_requires_export_permission_for_source_download(self) -> None:
        created, _ = self._ingest()
        report = self.db.get(Report, created.report.id)
        reader = Viewer(subject="view-only-reader")
        set_report_acl(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            report_id=report.id,
            payload=ReportAclRequest(
                subject="view-only-reader",
                can_view=True,
                can_review=False,
                can_export=False,
            ),
        )
        self.assertTrue(can_view_report(self.db, report, reader))
        self.assertFalse(can_export_report(self.db, report, reader))

    def test_unrestricted_reports_remain_visible_when_other_acls_exist(
        self,
    ) -> None:
        restricted, _ = self._ingest(
            CONTENT,
            filename="restricted.txt",
        )
        public, _ = self._ingest(
            ("今日上午，东海舰队所属舰艇在东海海域执行巡逻任务。").encode("utf-8"),
            filename="public.txt",
        )
        reader = Viewer(subject="reader")
        set_report_acl(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            report_id=restricted.report.id,
            payload=ReportAclRequest(
                subject="reader",
                can_view=True,
                can_review=False,
                can_export=False,
            ),
        )
        public_acl = self.db.scalar(
            select(ReportAcl).where(
                ReportAcl.report_id == public.report.id,
            )
        )
        self.assertIsNotNone(public_acl)
        self.db.delete(public_acl)
        self.db.commit()

        visible = visible_report_ids(
            self.db,
            space_id=SPACE_ID,
            viewer=reader,
        )
        self.assertEqual(
            visible,
            {restricted.report.id, public.report.id},
        )
        listed = list_reports(
            self.db,
            space_id=SPACE_ID,
            viewer=reader,
            page=1,
            page_size=20,
        )
        self.assertEqual(
            {item["id"] for item in listed["entries"]},
            {restricted.report.id, public.report.id},
        )

    def test_entity_detail_hides_assertions_from_restricted_reports(
        self,
    ) -> None:
        visible_report, _ = self._ingest(
            CONTENT,
            filename="visible.txt",
        )
        hidden_report, _ = self._ingest(
            ("昨日凌晨，东海舰队下辖第3驱逐舰支队，李四调往东海舰队。").encode("utf-8"),
            filename="hidden.txt",
        )
        set_report_acl(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            report_id=visible_report.report.id,
            payload=ReportAclRequest(
                subject="reader",
                can_view=True,
                can_review=False,
                can_export=False,
            ),
        )
        entity = self.db.scalar(
            select(Entity).where(Entity.canonical_name == "东海舰队")
        )
        self.assertIsNotNone(entity)
        visible_version_ids = set(
            self.db.scalars(
                select(ReportVersion.id).where(
                    ReportVersion.report_id.in_({visible_report.report.id})
                )
            ).all()
        )
        hidden_version_ids = set(
            self.db.scalars(
                select(ReportVersion.id).where(
                    ReportVersion.report_id == hidden_report.report.id
                )
            ).all()
        )
        self.assertTrue(visible_version_ids)
        self.assertTrue(hidden_version_ids)
        detail = entity_detail(
            self.db,
            space_id=SPACE_ID,
            entity_id=entity.id,
            viewer=Viewer(subject="reader"),
        )
        returned_ids = {item["id"] for item in detail["assertions"]}
        visible_assertion_ids = set(
            self.db.scalars(
                select(Assertion.id).where(
                    Assertion.report_version_id.in_(visible_version_ids),
                    (
                        (Assertion.subject_entity_id == entity.id)
                        | (Assertion.object_entity_id == entity.id)
                    ),
                )
            ).all()
        )
        hidden_assertion_ids = set(
            self.db.scalars(
                select(Assertion.id).where(
                    Assertion.report_version_id.in_(hidden_version_ids),
                    (
                        (Assertion.subject_entity_id == entity.id)
                        | (Assertion.object_entity_id == entity.id)
                    ),
                )
            ).all()
        )
        self.assertTrue(hidden_assertion_ids)
        self.assertEqual(returned_ids, visible_assertion_ids)
        self.assertFalse(returned_ids & hidden_assertion_ids)

        entry = next(
            item
            for item in list_entities(
                self.db,
                space_id=SPACE_ID,
                viewer=Viewer(subject="reader"),
                page=1,
                page_size=100,
            )["entries"]
            if item["id"] == entity.id
        )
        self.assertEqual(
            entry["relation_count"],
            len(visible_assertion_ids),
        )

    def test_hard_case_library_create_and_resolve(self) -> None:
        created, _ = self._ingest()
        entity = self.db.scalar(select(Entity).limit(1))
        hard_case = create_hard_case(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            payload=HardCaseRequest(
                report_id=created.report.id,
                target_type="entity",
                target_id=entity.id,
                reason="代词指代导致实体歧义",
                tags=["pronoun", "ambiguity"],
            ),
        )
        self.assertEqual(hard_case["status"], "open")
        entries = list_hard_cases(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
        )
        self.assertEqual(entries["total"], 1)
        resolved = resolve_hard_case(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            hard_case_id=hard_case["id"],
        )
        self.assertEqual(resolved["status"], "resolved")

    def test_hard_case_cannot_resolve_hidden_report(self) -> None:
        created, _ = self._ingest()
        entity = self.db.scalar(select(Entity).limit(1))
        hard_case = create_hard_case(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            payload=HardCaseRequest(
                report_id=created.report.id,
                target_type="entity",
                target_id=entity.id,
                reason="受限报文困难样本",
            ),
        )
        with self.assertRaises(HTTPException) as raised:
            resolve_hard_case(
                self.db,
                space_id=SPACE_ID,
                viewer=Viewer(subject="reader"),
                hard_case_id=hard_case["id"],
            )
        self.assertEqual(raised.exception.status_code, 403)

    def test_periodic_review_correction_creates_term_history(self) -> None:
        _, _ = self._ingest()
        entity = self.db.scalar(
            select(Entity).where(Entity.canonical_name == "东海舰队")
        )
        result = decide_review(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            payload=ReviewRequest(
                target_type="entity",
                target_id=entity.id,
                decision="correct_type",
                reason="人工修正术语",
                correction={
                    "canonical_name": "东海舰队",
                    "entity_type": "Organization",
                    "lexicon_surface": "东舰",
                    "lexicon_meaning": "东海舰队",
                },
            ),
        )
        self.assertEqual(result["new_status"], "candidate")
        term = self.db.scalar(
            select(TermLexicon).where(TermLexicon.surface_form == "东舰")
        )
        self.assertIsNotNone(term)
        self.assertEqual(term.canonical_meaning, "东海舰队")

    def test_relation_direction_correction_is_audited(self) -> None:
        _, _ = self._ingest()
        assertion = self.db.scalar(select(Assertion).limit(1))
        old_subject = assertion.subject_entity_id
        old_object = assertion.object_entity_id
        result = decide_review(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            payload=ReviewRequest(
                target_type="assertion",
                target_id=assertion.id,
                decision="correct_direction",
                reason="修正关系方向",
            ),
        )
        self.assertEqual(result["new_status"], "review")
        self.db.refresh(assertion)
        self.assertEqual(assertion.subject_entity_id, old_object)
        self.assertEqual(assertion.object_entity_id, old_subject)

    def test_retry_reuses_failed_run_and_succeeds_after_input_repair(self) -> None:
        save_patch, read_patch = self._storage_context()
        with save_patch, read_patch:
            ensure_default_graph_collection(self.db, space_id=SPACE_ID)
            created = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="broken.docx",
                content=b"not-a-docx",
                options=ReportIngestOptions(
                    title="重试测试",
                    issued_at=ANCHOR,
                ),
                viewer=OWNER,
            )
            failed = process_extraction_run(
                self.db,
                run_id=created.run.id,
                space_id=SPACE_ID,
            )
            self.assertEqual(failed.run.status, "failed")
            before_retry = self.db.scalar(
                select(ReportGraphCollection).where(
                    ReportGraphCollection.space_id == SPACE_ID,
                    ReportGraphCollection.id == "default",
                )
            )
            version_before_retry = int(before_retry.current_version_number or 0)
            still_failed = retry_extraction_run(
                self.db,
                run_id=created.run.id,
                space_id=SPACE_ID,
                viewer=OWNER,
            )
            self.assertEqual(still_failed.run.status, "failed")
            self.assertEqual(still_failed.run.retry_count, 1)
            self.db.expire_all()
            collection = self.db.scalar(
                select(ReportGraphCollection).where(
                    ReportGraphCollection.space_id == SPACE_ID,
                    ReportGraphCollection.id == "default",
                )
            )
            self.assertEqual(
                collection.current_version_number,
                version_before_retry,
            )
            version = self.db.get(ReportVersion, created.run.report_version_id)
            version.original_name = "repaired.txt"
            self.storage_values[version.source_uri] = CONTENT
            self.db.commit()
            retried = retry_extraction_run(
                self.db,
                run_id=created.run.id,
                space_id=SPACE_ID,
                viewer=OWNER,
            )
            self.assertTrue(retried.run.status.startswith("success"))
            self.assertEqual(retried.run.retry_count, 2)
            self.db.expire_all()
            collection = self.db.scalar(
                select(ReportGraphCollection).where(
                    ReportGraphCollection.space_id == SPACE_ID,
                    ReportGraphCollection.id == "default",
                )
            )
            self.assertEqual(
                collection.current_version_number,
                version_before_retry + 1,
            )
            latest_version = self.db.scalar(
                select(ReportGraphCollectionVersion)
                .where(
                    ReportGraphCollectionVersion.space_id == SPACE_ID,
                    ReportGraphCollectionVersion.graph_id == "default",
                )
                .order_by(ReportGraphCollectionVersion.version_number.desc())
                .limit(1)
            )
            self.assertEqual(latest_version.operation_type, "ingest_retry")

    def test_retry_warning_result_creates_new_model_run(self) -> None:
        _, original = self._ingest()
        original.run.status = "success_with_warnings"
        original.run.model_version = "rules-report-extractor-v3"
        self.db.commit()
        runner = SimpleNamespace(model_name="deepseek")
        replacement = SimpleNamespace(
            report=original.report,
            run=original.run,
            counts={},
        )

        with patch(
            "app.report_graph.service.process_extraction_run",
            return_value=replacement,
        ) as process:
            result = retry_extraction_run(
                self.db,
                run_id=original.run.id,
                space_id=SPACE_ID,
                model_runner=runner,
                viewer=OWNER,
            )

        self.assertIs(result, replacement)
        retried_run_id = process.call_args.kwargs["run_id"]
        self.assertNotEqual(retried_run_id, original.run.id)
        retried_run = self.db.get(ExtractionRun, retried_run_id)
        self.assertIsNotNone(retried_run)
        self.assertEqual(retried_run.model_version, "deepseek")
        self.assertEqual(retried_run.status, "queued")
        self.assertEqual(
            process.call_args.kwargs["graph_version_operation"],
            "ingest_retry",
        )
        self.assertIs(
            process.call_args.kwargs["graph_version_actor"],
            OWNER,
        )

    def test_auto_agent_pipeline_records_actual_model_without_quality_gate(
        self,
    ) -> None:
        save_patch, read_patch = self._storage_context()
        with save_patch, read_patch:
            created = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report.txt",
                content=CONTENT,
                options=ReportIngestOptions(
                    model_id="deepseek-chat",
                    model_name="DeepSeek",
                    model_resolution="platform_default",
                    model_version="rules-report-extractor-v3",
                    extraction_mode="auto",
                ),
                viewer=OWNER,
            )
        self.assertEqual(created.report.extraction_model, "deepseek-chat")
        self.assertNotIn("quality_gate", created.run.stage_status)

    def test_new_entity_status_uses_alignment_score(self) -> None:
        existing = Entity(
            space_id=SPACE_ID,
            graph_id="default",
            entity_type="Organization",
            canonical_name="东海舰队",
            canonical_key=canonical_entity_key("Organization", "东海舰队"),
            status="active",
            review_status="approved",
            confidence=1.0,
        )
        self.db.add(existing)
        self.db.commit()

        medium = align_entity(
            self.db,
            space_id=SPACE_ID,
            surface="东海舰",
            entity_type="Organization",
            extraction_confidence=0.99,
        )
        low = align_entity(
            self.db,
            space_id=SPACE_ID,
            surface="完全无关名称",
            entity_type="Organization",
            extraction_confidence=0.99,
        )
        self.assertEqual(medium.entity.status, "review")
        self.assertEqual(medium.entity.review_status, "pending")
        self.assertGreaterEqual(medium.confidence, 0.72)
        self.assertLess(medium.confidence, 0.92)
        self.assertEqual(low.entity.status, "candidate")
        self.assertEqual(low.entity.review_status, "pending")
        self.assertLess(low.confidence, 0.72)

    def test_entity_exact_match_with_identity_conflict_goes_to_review(self) -> None:
        existing = Entity(
            space_id=SPACE_ID,
            graph_id="default",
            entity_type="Equipment",
            canonical_name="海锋一号",
            canonical_key=canonical_entity_key("Equipment", "海锋一号"),
            attributes_json={
                "hull_number": "101",
                "operator_unit": "第一支队",
            },
            status="active",
            review_status="approved",
            confidence=1.0,
        )
        self.db.add(existing)
        self.db.commit()

        result = align_entity(
            self.db,
            space_id=SPACE_ID,
            surface="海锋一号",
            entity_type="Equipment",
            extraction_confidence=0.99,
            attributes={
                "hull_number": "102",
                "operator_unit": "第二支队",
            },
        )

        self.assertEqual(result.decision, "review")
        self.assertEqual(result.entity.status, "review")
        candidate = self.db.scalar(
            select(EntityResolutionCandidate).where(
                EntityResolutionCandidate.source_entity_id == result.entity.id,
                EntityResolutionCandidate.candidate_entity_id == existing.id,
            )
        )
        self.assertIsNotNone(candidate)
        policy = (candidate.evidence_json or {}).get("policy") or {}
        blockers = policy.get("candidate_blockers") or []
        self.assertIn("装备/设施实例编号明确不同，禁止自动合并", blockers)
        self.assertIn("所属部队/军种明确不同，禁止自动合并", blockers)

    def test_entity_high_score_requires_candidate_margin(self) -> None:
        self.db.add_all(
            [
                Entity(
                    space_id=SPACE_ID,
                    graph_id="default",
                    entity_type="Equipment",
                    canonical_name="海锋一号A",
                    canonical_key=canonical_entity_key(
                        "Equipment",
                        "海锋一号A",
                    ),
                    attributes_json={},
                    status="active",
                    review_status="approved",
                    confidence=1.0,
                ),
                Entity(
                    space_id=SPACE_ID,
                    graph_id="default",
                    entity_type="Equipment",
                    canonical_name="海锋一号B",
                    canonical_key=canonical_entity_key(
                        "Equipment",
                        "海锋一号B",
                    ),
                    attributes_json={},
                    status="active",
                    review_status="approved",
                    confidence=1.0,
                ),
            ]
        )
        self.db.commit()

        def reranker(_surface, _entity_type, candidates):
            return {"scores": {item["entity_id"]: 1.0 for item in candidates}}

        result = align_entity(
            self.db,
            space_id=SPACE_ID,
            surface="海锋一号X",
            entity_type="Equipment",
            extraction_confidence=0.99,
            reranker=reranker,
        )

        self.assertEqual(result.decision, "review")
        candidate = self.db.scalar(
            select(EntityResolutionCandidate)
            .where(EntityResolutionCandidate.source_entity_id == result.entity.id)
            .order_by(EntityResolutionCandidate.rank.asc())
            .limit(1)
        )
        self.assertIsNotNone(candidate)
        policy = (candidate.evidence_json or {}).get("policy") or {}
        self.assertLess(policy["candidate_margin"], 0.08)

    def test_model_reranker_scores_are_persisted(self) -> None:
        self._ingest()
        candidate_selection = {}

        def reranker(_surface, _entity_type, candidates):
            candidate_selection["ids"] = [item["entity_id"] for item in candidates]
            return {"scores": {item["entity_id"]: 1.0 for item in candidates}}

        result = align_entity(
            self.db,
            space_id=SPACE_ID,
            surface="东海舰",
            entity_type="Organization",
            extraction_confidence=0.8,
            reranker=reranker,
        )
        candidates = list(
            self.db.scalars(
                select(EntityResolutionCandidate).where(
                    EntityResolutionCandidate.source_entity_id == result.entity.id
                )
            ).all()
        )
        self.assertTrue(candidates)
        self.assertGreater(max(item.model_score for item in candidates), 0)
        self.assertEqual(
            {item.id for item in self.db.scalars(select(Entity)).all()}
            >= set(candidate_selection["ids"]),
            True,
        )

    def test_bkn_projection_adapter_queries_projected_nodes_and_edges(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "GET" and "/catalogs/" in request.url.path:
                return httpx.Response(200, json={"id": "catalog"})
            if request.method == "GET" and "/resources/" in request.url.path:
                return httpx.Response(200, json={"id": "resource"})
            if request.method == "POST" and request.url.path.endswith("/data"):
                if request.headers.get("x-http-method-override") == "DELETE":
                    return httpx.Response(204)
                return httpx.Response(
                    200,
                    json={
                        "entries": [
                            {
                                "aggregate_type": "entity",
                                "aggregate_id": "entity-1",
                                "payload_json": {
                                    "id": "entity-1",
                                    "canonical_name": "东海舰队",
                                    "entity_type": "Organization",
                                    "status": "active",
                                    "confidence": 0.95,
                                },
                            },
                            {
                                "aggregate_type": "entity",
                                "aggregate_id": "entity-2",
                                "payload_json": {
                                    "id": "entity-2",
                                    "canonical_name": "第3驱逐舰支队",
                                    "entity_type": "Organization",
                                    "status": "active",
                                    "confidence": 0.95,
                                },
                            },
                            {
                                "aggregate_type": "assertion",
                                "aggregate_id": "assertion-1",
                                "payload_json": {
                                    "id": "assertion-1",
                                    "report_id": "report-1",
                                    "subject_entity_id": "entity-1",
                                    "object_entity_id": "entity-2",
                                    "event_id": "event-1",
                                    "predicate_id": "predicate-1",
                                    "predicate_name": "指挥",
                                    "evidence_ids": ["evidence-1"],
                                    "confidence": 0.95,
                                    "status": "published",
                                },
                            },
                            {
                                "aggregate_type": "report",
                                "aggregate_id": "report-1",
                                "payload_json": {
                                    "id": "report-1",
                                    "title": "测试报文",
                                    "status": "success",
                                },
                            },
                            {
                                "aggregate_type": "event",
                                "aggregate_id": "event-1",
                                "payload_json": {
                                    "id": "event-1",
                                    "title": "联合演训",
                                    "participant_entity_ids": ["entity-1", "entity-2"],
                                    "confidence": 0.95,
                                },
                            },
                            {
                                "aggregate_type": "evidence",
                                "aggregate_id": "evidence-1",
                                "payload_json": {
                                    "id": "evidence-1",
                                    "quote": "东海舰队指挥第3驱逐舰支队",
                                },
                            },
                        ]
                    },
                )
            return httpx.Response(404)

        client = httpx.Client(
            base_url="http://gateway",
            transport=httpx.MockTransport(handler),
        )
        adapter = BKNRestGraphProjectionAdapter(
            gateway_url="http://gateway",
            client=client,
        )
        result = adapter.query_subgraph(
            space_id=SPACE_ID,
            entity_id="entity-1",
            hops=1,
            max_nodes=20,
        )
        self.assertEqual(len(result["nodes"]), 6)
        self.assertEqual(len(result["edges"]), 7)
        labels = {edge["label"] for edge in result["edges"]}
        self.assertTrue(
            {
                "SUBJECT",
                "OBJECT",
                "REFERS_TO_EVENT",
                "MAKES_ASSERTION",
                "SUPPORTED_BY",
                "INVOLVES",
            }.issubset(labels)
        )
        client.close()

    def test_lexicon_abbreviation_aligns_to_canonical_entity(self) -> None:
        content = ("辽宁舰支援山东舰。16号舰随后支援山东舰。").encode("utf-8")
        _, result = self._ingest(content=content)
        self.assertGreaterEqual(result.counts["assertions"], 2)
        assertions = list(self.db.scalars(select(Assertion)).all())
        matching = [
            item
            for item in assertions
            if item.subject_entity_id
            and self.db.get(Entity, item.subject_entity_id).canonical_name == "辽宁舰"
            and item.object_entity_id
            and self.db.get(Entity, item.object_entity_id).canonical_name == "山东舰"
        ]
        self.assertEqual(len(matching), 2)
        lianoning = list(
            self.db.scalars(
                select(Entity).where(Entity.canonical_name == "辽宁舰")
            ).all()
        )
        self.assertEqual(len(lianoning), 1)

    def test_generic_ingestion_pipeline_delegates_to_report_graph(self) -> None:
        dataset = Dataset(
            name="报文图谱管线测试",
            slug="report-graph-pipeline-test",
            data_type="document",
            target_table="report_graph_pipeline_test",
        )
        self.db.add(dataset)
        self.db.flush()
        save_patch, read_patch = self._storage_context()
        with save_patch, read_patch:
            uri = "memory://pipeline-source"
            self.storage_values[uri] = CONTENT
            run = IngestionRun(
                dataset_id=dataset.id,
                template_code="report_graph_standard",
                status="running",
                original_name="pipeline-report.txt",
                file_type="txt",
                media_type="text/plain",
                source_context={"title": "通用管线报文"},
                file_size=len(CONTENT),
                fingerprint="pipeline-fingerprint",
                source_path=uri,
            )
            self.db.add(run)
            self.db.flush()
            stages = {}
            for sequence, key in enumerate(
                (
                    "receive",
                    "fingerprint",
                    "validate",
                    "parse",
                    "segment",
                    "extract_mentions",
                    "extract_relations_events",
                    "align_entities",
                    "align_relations",
                    "normalize_time",
                    "validate_facts",
                    "persist",
                    "outbox",
                    "verify",
                ),
                start=1,
            ):
                stage = StageRun(
                    run_id=run.id,
                    sequence=sequence,
                    stage_key=key,
                    name=key,
                    status="pending",
                )
                self.db.add(stage)
                stages[key] = stage
            self.db.commit()
            _run_report_graph_pipeline(
                self.db,
                run,
                CONTENT,
                stages,
                space_id=SPACE_ID,
            )
        self.db.refresh(run)
        self.assertEqual(run.status, "success")
        self.assertGreaterEqual(run.inserted_count, 1)
        self.assertIsNotNone(
            self.db.scalar(select(Report).where(Report.title == "通用管线报文"))
        )
        self.assertTrue(all(stage.status == "success" for stage in stages.values()))

    def test_runs_pipeline_preserves_request_owner_and_api_visibility(self) -> None:
        dataset = Dataset(
            name="报文 owner 可见性",
            slug="report-owner-visibility",
            data_type="document",
            target_table="report_owner_visibility",
        )
        self.db.add(dataset)
        self.db.commit()
        request = Request(
            {
                "type": "http",
                "method": "POST",
                "path": "/api/runs",
                "headers": [],
            }
        )
        request.state.data_space_id = SPACE_ID
        request.state.caller = SimpleNamespace(
            subject="alice",
            is_admin=False,
            roles=[],
            permissions=[],
            access_token="alice-token",
        )
        background = BackgroundTasks()
        upload = UploadFile(
            filename="taiwan-01.txt",
            file=io.BytesIO(
                (
                    "2026年12月1日，台湾海军“成功舰”从高雄港出发，向西南海域航行。"
                ).encode("utf-8")
            ),
        )
        save_patch, read_patch = self._storage_context()
        with (
            save_patch,
            read_patch,
            patch(
                "app.main.load_pipeline_template",
                return_value=SimpleNamespace(
                    name="报文图谱",
                    steps=REPORT_GRAPH_PIPELINE_TEMPLATE["steps"],
                    supported_types=["txt", "pdf", "document"],
                ),
            ),
            patch(
                "app.ingestion_service.load_pipeline_template",
                return_value=SimpleNamespace(
                    name="报文图谱",
                    steps=REPORT_GRAPH_PIPELINE_TEMPLATE["steps"],
                    supported_types=["txt", "pdf", "document"],
                ),
            ),
        ):
            response = asyncio.run(
                create_run(
                    background,
                    request,
                    upload,
                    dataset.id,
                    "report_graph_standard",
                    None,
                    "",
                    "",
                    "",
                    self.db,
                )
            )
        run = self.db.get(IngestionRun, response["id"])
        self.assertIsNotNone(run)
        self.assertEqual(run.source_context["owner_subject"], "alice")
        self.assertFalse(run.source_context["owner_is_admin"])

        stages = {stage.stage_key: stage for stage in run.stages}
        verify_save_patch, verify_read_patch = self._storage_context()
        with verify_save_patch, verify_read_patch:
            _run_report_graph_pipeline(
                self.db,
                run,
                self.storage_values[run.source_path],
                stages,
                space_id=SPACE_ID,
            )
        report = self.db.scalar(select(Report))
        self.assertIsNotNone(report)
        self.assertEqual(report.owner_subject, "alice")

        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject=request.headers.get("x-test-subject", ""),
                is_admin=False,
                roles=[],
                permissions=[],
                access_token="token",
            )
            return await call_next(request)

        app.include_router(report_graph_router)
        app.dependency_overrides[get_db] = lambda: self.db
        client = TestClient(app)
        owner_response = client.get(
            "/api/report-graph/reports",
            headers={"x-test-subject": "alice"},
        )
        other_response = client.get(
            "/api/report-graph/reports",
            headers={"x-test-subject": "bob"},
        )
        self.assertEqual(owner_response.status_code, 200, owner_response.text)
        self.assertEqual(owner_response.json()["total"], 1)
        self.assertEqual(other_response.status_code, 200, other_response.text)
        self.assertEqual(other_response.json()["total"], 0)

    def test_entity_merge_and_split_preserve_history_and_sync(self) -> None:
        self._ingest()
        organizations = list(
            self.db.scalars(
                select(Entity)
                .where(Entity.entity_type == "Organization")
                .order_by(Entity.canonical_name.asc())
            ).all()
        )
        self.assertGreaterEqual(len(organizations), 2)
        source, target = organizations[0], organizations[1]
        merged = merge_entities(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            payload=EntityMergeRequest(
                source_entity_id=source.id,
                target_entity_id=target.id,
                reason="测试合并审计",
            ),
        )
        self.assertEqual(merged["target_entity_id"], target.id)
        self.db.refresh(source)
        self.assertEqual(source.status, "merged")
        self.assertEqual(source.redirect_to_id, target.id)
        self.assertTrue(
            self.db.scalar(
                select(EntityMergeHistory).where(
                    EntityMergeHistory.source_entity_id == source.id
                )
            )
        )

        mentions = list(
            self.db.scalars(
                select(EntityMention)
                .where(EntityMention.entity_id == target.id)
                .limit(1)
            ).all()
        )
        self.assertTrue(mentions)
        split = split_entity(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            payload=EntitySplitRequest(
                source_entity_id=target.id,
                mention_ids=[mentions[0].id],
                canonical_name="拆分后的组织",
                entity_type="Organization",
                reason="测试拆分审计",
            ),
        )
        self.assertEqual(split["affected_mentions"], 1)
        self.assertTrue(
            self.db.scalar(
                select(EntitySplitHistory).where(
                    EntitySplitHistory.source_entity_id == target.id
                )
            )
        )

    def test_entity_merge_rejects_hidden_target(self) -> None:
        first, _ = self._ingest(
            CONTENT,
            filename="source.txt",
        )
        second, _ = self._ingest(
            (
                "2026年12月4日，日本海上自卫队“出云号”驱逐舰从佐世保港出发，驶往东海。"
            ).encode("utf-8"),
            filename="hidden-target.txt",
        )
        hidden_acl = self.db.scalar(
            select(ReportAcl).where(
                ReportAcl.report_id == second.report.id,
                ReportAcl.subject == OWNER.subject,
            )
        )
        self.assertIsNotNone(hidden_acl)
        second_report = self.db.get(Report, second.report.id)
        second_report.owner_subject = "other-owner"
        hidden_acl.can_view = False
        hidden_acl.can_review = False
        self.db.commit()
        source_entity = self.db.scalar(
            select(Entity)
            .join(EntityMention, EntityMention.entity_id == Entity.id)
            .where(EntityMention.report_id == first.report.id)
            .limit(1)
        )
        visible_entity_ids = select(EntityMention.entity_id).where(
            EntityMention.report_id == first.report.id
        )
        target_entity = self.db.scalar(
            select(Entity)
            .join(EntityMention, EntityMention.entity_id == Entity.id)
            .where(
                EntityMention.report_id == second.report.id,
                Entity.id.not_in(visible_entity_ids),
            )
            .limit(1)
        )
        self.assertIsNotNone(source_entity)
        self.assertIsNotNone(target_entity)

        with self.assertRaises(PermissionError):
            merge_entities(
                self.db,
                space_id=SPACE_ID,
                viewer=OWNER,
                payload=EntityMergeRequest(
                    source_entity_id=source_entity.id,
                    target_entity_id=target_entity.id,
                    reason="越权合并测试",
                ),
            )

    def test_event_alignment_links_same_event_across_reports(self) -> None:
        self._ingest(
            content=("2026年12月3日凌晨，东海舰队参与联合演训。").encode("utf-8"),
            filename="event-a.txt",
        )
        self._ingest(
            content=("2026年12月3日凌晨，东海舰队参加联合演训。").encode("utf-8"),
            filename="event-b.txt",
        )
        alignment = self.db.scalar(select(EventAlignment))
        self.assertIsNotNone(alignment)
        self.assertTrue(alignment.same_event)
        self.assertEqual(alignment.review_status, "pending")
        source_event = self.db.get(ReportEvent, alignment.source_event_id)
        target_event = self.db.get(ReportEvent, alignment.target_event_id)
        self.assertIsNotNone(source_event)
        self.assertIsNotNone(target_event)
        self.assertEqual(source_event.status, "review")
        target_event.status = "review"
        target_event.review_status = "pending"
        self.db.commit()
        pending_events = list_events(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            graph_id="default",
            status="pending",
            page=1,
            page_size=20,
        )
        pending_event_ids = {item["id"] for item in pending_events["entries"]}
        self.assertIn(target_event.id, pending_event_ids)
        self.assertNotIn(source_event.id, pending_event_ids)
        second_version = self.db.scalar(
            select(ReportVersion).where(ReportVersion.original_name == "event-b.txt")
        )
        self.assertIsNotNone(second_version)
        second_event_ids = {
            item.event_id
            for item in self.db.scalars(
                select(Assertion).where(
                    Assertion.report_version_id == second_version.id,
                    Assertion.event_id.is_not(None),
                )
            ).all()
        }
        self.assertEqual(second_event_ids, {source_event.id})
        merged = decide_event_alignment(
            self.db,
            space_id=SPACE_ID,
            graph_id="default",
            viewer=OWNER,
            payload=EventAlignmentDecisionRequest(
                alignment_id=alignment.id,
                decision="approve",
                reason="同一事件",
            ),
        )
        self.assertEqual(merged["moved_assertions"], 1)
        self.db.expire_all()
        self.assertEqual(
            self.db.get(EventAlignment, alignment.id).review_status, "approved"
        )
        moved_event_ids = {
            item.event_id
            for item in self.db.scalars(
                select(Assertion).where(
                    Assertion.report_version_id == second_version.id,
                    Assertion.event_id.is_not(None),
                )
            ).all()
        }
        self.assertEqual(moved_event_ids, {target_event.id})
