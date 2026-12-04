# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import datetime
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

import httpx
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.models import Base, Dataset, IngestionRun, StageRun
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.alignment import align_entity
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
    ReportEvent,
    ReportVersion,
    TermLexicon,
)
from app.report_graph.repository import (
    create_hard_case,
    decide_review,
    list_hard_cases,
    report_acls,
    resolve_hard_case,
    set_report_acl,
    merge_entities,
    split_entity,
)
from app.report_graph.schemas import (
    EntityMergeRequest,
    EntitySplitRequest,
    HardCaseRequest,
    ReportAclRequest,
    ReportIngestOptions,
    ReviewRequest,
)
from app.report_graph.security import Viewer, can_view_report
from app.report_graph.service import (
    create_report_run,
    process_extraction_run,
    retry_extraction_run,
)
from app.pipeline import _run_report_graph_pipeline
from app.storage import storage


SPACE_ID = "default"
OWNER = Viewer(subject="analyst-owner", is_admin=False, trace_id="trace-owner")
ADMIN = Viewer(subject="admin", is_admin=True, trace_id="trace-admin")
ANCHOR = datetime(2026, 12, 4, 9, 30, tzinfo=ZoneInfo("Asia/Shanghai"))
CONTENT = (
    "昨日凌晨，东海舰队下辖第3驱逐舰支队，张三调往东海舰队。"
).encode("utf-8")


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
        def save_bytes(_kind, _run_id, _filename, content):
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
        entries = report_acls(
            self.db,
            space_id=SPACE_ID,
            viewer=OWNER,
            report_id=report.id,
        )
        self.assertIn("reader", {item["subject"] for item in entries})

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
            version = self.db.get(ReportVersion, created.run.report_version_id)
            version.original_name = "repaired.txt"
            self.storage_values[version.source_uri] = CONTENT
            self.db.commit()
            retried = retry_extraction_run(
                self.db,
                run_id=created.run.id,
                space_id=SPACE_ID,
            )
            self.assertTrue(retried.run.status.startswith("success"))
            self.assertEqual(retried.run.retry_count, 1)

    def test_unpassed_model_version_is_blocked_by_quality_gate(self) -> None:
        with self.assertRaisesRegex(ValueError, "评测门槛"):
            create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report.txt",
                content=CONTENT,
                options=ReportIngestOptions(
                    model_version="custom-model-v2",
                    extraction_mode="model",
                ),
                viewer=OWNER,
            )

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
                                    "subject_entity_id": "entity-1",
                                    "object_entity_id": "entity-2",
                                    "predicate_id": "predicate-1",
                                    "confidence": 0.95,
                                    "status": "published",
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
        self.assertEqual(len(result["nodes"]), 2)
        self.assertEqual(len(result["edges"]), 1)
        client.close()

    def test_lexicon_abbreviation_aligns_to_canonical_entity(self) -> None:
        content = (
            "辽宁舰支援山东舰。16号舰随后支援山东舰。"
        ).encode("utf-8")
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
            self.db.scalar(
                select(Report).where(Report.title == "通用管线报文")
            )
        )
        self.assertTrue(all(stage.status == "success" for stage in stages.values()))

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

    def test_event_alignment_links_same_event_across_reports(self) -> None:
        self._ingest(
            content=(
                "2026年12月3日凌晨，东海舰队参与联合演训。"
            ).encode("utf-8"),
            filename="event-a.txt",
        )
        self._ingest(
            content=(
                "2026年12月3日凌晨，东海舰队参加联合演训。"
            ).encode("utf-8"),
            filename="event-b.txt",
        )
        alignment = self.db.scalar(select(EventAlignment))
        self.assertIsNotNone(alignment)
        self.assertTrue(alignment.same_event)
        merged_events = list(
            self.db.scalars(
                select(ReportEvent).where(ReportEvent.status == "merged")
            ).all()
        )
        self.assertTrue(merged_events)
