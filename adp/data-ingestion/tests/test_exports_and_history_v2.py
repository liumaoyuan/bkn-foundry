# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import json
import tempfile
import unittest
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from fastapi import BackgroundTasks, HTTPException
from sqlalchemy import select
from starlette.requests import Request

from app.cleaning import clean_records
from app.database import SessionLocal, init_database
from app.dataset_export_service import run_dataset_export_task
from app.dataset_table_api import preview_dataset_table_match_endpoint
from app.dataset_table_service import create_dataset_table_record
from app.models import (
    Dataset,
    DatasetExportTask,
    DatasetTable,
    IngestionRun,
)
from app.record_storage import drop_dedicated_table
from app.report_graph.export_service import (
    _report_json_payloads,
    _records_for_export,
    run_report_export_task,
)
from app.report_graph.export_router import (
    create_report_export,
    download_report_export,
    get_report_export,
    list_report_exports,
)
from app.report_graph.graph_projection import current_projection_version
from app.report_graph.models import (
    Assertion,
    AssertionEvidence,
    Entity,
    EntityMention,
    Evidence,
    ExtractionRun,
    GraphProjectionSyncHistory,
    GraphProjectionVersion,
    Predicate,
    Report,
    ReportChunk,
    ReportEvent,
    ReportExportTask,
    ReportVersion,
    ReviewDecision,
)
from app.report_graph.repository import projection_history
from app.report_graph.schemas import ReportExportCreate
from app.report_graph.router import _sync_projection_now
from app.schemas import DatasetTableMatchPreviewRequest
from app.table_record_service import write_table_records


class DatasetExportV2Test(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()

    def setUp(self) -> None:
        self.suffix = uuid4().hex[:10]
        self.db = SessionLocal()
        self.dataset = Dataset(
            id=f"export-{self.suffix}",
            name=f"Export {self.suffix}",
            slug=f"export-{self.suffix}",
            description="",
            data_type="tabular",
            target_table=f"export_{self.suffix}",
        )
        self.db.add(self.dataset)
        self.db.commit()
        self.table = create_dataset_table_record(
            self.db,
            dataset=self.dataset,
            display_name="Orders",
            table_type="tabular",
            field_schema=[
                {"name": "order_id", "data_type": "integer"},
                {"name": "amount", "data_type": "number"},
            ],
            upsert_keys=["order_id"],
        )
        self.run = IngestionRun(
            dataset_id=self.dataset.id,
            table_id=self.table.id,
            template_code="tabular_standard",
            status="success",
            original_name="orders.csv",
            file_type="csv",
            version_number=1,
            is_current=True,
            fingerprint=f"file-{self.suffix}",
            dedupe_fingerprint=f"dedupe-{self.suffix}",
            source_path="",
        )
        self.db.add(self.run)
        self.db.flush()
        write_table_records(
            self.db,
            table=self.table,
            run=self.run,
            records=[
                {
                    "id": f"record-{self.suffix}",
                    "table_id": self.table.id,
                    "run_id": self.run.id,
                    "fingerprint": f"record-{self.suffix}",
                    "record_key": f"order_id=1-{self.suffix}",
                    "data_type": "row",
                    "payload": {"order_id": 1, "amount": 22.5},
                    "raw_locator": {"raw_payload": {" order_id ": "1", "amount": "22.5"}},
                    "row_index": 0,
                    "source_id": None,
                    "source_object": "orders.csv",
                    "source_locator": {"kind": "file", "file": "orders.csv"},
                    "asset_path": "",
                    "created_at": datetime.now(UTC),
                }
            ],
            upsert_keys=["order_id"],
        )
        self.table.current_run_id = self.run.id
        self.table.current_version_number = 1
        self.table.table_revision = 1
        self.db.commit()
        self.physical = self.table.physical_table

    def tearDown(self) -> None:
        self.db.rollback()
        self.db.query(DatasetExportTask).filter(
            DatasetExportTask.dataset_id == self.dataset.id
        ).delete(synchronize_session=False)
        self.db.query(IngestionRun).filter(
            IngestionRun.dataset_id == self.dataset.id
        ).delete(synchronize_session=False)
        self.db.query(DatasetTable).filter(
            DatasetTable.dataset_id == self.dataset.id
        ).delete(synchronize_session=False)
        self.db.query(Dataset).filter(Dataset.id == self.dataset.id).delete(
            synchronize_session=False
        )
        self.db.commit()
        if self.physical:
            drop_dedicated_table(self.db.get_bind(), self.physical)
        self.db.close()

    def test_cleaning_preserves_aligned_raw_rows(self) -> None:
        result = clean_records(
            [{" Order ": " 1 ", "amount": "2.5"}],
            config={
                "trim_fields": True,
                "trim_strings": True,
                "field_types": {"Order": "integer", "amount": "number"},
                "required_fields": ["Order"],
            },
            raw_rows=[{" Order ": " 1 ", "amount": "2.5"}],
        )
        self.assertEqual(
            result.raw_rows[0],
            {" Order ": " 1 ", "amount": "2.5"},
        )
        self.assertEqual(result.rows[0], {"Order": 1, "amount": 2.5})

    def test_dataset_zip_export_includes_manifest_records_and_source(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "orders.csv"
            source.write_text("order_id,amount\n1,22.5\n", encoding="utf-8")
            self.run.source_path = str(source)
            self.db.commit()
            task = DatasetExportTask(
                dataset_id=self.dataset.id,
                table_ids=[self.table.id],
                export_format="zip",
                include_history=False,
                include_raw=False,
            )
            self.db.add(task)
            self.db.commit()
            with patch(
                "app.dataset_export_service.STORAGE_DIR",
                root / "storage",
            ), patch(
                "app.database.session_for_space",
                side_effect=lambda _space: SessionLocal(),
            ):
                run_dataset_export_task(task.id, "default")
            self.db.expire_all()
            completed = self.db.get(DatasetExportTask, task.id)
            self.assertEqual(
                completed.status,
                "completed",
                completed.error_message,
            )
            self.assertTrue(Path(completed.file_path).is_file())
            with zipfile.ZipFile(completed.file_path) as archive:
                names = set(archive.namelist())
                self.assertIn("manifest.json", names)
                self.assertIn("records.jsonl", names)
                self.assertTrue(any(name.endswith("records.csv") for name in names))
                self.assertTrue(any(name.startswith("source/") for name in names))
                manifest = json.loads(archive.read("manifest.json"))
                self.assertEqual(manifest["record_count"], 1)
                self.assertEqual(manifest["table_count"], 1)
                record = json.loads(
                    archive.read("records.jsonl").decode("utf-8").splitlines()[0]
                )
                self.assertEqual(record["payload"]["order_id"], 1)
                self.assertEqual(
                    record["raw_locator"]["raw_payload"]["amount"],
                    "22.5",
                )

    def test_dataset_export_supports_all_streaming_formats(self) -> None:
        from openpyxl import load_workbook

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch(
                "app.dataset_export_service.STORAGE_DIR",
                root / "storage",
            ), patch(
                "app.database.session_for_space",
                side_effect=lambda _space: SessionLocal(),
            ):
                for export_format in ("csv", "json", "jsonl", "xlsx"):
                    task = DatasetExportTask(
                        dataset_id=self.dataset.id,
                        table_ids=[self.table.id],
                        export_format=export_format,
                        include_history=False,
                        include_raw=False,
                    )
                    self.db.add(task)
                    self.db.commit()
                    run_dataset_export_task(task.id, "default")
                    self.db.expire_all()
                    completed = self.db.get(DatasetExportTask, task.id)
                    self.assertEqual(
                        completed.status,
                        "completed",
                        f"{export_format}: {completed.error_message}",
                    )
                    output = Path(completed.file_path)
                    self.assertTrue(output.is_file())
                    if export_format == "csv":
                        self.assertIn("order_id", output.read_text(encoding="utf-8-sig"))
                        self.assertIn("22.5", output.read_text(encoding="utf-8-sig"))
                    elif export_format == "json":
                        records = json.loads(output.read_text(encoding="utf-8"))
                        self.assertEqual(records[0]["payload"]["order_id"], 1)
                    elif export_format == "jsonl":
                        records = [
                            json.loads(line)
                            for line in output.read_text(encoding="utf-8").splitlines()
                            if line.strip()
                        ]
                        self.assertEqual(records[0]["payload"]["amount"], 22.5)
                    else:
                        workbook = load_workbook(output, read_only=True)
                        try:
                            self.assertEqual(workbook.sheetnames, ["Orders"])
                            rows = list(workbook["Orders"].iter_rows(values_only=True))
                            self.assertEqual(rows[0][0], "dataset_id")
                            self.assertTrue(any("order_id" in row for row in rows))
                        finally:
                            workbook.close()

    def test_table_match_preview_resolves_existing_and_new_tables(self) -> None:
        create = preview_dataset_table_match_endpoint(
            self.dataset.id,
            DatasetTableMatchPreviewRequest(
                filename="orders.csv",
                template_code="tabular_standard",
                inspection={
                    "file_type": "csv",
                    "columns": ["order_id", "amount"],
                    "rows": [{"order_id": 2, "amount": 3.5}],
                    "metadata": {},
                },
            ),
            self.db,
        )
        self.assertEqual(create["table_action"], "create")
        self.assertEqual(create["table_id"], "")
        self.assertEqual(create["display_name"], "orders")
        explicit = preview_dataset_table_match_endpoint(
            self.dataset.id,
            DatasetTableMatchPreviewRequest(
                filename="ignored.csv",
                template_code="tabular_standard",
                explicit_table_id=self.table.id,
                inspection={
                    "file_type": "csv",
                    "columns": ["order_id", "amount"],
                    "rows": [{"order_id": 2, "amount": 3.5}],
                    "metadata": {},
                },
            ),
            self.db,
        )
        self.assertEqual(explicit["table_action"], "reuse")
        self.assertEqual(explicit["table_id"], self.table.id)
        create = preview_dataset_table_match_endpoint(
            self.dataset.id,
            DatasetTableMatchPreviewRequest(
                filename="suppliers.csv",
                template_code="tabular_standard",
                inspection={
                    "file_type": "csv",
                    "columns": ["supplier_id", "name"],
                    "rows": [{"supplier_id": 1, "name": "A"}],
                    "metadata": {},
                },
            ),
            self.db,
        )
        self.assertEqual(create["table_action"], "create")
        self.assertEqual(create["display_name"], "suppliers")


class ReportExportAndHistoryV2Test(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()

    def setUp(self) -> None:
        self.suffix = uuid4().hex[:10]
        self.space_id = f"export-space-{self.suffix}"
        self.db = SessionLocal()
        self.report = Report(
            space_id=self.space_id,
            graph_id="default",
            title=f"Report {self.suffix}",
            classification="internal",
            security_scope="default",
            parse_status="success",
        )
        self.db.add(self.report)
        self.db.flush()
        self.version = ReportVersion(
            report_id=self.report.id,
            version_number=1,
            original_name="report.txt",
            source_uri="",
            file_fingerprint=f"report-file-{self.suffix}",
            media_type="text/plain",
            status="active",
        )
        self.db.add(self.version)
        self.db.flush()
        self.report.current_version_id = self.version.id
        self.run = ExtractionRun(
            space_id=self.space_id,
            report_id=self.report.id,
            report_version_id=self.version.id,
            status="success",
            dedupe_key=f"run-{self.suffix}",
            model_version="m1",
            prompt_version="p1",
            lexicon_version="l1",
            ontology_version="o1",
        )
        self.db.add(self.run)
        self.db.flush()
        self.chunk = ReportChunk(
            space_id=self.space_id,
            report_id=self.report.id,
            report_version_id=self.version.id,
            extraction_run_id=self.run.id,
            chunk_index=0,
            char_start=0,
            char_end=10,
            text="alpha beta",
            text_hash=f"chunk-{self.suffix}",
        )
        self.db.add(self.chunk)
        self.db.flush()
        self.evidence = Evidence(
            space_id=self.space_id,
            report_id=self.report.id,
            chunk_id=self.chunk.id,
            page_number=1,
            char_start=0,
            char_end=5,
            quote="alpha",
        )
        self.db.add(self.evidence)
        self.db.flush()
        self.predicate = Predicate(
            space_id=self.space_id,
            canonical_name=f"rel_{self.suffix}",
        )
        self.subject = Entity(
            space_id=self.space_id,
            graph_id="default",
            entity_type="vessel",
            canonical_name=f"Subject {self.suffix}",
            canonical_key=f"subject-{self.suffix}",
        )
        self.object = Entity(
            space_id=self.space_id,
            graph_id="default",
            entity_type="zone",
            canonical_name=f"Object {self.suffix}",
            canonical_key=f"object-{self.suffix}",
        )
        self.db.add_all([self.predicate, self.subject, self.object])
        self.db.flush()
        self.event = ReportEvent(
            space_id=self.space_id,
            graph_id="default",
            event_type="movement",
            title=f"Event {self.suffix}",
        )
        self.db.add(self.event)
        self.db.flush()
        self.assertion = Assertion(
            space_id=self.space_id,
            graph_id="default",
            subject_entity_id=self.subject.id,
            predicate_id=self.predicate.id,
            object_entity_id=self.object.id,
            event_id=self.event.id,
            extraction_run_id=self.run.id,
            report_version_id=self.version.id,
            assertion_key=f"assertion-{self.suffix}",
            status="published",
        )
        self.db.add(self.assertion)
        self.db.flush()
        self.db.add(
            AssertionEvidence(
                assertion_id=self.assertion.id,
                evidence_id=self.evidence.id,
            )
        )
        self.mention = EntityMention(
            space_id=self.space_id,
            report_id=self.report.id,
            report_version_id=self.version.id,
            extraction_run_id=self.run.id,
            chunk_id=self.chunk.id,
            surface_form="Alpha",
            normalized_form="alpha",
            entity_id=self.subject.id,
            evidence_id=self.evidence.id,
        )
        self.db.add(self.mention)
        self.db.add(
            ReviewDecision(
                space_id=self.space_id,
                target_type="assertion",
                target_id=self.assertion.id,
                decision="approve",
                new_status="approved",
                reviewer="tester",
            )
        )
        self.db.commit()

    def tearDown(self) -> None:
        from app.report_graph.models import (
            AuditLog,
            ReportAcl,
        )

        self.db.rollback()
        self.db.query(ReportExportTask).filter(
            ReportExportTask.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(GraphProjectionSyncHistory).filter(
            GraphProjectionSyncHistory.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(GraphProjectionVersion).filter(
            GraphProjectionVersion.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(AuditLog).filter(
            AuditLog.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(ReportAcl).filter(
            ReportAcl.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(ReviewDecision).filter(
            ReviewDecision.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(AssertionEvidence).filter(
            AssertionEvidence.assertion_id == self.assertion.id
        ).delete(synchronize_session=False)
        self.db.query(Assertion).filter(
            Assertion.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(EntityMention).filter(
            EntityMention.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(ReportEvent).filter(
            ReportEvent.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(Evidence).filter(
            Evidence.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(ReportChunk).filter(
            ReportChunk.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(Entity).filter(
            Entity.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(Predicate).filter(
            Predicate.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(ExtractionRun).filter(
            ExtractionRun.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.query(ReportVersion).filter(
            ReportVersion.report_id == self.report.id
        ).delete(synchronize_session=False)
        self.db.query(Report).filter(
            Report.space_id == self.space_id
        ).delete(synchronize_session=False)
        self.db.commit()
        self.db.close()

    def test_report_zip_export_preserves_extraction_outputs_and_review(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "report.txt"
            source.write_text("alpha beta", encoding="utf-8")
            self.version.source_uri = str(source)
            self.db.commit()
            task = ReportExportTask(
                space_id=self.space_id,
                graph_id="default",
                report_ids=[self.report.id],
                version_mode="current",
                export_format="zip",
                options={
                    "include_source": True,
                    "include_text": True,
                    "include_evidence": True,
                    "include_review": True,
                    "include_runs": True,
                },
            )
            self.db.add(task)
            self.db.commit()
            with patch(
                "app.report_graph.export_service.STORAGE_DIR",
                root / "storage",
            ), patch(
                "app.database.session_for_space",
                side_effect=lambda _space: SessionLocal(),
            ):
                run_report_export_task(task.id, self.space_id)
            self.db.expire_all()
            completed = self.db.get(ReportExportTask, task.id)
            self.assertEqual(
                completed.status,
                "completed",
                completed.error_message,
            )
            with zipfile.ZipFile(completed.file_path) as archive:
                names = set(archive.namelist())
                self.assertIn("manifest.json", names)
                self.assertIn("reports.jsonl", names)
                self.assertIn("entities.jsonl", names)
                self.assertIn("assertions.jsonl", names)
                self.assertIn("events.jsonl", names)
                self.assertIn("evidence.jsonl", names)
                self.assertTrue(any(name.startswith("source/") for name in names))
                self.assertTrue(any(name.startswith("text/") for name in names))
                entity_lines = archive.read("entities.jsonl").decode("utf-8").splitlines()
                self.assertEqual(len(entity_lines), 2)
                assertion_line = json.loads(
                    archive.read("assertions.jsonl").decode("utf-8").splitlines()[0]
                )
                self.assertEqual(assertion_line["predicate"], self.predicate.canonical_name)
                self.assertEqual(len(assertion_line["evidence_ids"]), 1)

    def test_report_export_deduplicates_shared_entities_and_evidence(self) -> None:
        payloads = [
            {
                "report": {"report_id": "report-1"},
                "version": {"report_version_id": "version-1"},
                "runs": [{"run_id": "run-1"}],
                "entities": [
                    {"entity_id": "entity-shared", "report_id": "report-1"},
                    {"entity_id": "entity-1", "report_id": "report-1"},
                ],
                "assertions": [{"assertion_id": "assertion-1"}],
                "events": [{"event_id": "event-1"}],
                "evidence": [{"evidence_id": "evidence-shared"}],
                "reviews": [{"review_id": "review-1"}],
                "warnings": [],
            },
            {
                "report": {"report_id": "report-2"},
                "version": {"report_version_id": "version-2"},
                "runs": [{"run_id": "run-1"}],
                "entities": [
                    {"entity_id": "entity-shared", "report_id": "report-2"},
                    {"entity_id": "entity-2", "report_id": "report-2"},
                ],
                "assertions": [{"assertion_id": "assertion-2"}],
                "events": [{"event_id": "event-2"}],
                "evidence": [{"evidence_id": "evidence-shared"}],
                "reviews": [{"review_id": "review-1"}],
                "warnings": [],
            },
        ]
        records = _records_for_export(
            payloads,
            {
                "include_runs": True,
                "include_evidence": True,
                "include_review": True,
            },
        )
        self.assertEqual(
            [item["entity_id"] for item in records["Entities"]],
            ["entity-shared", "entity-1", "entity-2"],
        )
        self.assertEqual(
            [item["evidence_id"] for item in records["Evidence"]],
            ["evidence-shared"],
        )
        self.assertEqual(
            [item["run_id"] for item in records["ExtractionRuns"]],
            ["run-1"],
        )
        self.assertEqual(
            [item["review_id"] for item in records["ReviewDecisions"]],
            ["review-1"],
        )
        json_payloads = _report_json_payloads(
            payloads,
            {
                "include_runs": True,
                "include_evidence": True,
                "include_review": True,
                "include_text": False,
            },
        )
        self.assertEqual(
            [
                item["entity_id"]
                for payload in json_payloads
                for item in payload["entities"]
            ],
            ["entity-shared", "entity-1", "entity-2"],
        )

    def test_selected_report_export_requires_version_ids(self) -> None:
        request = Request(
            {
                "type": "http",
                "method": "POST",
                "path": "/api/report-graph/exports",
                "headers": [],
                "query_string": b"",
                "server": ("test", 80),
                "client": ("test", 123),
                "scheme": "http",
            }
        )
        request.state.data_space_id = self.space_id
        request.state.data_graph_id = "default"
        with self.assertRaises(HTTPException) as error:
            create_report_export(
                ReportExportCreate(
                    report_ids=[self.report.id],
                    graph_id="default",
                    version_mode="selected",
                    version_ids=[],
                ),
                request,
                BackgroundTasks(),
                self.db,
            )
        self.assertEqual(error.exception.status_code, 400)
        self.assertIn("至少选择一个报文版本", error.exception.detail)

    def test_report_export_tasks_are_isolated_by_graph_library(self) -> None:
        task = ReportExportTask(
            space_id=self.space_id,
            graph_id="default",
            report_ids=[self.report.id],
            version_mode="current",
            export_format="zip",
        )
        self.db.add(task)
        self.db.commit()
        request = Request(
            {
                "type": "http",
                "method": "GET",
                "path": "/api/report-graph/exports",
                "headers": [],
                "query_string": b"",
                "server": ("test", 80),
                "client": ("test", 123),
                "scheme": "http",
            }
        )
        request.state.data_space_id = self.space_id
        request.state.data_graph_id = "another-graph"
        with self.assertRaises(HTTPException) as get_error:
            get_report_export(task.id, request, self.db)
        self.assertEqual(get_error.exception.status_code, 404)
        with self.assertRaises(HTTPException) as download_error:
            download_report_export(task.id, request, self.db)
        self.assertEqual(download_error.exception.status_code, 404)
        listed = list_report_exports(
            request,
            graph_id=None,
            status=None,
            page=1,
            page_size=20,
            db=self.db,
        )
        self.assertEqual(listed["total"], 0)
        with self.assertRaises(HTTPException) as list_error:
            list_report_exports(
                request,
                graph_id="default",
                status=None,
                page=1,
                page_size=20,
                db=self.db,
            )
        self.assertEqual(list_error.exception.status_code, 403)

    def test_projection_history_merges_sync_and_rebuild_in_time_order(self) -> None:
        rebuild = GraphProjectionVersion(
            space_id=self.space_id,
            graph_id="default",
            version=f"pv-{self.suffix}",
            storage_version=f"storage-{self.suffix}",
            status="ready",
            summary={"record_count": 3},
        )
        sync = GraphProjectionSyncHistory(
            space_id=self.space_id,
            graph_id="default",
            projection_version=f"pv-{self.suffix}",
            trigger="manual",
            status="completed",
            processed=2,
            succeeded=2,
        )
        self.db.add_all([rebuild, sync])
        self.db.commit()
        history = projection_history(
            self.db,
            space_id=self.space_id,
            graph_id="default",
        )
        self.assertEqual(history["total"], 2)
        self.assertEqual(
            {item["kind"] for item in history["items"]},
            {"sync", "rebuild"},
        )

    def test_auto_sync_batch_updates_existing_history_record(self) -> None:
        first = _sync_projection_now(
            self.db,
            space_id=self.space_id,
            graph_id="default",
            access_token="",
            trigger="extract",
            run_ids=("run-a", "run-b"),
            batch_key="same-batch",
        )
        second = _sync_projection_now(
            self.db,
            space_id=self.space_id,
            graph_id="default",
            access_token="",
            trigger="extract",
            run_ids=("run-a", "run-b"),
            batch_key="same-batch",
        )
        self.assertEqual(first.reason, "graph_projection_auth_required")
        self.assertEqual(second.reason, "graph_projection_auth_required")
        rows = list(
            self.db.scalars(
                select(GraphProjectionSyncHistory).where(
                    GraphProjectionSyncHistory.space_id == self.space_id,
                    GraphProjectionSyncHistory.batch_key == "same-batch",
                )
            ).all()
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].run_ids, ["run-a", "run-b"])


if __name__ == "__main__":
    unittest.main()
