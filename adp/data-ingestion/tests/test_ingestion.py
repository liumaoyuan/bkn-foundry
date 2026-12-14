# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import asyncio
import io
import unittest
from pathlib import Path
from time import time_ns
from unittest.mock import patch

from fastapi import BackgroundTasks, UploadFile
from sqlalchemy import func, select
from starlette.requests import Request

from app.database import SessionLocal, init_database
from app.ingestion_service import (
    content_fingerprint,
    create_ingestion_run,
    find_duplicate_ingestion_run,
    ingestion_dedupe_fingerprint,
)
from app.main import cancel_run, create_dataset, create_run
from app.record_storage import drop_dedicated_table, persist_shared_records
from app.models import Dataset, DatasetRecord, IngestionRun, PipelineTemplate
from app.pipeline import build_document_payload, run_pipeline
from app.seed import seed_database
from app.storage import storage


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class IngestionServiceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()
        storage.ensure_ready()
        db = SessionLocal()
        try:
            seed_database(db)
        finally:
            db.close()

    def test_csv_ingestion_is_idempotent(self) -> None:
        fixture = PROJECT_ROOT / "taiwan_marine_observations.csv"
        content = fixture.read_bytes()
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Ingestion test {suffix}",
                slug=f"ingestion-test-{suffix}",
                description="Automated ingestion test",
                data_type="tabular",
                target_table="ingestion_test",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)

            first = create_ingestion_run(
                db,
                filename=fixture.name,
                content=content,
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )
            run_pipeline(first.id, "default")
            db.expire_all()
            first = db.get(IngestionRun, first.id)
            self.assertIsNotNone(first)
            self.assertEqual(first.status, "success")
            self.assertGreater(first.inserted_count, 0)
            self.assertTrue(all(stage.started_at for stage in first.stages))
            self.assertEqual(
                [stage.status for stage in first.stages],
                ["success"] * len(first.stages),
            )
            first_inserted = first.inserted_count

            second = create_ingestion_run(
                db,
                filename=fixture.name,
                content=content,
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )
            run_pipeline(second.id, "default")
            db.expire_all()
            second = db.get(IngestionRun, second.id)
            self.assertIsNotNone(second)
            self.assertEqual(second.status, "success")
            self.assertEqual(second.inserted_count, 0)
            self.assertEqual(second.duplicate_count, first_inserted)
            total = db.scalar(
                select(func.count(DatasetRecord.id)).where(
                    DatasetRecord.dataset_id == dataset.id
                )
            )
            self.assertEqual(total, first_inserted)
            stored_record = db.scalar(
                select(DatasetRecord).where(DatasetRecord.dataset_id == dataset.id)
            )
            self.assertIsNotNone(stored_record)
            self.assertTrue(stored_record.source_object)
            self.assertEqual(stored_record.source_locator["kind"], "file")
            self.assertTrue(stored_record.source_locator["source_uri"])
            self.assertEqual(len(stored_record.stable_record_id), 32)
        finally:
            db.close()

    def test_same_file_is_rejected_before_a_second_run_is_created(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"File dedupe test {suffix}",
                slug=f"file-dedupe-test-{suffix}",
                description="",
                data_type="tabular",
                target_table="file_dedupe_test",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            request = Request(
                {
                    "type": "http",
                    "method": "POST",
                    "path": "/api/runs",
                    "headers": [],
                    "query_string": b"",
                    "scheme": "http",
                    "server": ("testserver", 80),
                    "client": ("testclient", 50000),
                }
            )
            request.state.data_space_id = "default"
            content = b"id,name\n1,alpha\n"
            first_tasks = BackgroundTasks()
            first = asyncio.run(
                create_run(
                    background_tasks=first_tasks,
                    request=request,
                    file=UploadFile(
                        filename="same.csv",
                        file=io.BytesIO(content),
                    ),
                    dataset_id=dataset.id,
                    template_code="tabular_standard",
                    source_id=None,
                    db=db,
                )
            )
            run_pipeline(first["id"], "default")
            duplicate = asyncio.run(
                create_run(
                    background_tasks=BackgroundTasks(),
                    request=request,
                    file=UploadFile(
                        filename="renamed.csv",
                        file=io.BytesIO(content),
                    ),
                    dataset_id=dataset.id,
                    template_code="tabular_standard",
                    source_id=None,
                    db=db,
                )
            )
            self.assertTrue(duplicate["duplicate"])
            self.assertEqual(duplicate["id"], first["id"])
            self.assertEqual(
                db.scalar(
                    select(func.count(IngestionRun.id)).where(
                        IngestionRun.dataset_id == dataset.id
                    )
                ),
                1,
            )
            matched = find_duplicate_ingestion_run(
                db,
                dataset_id=dataset.id,
                fingerprint=content_fingerprint(content),
            )
            self.assertIsNotNone(matched)
            self.assertEqual(matched.id, first["id"])
        finally:
            db.close()

    def test_changing_header_plan_creates_a_new_ingestion_identity(self) -> None:
        content = b"title\nid,value\n1,alpha\n"
        automatic = {"header_mode": "auto", "header_row": 2}
        manual = {"header_mode": "manual", "header_row": 1}

        self.assertNotEqual(
            ingestion_dedupe_fingerprint(content, parse_plans=automatic),
            ingestion_dedupe_fingerprint(content, parse_plans=manual),
        )

    def test_cancelled_queued_run_is_not_executed(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Cancelled run {suffix}",
                slug=f"cancelled-run-{suffix}",
                data_type="tabular",
                target_table="cancelled_run",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            run = create_ingestion_run(
                db,
                filename="cancel.csv",
                content=b"id,value\n1,alpha\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )
            run.cancel_requested = True
            db.commit()

            run_pipeline(run.id, "default")
            db.expire_all()
            stored = db.get(IngestionRun, run.id)
            self.assertIsNotNone(stored)
            self.assertEqual(stored.status, "cancelled")
            self.assertEqual(
                db.scalar(
                    select(func.count(DatasetRecord.id)).where(
                        DatasetRecord.dataset_id == dataset.id
                    )
                ),
                0,
            )
        finally:
            db.close()

    def test_cancel_endpoint_marks_queued_run_cancelled(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Cancel endpoint {suffix}",
                slug=f"cancel-endpoint-{suffix}",
                data_type="tabular",
                target_table="cancel_endpoint",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            run = create_ingestion_run(
                db,
                filename="queued.csv",
                content=b"id,value\n1,queued\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )

            result = cancel_run(run.id, db)

            self.assertEqual(result["status"], "cancelled")
            self.assertTrue(result["cancel_requested"])
            db.refresh(run)
            self.assertEqual(run.status, "cancelled")
            self.assertTrue(run.cancel_requested)
        finally:
            db.close()

    def test_cancellation_requested_during_pipeline_stops_before_persist(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Running cancel {suffix}",
                slug=f"running-cancel-{suffix}",
                data_type="tabular",
                target_table="running_cancel",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            run = create_ingestion_run(
                db,
                filename="running.csv",
                content=b"id,value\n1,running\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )

            def cancel_during_extract(*_args, **_kwargs):
                other = SessionLocal()
                try:
                    current = other.get(IngestionRun, run.id)
                    current.cancel_requested = True
                    other.commit()
                finally:
                    other.close()
                return [], {"extraction_status": "success"}, ""

            with patch("app.pipeline.extract_rows", side_effect=cancel_during_extract):
                run_pipeline(run.id, "default")

            db.expire_all()
            stored = db.get(IngestionRun, run.id)
            self.assertEqual(stored.status, "cancelled")
            self.assertEqual(
                db.scalar(
                    select(func.count(DatasetRecord.id)).where(
                        DatasetRecord.dataset_id == dataset.id
                    )
                ),
                0,
            )
        finally:
            db.close()

    def test_new_dataset_always_creates_a_dedicated_table(self) -> None:
        db = SessionLocal()
        suffix = str(time_ns())
        dataset = None
        try:
            dataset = create_dataset(
                name=f"Dedicated dataset {suffix}",
                description="",
                data_type="tabular",
                storage_mode="shared",
                upsert_keys="id",
                db=db,
            )
            self.assertEqual(dataset.storage_mode, "dedicated")
            self.assertTrue(dataset.physical_table.startswith("di_records_"))
        finally:
            if dataset is not None:
                drop_dedicated_table(db.get_bind(), dataset.physical_table)
                db.delete(dataset)
                db.commit()
            db.close()

    def test_user_pipeline_is_executed_and_updates_its_stages(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"User pipeline test {suffix}",
                slug=f"user-pipeline-test-{suffix}",
                description="Automated user pipeline test",
                data_type="tabular",
                target_table="user_pipeline_test",
            )
            pipeline = PipelineTemplate(
                code=f"user-test-{suffix}",
                name="Test user pipeline",
                description="",
                supported_types=["csv"],
                steps=[
                    {
                        "key": "step-1",
                        "name": "Audit tool",
                        "kind": "mcp_tool",
                        "tool_name": "audit_tool",
                        "parameters": {"file_path": "${inputs.file_path}"},
                    }
                ],
            )
            db.add_all([dataset, pipeline])
            db.commit()
            db.refresh(dataset)
            run = create_ingestion_run(
                db,
                filename="pipeline.csv",
                content=b"name,value\nalpha,1\n",
                dataset_id=dataset.id,
                template_code=pipeline.code,
            )

            def execute(_code, _pipeline, *, on_step_start, on_step_result, **_kwargs):
                step = pipeline.steps[0]
                on_step_start(step, {"file_path": "/tmp/pipeline.csv"}, 1)
                result = {
                    "step": 1,
                    "key": "step-1",
                    "tool_name": "audit_tool",
                    "arguments": {"file_path": "/tmp/pipeline.csv"},
                    "result": {"status": "ok"},
                }
                on_step_result(result, 1)
                return [result]

            with patch("app.mcp_server._execute_user_pipeline", side_effect=execute):
                run_pipeline(run.id, "default")
            db.expire_all()
            stored_run = db.get(IngestionRun, run.id)
            self.assertIsNotNone(stored_run)
            self.assertEqual(stored_run.status, "success")
            self.assertEqual([stage.status for stage in stored_run.stages], ["success"])
        finally:
            db.close()

    def test_document_payload_keeps_recognized_text_and_metadata(self) -> None:
        payload = build_document_payload(
            filename="manual.docx",
            file_type="document",
            media_type=(
                "application/vnd.openxmlformats-officedocument."
                "wordprocessingml.document"
            ),
            size=4096,
            metadata={"paragraphs": 2},
            recognized_text="设备编号 EQ-1001\n设备位于一号站点。",
            artifact_path="artifacts/run-1/extracted.txt",
        )
        self.assertEqual(
            payload["recognized_text"],
            "设备编号 EQ-1001\n设备位于一号站点。",
        )
        self.assertEqual(
            payload["text_length"],
            len("设备编号 EQ-1001\n设备位于一号站点。"),
        )
        self.assertFalse(payload["text_truncated"])
        self.assertEqual(payload["metadata"], {"paragraphs": 2})
        self.assertEqual(
            payload["artifact_path"],
            "artifacts/run-1/extracted.txt",
        )

    def test_appending_a_row_does_not_duplicate_existing_rows(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Append dedupe test {suffix}",
                slug=f"append-dedupe-test-{suffix}",
                description="",
                data_type="tabular",
                target_table="append_dedupe_test",
                storage_mode="shared",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            first = create_ingestion_run(
                db,
                filename="first.csv",
                content=b"id,name\n1,alpha\n2,beta\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )
            run_pipeline(first.id, "default")
            second = create_ingestion_run(
                db,
                filename="second.csv",
                content=b"id,name\n1,alpha\n2,beta\n3,gamma\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )
            run_pipeline(second.id, "default")
            db.expire_all()
            second = db.get(IngestionRun, second.id)
            self.assertIsNotNone(second)
            self.assertEqual(second.inserted_count, 1)
            self.assertEqual(second.duplicate_count, 2)
            total = db.scalar(
                select(func.count(DatasetRecord.id)).where(
                    DatasetRecord.dataset_id == dataset.id
                )
            )
            self.assertEqual(total, 3)
        finally:
            db.close()

    def test_dataset_versions_activate_only_for_changed_content(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Versioned dataset {suffix}",
                slug=f"versioned-dataset-{suffix}",
                description="",
                data_type="tabular",
                target_table="versioned_dataset",
                storage_mode="shared",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            first = create_ingestion_run(
                db,
                filename="same-name.csv",
                content=b"id,name\n1,alpha\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
                resource_key="equipment-dataset",
                member_key="equipment-table",
            )
            run_pipeline(first.id, "default")
            second = create_ingestion_run(
                db,
                filename="same-name.csv",
                content=b"id,name\n1,alpha\n2,beta\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
                resource_key="equipment-dataset",
                member_key="equipment-table",
            )
            run_pipeline(second.id, "default")
            db.expire_all()
            dataset = db.get(Dataset, dataset.id)
            first = db.get(IngestionRun, first.id)
            second = db.get(IngestionRun, second.id)
            self.assertEqual(first.version_number, 1)
            self.assertFalse(first.is_current)
            self.assertEqual(second.version_number, 2)
            self.assertTrue(second.is_current)
            self.assertEqual(dataset.current_run_id, second.id)
            self.assertEqual(
                db.scalar(
                    select(func.count(IngestionRun.id)).where(
                        IngestionRun.dataset_id == dataset.id,
                        IngestionRun.version_number > 0,
                    )
                ),
                2,
            )
        finally:
            db.close()

    def test_same_content_from_different_filename_and_source_is_duplicate(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Cross-name duplicate {suffix}",
                slug=f"cross-name-duplicate-{suffix}",
                description="",
                data_type="tabular",
                target_table="cross_name_duplicate",
                storage_mode="shared",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            content = b"id,name\n1,alpha\n"
            first = create_ingestion_run(
                db,
                filename="first-name.csv",
                content=content,
                dataset_id=dataset.id,
                template_code="tabular_standard",
                source_object="source-a",
            )
            run_pipeline(first.id, "default")
            duplicate = find_duplicate_ingestion_run(
                db,
                dataset_id=dataset.id,
                fingerprint=content_fingerprint(content),
                source_object="source-b",
            )
            self.assertIsNotNone(duplicate)
            self.assertEqual(duplicate.id, first.id)
        finally:
            db.close()

    def test_different_filenames_in_same_dataset_are_independent_v1_files(
        self,
    ) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Independent file versions {suffix}",
                slug=f"independent-file-versions-{suffix}",
                description="",
                data_type="tabular",
                target_table="independent_file_versions",
                storage_mode="shared",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            first = create_ingestion_run(
                db,
                filename="equipment-a.csv",
                content=b"id,name\n1,alpha\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )
            run_pipeline(first.id, "default")
            second = create_ingestion_run(
                db,
                filename="equipment-b.csv",
                content=b"id,name\n2,beta\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )
            run_pipeline(second.id, "default")
            db.expire_all()
            first = db.get(IngestionRun, first.id)
            second = db.get(IngestionRun, second.id)
            self.assertEqual(first.version_number, 1)
            self.assertTrue(first.is_current)
            self.assertEqual(second.version_number, 1)
            self.assertTrue(second.is_current)
            self.assertNotEqual(first.resource_key, second.resource_key)
        finally:
            db.close()

    def test_same_filename_in_different_resource_groups_are_independent(
        self,
    ) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Independent image groups {suffix}",
                slug=f"independent-image-groups-{suffix}",
                description="",
                data_type="tabular",
                target_table="independent_image_groups",
                storage_mode="shared",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            first = create_ingestion_run(
                db,
                filename="view-1.csv",
                content=b"id,name\n1,group-a\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
                resource_key="equipment-group-a",
                member_key="view-1",
            )
            run_pipeline(first.id, "default")
            second = create_ingestion_run(
                db,
                filename="view-1.csv",
                content=b"id,name\n1,group-b\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
                resource_key="equipment-group-b",
                member_key="view-1",
            )
            run_pipeline(second.id, "default")
            db.expire_all()
            first = db.get(IngestionRun, first.id)
            second = db.get(IngestionRun, second.id)
            self.assertEqual(first.version_number, 1)
            self.assertTrue(first.is_current)
            self.assertEqual(second.version_number, 1)
            self.assertTrue(second.is_current)
            self.assertNotEqual(first.resource_key, second.resource_key)
        finally:
            db.close()

    def test_duplicate_rows_inside_one_file_are_skipped_atomically(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Batch dedupe test {suffix}",
                slug=f"batch-dedupe-test-{suffix}",
                description="",
                data_type="tabular",
                target_table="batch_dedupe_test",
                storage_mode="shared",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            run = create_ingestion_run(
                db,
                filename="duplicates.csv",
                content=b"id,name\n1,alpha\n1,alpha\n2,beta\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )
            run_pipeline(run.id, "default")
            db.expire_all()
            run = db.get(IngestionRun, run.id)
            self.assertIsNotNone(run)
            self.assertEqual(run.status, "success")
            self.assertEqual(run.inserted_count, 2)
            self.assertEqual(run.duplicate_count, 1)
        finally:
            db.close()

    def test_large_tabular_ingestion_persists_in_configured_batches(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Large batch test {suffix}",
                slug=f"large-batch-test-{suffix}",
                data_type="tabular",
                target_table="large_batch_test",
                storage_mode="shared",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            run = create_ingestion_run(
                db,
                filename="large.csv",
                content=(b"id,name\n1,alpha\n2,beta\n3,gamma\n2,beta\n4,delta\n"),
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )
            with (
                patch("app.pipeline.INGESTION_INSERT_BATCH_SIZE", 2),
                patch(
                    "app.pipeline.persist_shared_records",
                    wraps=persist_shared_records,
                ) as persist,
            ):
                run_pipeline(run.id, "default")

            db.expire_all()
            run = db.get(IngestionRun, run.id)
            self.assertIsNotNone(run)
            self.assertEqual(run.status, "success")
            self.assertEqual(run.inserted_count, 4)
            self.assertEqual(run.duplicate_count, 1)
            self.assertEqual(run.fetched_count, 5)
            self.assertEqual(persist.call_count, 3)
            persist_stage = next(
                stage for stage in run.stages if stage.stage_key == "persist"
            )
            self.assertEqual(persist_stage.summary["batch_size"], 2)
            self.assertEqual(persist_stage.summary["processed"], 5)
        finally:
            db.close()

    def test_partially_committed_batches_are_recovered_by_retry(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Batch recovery test {suffix}",
                slug=f"batch-recovery-test-{suffix}",
                data_type="tabular",
                target_table="batch_recovery_test",
                storage_mode="shared",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            content = b"id,name\n1,alpha\n2,beta\n3,gamma\n4,delta\n5,epsilon\n"
            first = create_ingestion_run(
                db,
                filename="recover.csv",
                content=content,
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )
            calls = 0

            def flaky_persist(*args, **kwargs):
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise RuntimeError("simulated database interruption")
                return persist_shared_records(*args, **kwargs)

            with (
                patch("app.pipeline.INGESTION_INSERT_BATCH_SIZE", 2),
                patch(
                    "app.pipeline.persist_shared_records",
                    side_effect=flaky_persist,
                ),
            ):
                run_pipeline(first.id, "default")

            db.expire_all()
            first = db.get(IngestionRun, first.id)
            self.assertEqual(first.status, "failed")
            self.assertIn("已提交 2 条记录", first.error_message)
            persist_stage = next(
                stage for stage in first.stages if stage.stage_key == "persist"
            )
            self.assertEqual(persist_stage.summary["committed_records"], 2)
            committed = db.scalar(
                select(func.count(DatasetRecord.id)).where(
                    DatasetRecord.dataset_id == dataset.id
                )
            )
            self.assertEqual(committed, 2)

            retry = create_ingestion_run(
                db,
                filename="recover.csv",
                content=content,
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )
            with patch("app.pipeline.INGESTION_INSERT_BATCH_SIZE", 2):
                run_pipeline(retry.id, "default")

            db.expire_all()
            retry = db.get(IngestionRun, retry.id)
            self.assertEqual(retry.status, "success")
            total = db.scalar(
                select(func.count(DatasetRecord.id)).where(
                    DatasetRecord.dataset_id == dataset.id
                )
            )
            self.assertEqual(total, 5)
        finally:
            db.close()

    def test_configured_business_key_updates_existing_shared_record(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Upsert test {suffix}",
                slug=f"upsert-test-{suffix}",
                description="",
                data_type="tabular",
                target_table="upsert_test",
                storage_mode="shared",
                upsert_keys=["id"],
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            first = create_ingestion_run(
                db,
                filename="first.csv",
                content=b"id,name,value\n1,alpha,10\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )
            run_pipeline(first.id, "default")
            second = create_ingestion_run(
                db,
                filename="second.csv",
                content=b"id,name,value\n1,alpha-updated,20\n",
                dataset_id=dataset.id,
                template_code="tabular_standard",
            )
            run_pipeline(second.id, "default")
            db.expire_all()
            second = db.get(IngestionRun, second.id)
            self.assertIsNotNone(second)
            self.assertEqual(second.inserted_count, 0)
            self.assertEqual(second.updated_count, 1)
            self.assertEqual(second.duplicate_count, 0)
            records = db.scalars(
                select(DatasetRecord).where(DatasetRecord.dataset_id == dataset.id)
            ).all()
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0].payload["name"], "alpha-updated")
            self.assertTrue(records[0].record_key)
        finally:
            db.close()

    def test_failed_media_validation_does_not_persist_a_record(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Invalid media test {suffix}",
                slug=f"invalid-media-test-{suffix}",
                description="",
                data_type="media",
                target_table="invalid_media_test",
                storage_mode="shared",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            valid_inspection = {
                "file_type": "video",
                "media_type": "video/mp4",
                "preview_type": "media",
                "metadata": {
                    "validation_status": "valid",
                    "decode_status": "success",
                    "warnings": [],
                },
                "warnings": [],
            }
            run = create_ingestion_run(
                db,
                filename="disguised.mp4",
                content=b"not-a-video",
                dataset_id=dataset.id,
                template_code="media_standard",
                inspection_override=valid_inspection,
            )
            failed_inspection = {
                **valid_inspection,
                "metadata": {
                    "validation_status": "failed",
                    "decode_status": "failed",
                    "warnings": ["视频流无法解码"],
                },
                "warnings": ["视频流无法解码"],
            }

            with patch(
                "app.pipeline.inspect_file",
                return_value=failed_inspection,
            ):
                run_pipeline(run.id, "default")

            db.expire_all()
            stored_run = db.get(IngestionRun, run.id)
            self.assertIsNotNone(stored_run)
            self.assertEqual(stored_run.status, "failed")
            self.assertIn("媒体文件校验失败", stored_run.error_message)
            self.assertEqual(stored_run.inserted_count, 0)
            self.assertEqual(
                db.scalar(
                    select(func.count(DatasetRecord.id)).where(
                        DatasetRecord.dataset_id == dataset.id
                    )
                ),
                0,
            )
        finally:
            db.close()
