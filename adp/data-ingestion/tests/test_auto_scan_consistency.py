# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import sqlite3
import tempfile
import unittest
import asyncio
import hashlib
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from fastapi import BackgroundTasks, FastAPI
from sqlalchemy import inspect, select
from starlette.requests import Request
from starlette.testclient import TestClient

from app.auto_scan import AutoScanScheduler
from app.auto_scan_api import (
    delete_job,
    router as auto_scan_router,
    run_job_now as run_scan_job_now,
)
from app.publication_context import (
    PublicationContext,
    clear_publication_contexts,
    remember_publication_context,
)
from app.database import SessionLocal, get_db, init_database
from app.dataset_table_service import tables_for_dataset
from app.models import (
    AutoScanEvent,
    AutoScanJob,
    AutoScanRun,
    DataSource,
    Dataset,
    DatasetRecord,
    DatasetRecordSnapshot,
    DatasetTable,
    IngestionRun,
    utc_now,
)
from app.record_storage import (
    count_dedicated_records,
    drop_dedicated_table,
    sample_dedicated_records,
)
from app.seed import seed_database


class AutoScanSnapshotConsistencyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()
        db = SessionLocal()
        try:
            seed_database(db)
        finally:
            db.close()

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.db = SessionLocal()
        self.suffix = uuid4().hex[:8]
        self.dataset = Dataset(
            name=f"Snapshot target {self.suffix}",
            slug=f"snapshot-target-{self.suffix}",
            data_type="tabular",
            target_table=f"snapshot_{self.suffix}",
        )
        self.db.add(self.dataset)
        self.db.flush()

    def tearDown(self) -> None:
        tables = tables_for_dataset(
            self.db,
            self.dataset.id,
            create_default=False,
        )
        for table in tables:
            drop_dedicated_table(
                self.db.connection(),
                table.physical_table,
            )
        self.db.query(DatasetTable).filter(
            DatasetTable.dataset_id == self.dataset.id
        ).delete(synchronize_session=False)
        self.db.query(DatasetRecord).filter(
            DatasetRecord.dataset_id == self.dataset.id
        ).delete(synchronize_session=False)
        self.db.query(AutoScanJob).filter(
            AutoScanJob.dataset_id == self.dataset.id
        ).delete(synchronize_session=False)
        self.db.query(DataSource).filter(
            DataSource.name.like(f"%{self.suffix}%")
        ).delete(synchronize_session=False)
        self.db.query(Dataset).filter(Dataset.id == self.dataset.id).delete(
            synchronize_session=False
        )
        self.db.commit()
        self.db.close()
        self.temporary.cleanup()

    def _records(self) -> list[DatasetRecord]:
        self.db.expire_all()
        records = list(
            self.db.query(DatasetRecord)
            .filter(DatasetRecord.dataset_id == self.dataset.id)
            .order_by(DatasetRecord.created_at, DatasetRecord.id)
            .all()
        )
        for table in tables_for_dataset(
            self.db,
            self.dataset.id,
            create_default=False,
        ):
            if not table.physical_table or not inspect(
                self.db.get_bind()
            ).has_table(table.physical_table):
                continue
            for item in sample_dedicated_records(
                self.db.get_bind(),
                table.physical_table,
                limit=1000,
            ):
                records.append(
                    SimpleNamespace(
                        id=item["id"],
                        dataset_id=self.dataset.id,
                        run_id=item["run_id"],
                        fingerprint=item["fingerprint"],
                        record_key=item["record_key"],
                        payload=item["payload"],
                        source_object=item["source_object"],
                    )
                )
        return records

    def test_local_file_changes_replace_old_snapshot_and_deleted_file_is_pruned(
        self,
    ) -> None:
        root = Path(self.temporary.name)
        source_file = root / "items.csv"
        source_file.write_text("id,value\n1,old\n2,keep\n", encoding="utf-8")
        source = DataSource(
            name=f"Local snapshot {self.suffix}",
            source_type="local_dir",
            config={"path": str(root)},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Local job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="local",
            path=str(root),
            file_pattern="*",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
            scheduler._scan_local(self.db, job, source, "default")
            first = self._records()
            self.assertEqual(len(first), 2)

            source_file.write_text(
                "id,value\n1,updated\n3,new\n",
                encoding="utf-8",
            )
            scheduler._scan_local(self.db, job, source, "default")
            second = self._records()
            self.assertEqual(len(second), 2)
            self.assertEqual(
                {row.payload["value"] for row in second},
                {"updated", "new"},
            )

            source_file.unlink()
            scheduler._scan_local(self.db, job, source, "default")
            scheduler._scan_local(self.db, job, source, "default")
            self.db.commit()

        self.assertEqual(self._records(), [])
        self.assertEqual(self.dataset.record_count, 0)

    def test_later_success_does_not_clear_an_earlier_file_failure(self) -> None:
        root = Path(self.temporary.name)
        broken = root / "broken.csv"
        valid = root / "valid.csv"
        broken.write_text("id\n1\n", encoding="utf-8")
        valid.write_text("id,required\n2,ok\n", encoding="utf-8")
        self.dataset.upsert_keys = ["required"]
        source = DataSource(
            name=f"Partial failure source {self.suffix}",
            source_type="local_dir",
            config={"path": str(root)},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Partial failure job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="local",
            path=str(root),
            file_pattern="*",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with (
            patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]),
            patch.object(Path, "glob", return_value=iter([broken, valid])),
        ):
            scheduler._scan_local(self.db, job, source, "default")

        self.assertIn("业务主键", job.last_error)
        self.assertEqual(
            {row.payload["required"] for row in self._records()},
            {"ok"},
        )

    def test_stale_running_duplicate_is_recovered(self) -> None:
        root = Path(self.temporary.name)
        file_path = root / "stale.csv"
        file_path.write_text("id,value\n1,ok\n", encoding="utf-8")
        source = DataSource(
            name=f"Stale duplicate source {self.suffix}",
            source_type="local_dir",
            config={"path": str(root)},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Stale duplicate job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="tabular_standard",
            scan_type="local",
            path=str(root),
            file_pattern="*.csv",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
            scheduler._scan_local(self.db, job, source, "default")
            first_run = self.db.scalar(
                select(IngestionRun)
                .where(IngestionRun.dataset_id == self.dataset.id)
                .order_by(IngestionRun.created_at.desc())
            )
            self.assertIsNotNone(first_run)
            assert first_run is not None
            first_run.status = "running"
            first_run.started_at = utc_now() - timedelta(minutes=30)
            first_run.finished_at = None
            self.db.commit()

            second_job = AutoScanJob(
                name=f"Stale duplicate repair job {self.suffix}",
                source_id=source.id,
                dataset_id=self.dataset.id,
                template_code="tabular_standard",
                scan_type="local",
                path=str(root),
                file_pattern="*.csv",
                enabled=True,
            )
            self.db.add(second_job)
            self.db.commit()
            scheduler._scan_local(self.db, second_job, source, "default")

        self.db.refresh(first_run)
        self.assertEqual(first_run.status, "failed")
        self.assertGreaterEqual(second_job.processed_count, 1)

    def test_manual_folder_ingestion_drains_all_files(self) -> None:
        root = Path(self.temporary.name)
        for index in range(5):
            (root / f"item-{index}.csv").write_text(
                f"id,value\n{index},{index}\n",
                encoding="utf-8",
            )
        source = DataSource(
            name=f"Folder all files {self.suffix}",
            source_type="local_dir",
            config={"path": str(root)},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Folder all files job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="local",
            path=str(root),
            file_pattern="*.csv",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with (
            patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]),
            patch("app.auto_scan.AUTO_SCAN_MAX_FILES_PER_RUN", 2),
        ):
            asyncio.run(
                scheduler.run_job_now(
                    job.id,
                    "default",
                    drain=True,
                )
            )

        self.db.expire_all()
        job = self.db.get(AutoScanJob, job.id)
        tables = tables_for_dataset(
            self.db,
            self.dataset.id,
            create_default=False,
        )
        self.assertEqual(len(tables), 1)
        self.assertEqual(
            sum(int(table.record_count or 0) for table in tables),
            5,
        )
        self.assertEqual(
            (job.scan_state or {}).get("queue"),
            {
                "discovered": 5,
                "processed": 5,
                "failed": 0,
                "remaining": 0,
            },
        )

    def test_auto_scan_reuses_unified_pipeline_tables(self) -> None:
        root = Path(self.temporary.name)
        (root / "orders-1.csv").write_text("id,name\n1,Alpha\n", encoding="utf-8")
        (root / "orders-2.csv").write_text("id,name\n2,Beta\n", encoding="utf-8")
        (root / "notes-1.txt").write_text("first document", encoding="utf-8")
        (root / "notes-2.txt").write_text("second document", encoding="utf-8")
        self.dataset.data_type = "mixed"
        self.db.commit()
        source = DataSource(
            name=f"Unified tables source {self.suffix}",
            source_type="local_dir",
            config={"path": str(root)},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Unified tables job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="local",
            path=str(root),
            file_pattern="*",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
            scheduler._scan_local(self.db, job, source, "default")

        self.db.expire_all()
        tables = tables_for_dataset(
            self.db,
            self.dataset.id,
            create_default=False,
        )
        self.assertEqual(len(tables), 2)
        by_type = {table.table_type: table for table in tables}
        self.assertEqual(by_type["tabular"].record_count, 2)
        self.assertEqual(by_type["document"].record_count, 2)

    def test_auto_scan_batch_writes_one_final_table_snapshot(self) -> None:
        root = Path(self.temporary.name)
        for index in range(5):
            (root / f"item-{index}.csv").write_text(
                f"id,name\n{index},item-{index}\n",
                encoding="utf-8",
            )
        source = DataSource(
            name=f"Batch snapshot source {self.suffix}",
            source_type="local_dir",
            config={"path": str(root)},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Batch snapshot job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="tabular_standard",
            scan_type="local",
            path=str(root),
            file_pattern="*.csv",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
            asyncio.run(
                scheduler.run_job_now(
                    job.id,
                    "default",
                    drain=True,
                )
            )

        self.db.expire_all()
        table = next(
            table
            for table in tables_for_dataset(
                self.db,
                self.dataset.id,
                create_default=False,
            )
            if table.table_type == "tabular"
        )
        snapshots = list(
            self.db.scalars(
                select(DatasetRecordSnapshot).where(
                    DatasetRecordSnapshot.table_id == table.id
                )
            ).all()
        )
        self.assertEqual(len(snapshots), 5)
        self.assertTrue(
            all(snapshot.run_id == table.current_run_id for snapshot in snapshots)
        )
        self.assertEqual(table.record_count, 5)

    def test_auto_scan_batch_publishes_each_table_once(self) -> None:
        root = Path(self.temporary.name)
        for index in range(3):
            (root / f"item-{index}.csv").write_text(
                f"id,name\n{index},item-{index}\n",
                encoding="utf-8",
            )
        source = DataSource(
            name=f"Batch publish source {self.suffix}",
            source_type="local_dir",
            config={"path": str(root)},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Batch publish job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="tabular_standard",
            scan_type="local",
            path=str(root),
            file_pattern="*.csv",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()
        response = SimpleNamespace(status_code=200, text='{"status":"ready"}')
        response.json = lambda: {"status": "ready"}

        clear_publication_contexts()
        remember_publication_context(
            "default",
            PublicationContext(access_token="test-token"),
        )
        try:
            with (
                patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]),
                patch("app.auto_publish.httpx.post", return_value=response) as post,
            ):
                asyncio.run(
                    scheduler.run_job_now(
                        job.id,
                        "default",
                        drain=True,
                    )
                )
        finally:
            clear_publication_contexts()

        self.assertEqual(post.call_count, 1)
        table = next(
            table
            for table in tables_for_dataset(
                self.db,
                self.dataset.id,
                create_default=False,
            )
            if table.table_type == "tabular"
        )
        self.assertIn(
            f"/api/datasets/{self.dataset.id}/tables/{table.id}/publish",
            post.call_args.args[0],
        )

    def test_auto_scan_rediscovers_structured_record_path_per_format(self) -> None:
        root = Path(self.temporary.name)
        (root / "records.json").write_text(
            '[{"record_id":"J-1","vessel_name":"Alpha"}]',
            encoding="utf-8",
        )
        (root / "records.xml").write_text(
            "<observations><record>"
            "<record_id>X-1</record_id>"
            "<vessel_name>Beta</vessel_name>"
            "</record></observations>",
            encoding="utf-8",
        )
        self.dataset.data_type = "tabular"
        source = DataSource(
            name=f"Structured formats source {self.suffix}",
            source_type="local_dir",
            config={"path": str(root)},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Structured formats job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="local",
            path=str(root),
            file_pattern="*",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
            scheduler._scan_local(self.db, job, source, "default")

        self.db.expire_all()
        job = self.db.get(AutoScanJob, job.id)
        assert job is not None
        self.assertEqual(job.last_error, "")
        runs = list(
            self.db.scalars(
                select(IngestionRun).where(
                    IngestionRun.dataset_id == self.dataset.id
                )
            ).all()
        )
        self.assertEqual(len(runs), 2)
        self.assertTrue(all(run.status == "success" for run in runs))
        tables = tables_for_dataset(
            self.db,
            self.dataset.id,
            create_default=False,
        )
        self.assertEqual(len(tables), 1)
        self.assertEqual(tables[0].record_count, 2)

    def test_report_graph_auto_scan_uses_specialized_storage(self) -> None:
        root = Path(self.temporary.name)
        (root / "report.txt").write_text(
            "2026年12月26日09时30分，台湾海军“成功舰”"
            "从高雄港出发，向西南海域航行。",
            encoding="utf-8",
        )
        self.dataset.data_type = "document"
        self.db.add(
            DatasetTable(
                dataset_id=self.dataset.id,
                display_name="report-default",
                slug=f"report-default-{self.suffix}",
                table_type="document",
                is_default=True,
                physical_table="",
            )
        )
        self.db.flush()
        source = DataSource(
            name=f"Report auto scan source {self.suffix}",
            source_type="local_dir",
            config={"path": str(root)},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Report auto scan job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="report_graph_standard",
            scan_type="local",
            path=str(root),
            file_pattern="*",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
            scheduler._scan_local(self.db, job, source, "default")
            self.db.expire_all()
            run = self.db.scalar(
                select(IngestionRun).where(
                    IngestionRun.dataset_id == self.dataset.id
                )
            )
            assert run is not None
            self.assertEqual(run.status, "success")
            self.assertEqual(run.template_code, "report_graph_standard")
            self.assertEqual(self.dataset.record_count, run.inserted_count)
            self.assertGreater(self.dataset.record_count, 0)
            tables = tables_for_dataset(
                self.db,
                self.dataset.id,
                create_default=False,
            )
            self.assertEqual(len(tables), 1)
            self.assertTrue(tables[0].is_default)
            self.assertEqual(tables[0].record_count, 0)

            scheduler._scan_local(self.db, job, source, "default")
            self.db.expire_all()
            refreshed = self.db.get(Dataset, self.dataset.id)
            assert refreshed is not None
            self.assertEqual(refreshed.record_count, run.inserted_count)

    def test_manual_scan_returns_queued_without_waiting_for_completion(self) -> None:
        source = DataSource(
            name=f"Async scan source {self.suffix}",
            source_type="local_dir",
            config={"path": self.temporary.name},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Async scan job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="local",
            path=self.temporary.name,
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        request = Request(
            {
                "type": "http",
                "method": "POST",
                "path": f"/api/auto-scan/jobs/{job.id}/run",
                "headers": [],
                "query_string": b"",
                "scheme": "http",
                "server": ("testserver", 80),
                "client": ("testclient", 50000),
            }
        )
        request.state.data_space_id = "default"
        background_tasks = BackgroundTasks()

        result = asyncio.run(
            run_scan_job_now(
                job_id=job.id,
                request=request,
                background_tasks=background_tasks,
                drain=False,
                wait=False,
                _space_db=self.db,
            )
        )

        self.db.refresh(job)
        self.assertEqual(result["status"], "queued")
        self.assertEqual(job.status, "queued")
        self.assertEqual(len(background_tasks.tasks), 1)

    def test_claimed_job_cannot_start_concurrently(self) -> None:
        source = DataSource(
            name=f"Concurrent guard source {self.suffix}",
            source_type="local_dir",
            config={"path": self.temporary.name},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Concurrent guard job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="local",
            path=self.temporary.name,
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        self.assertEqual(scheduler._claim_due_jobs("default"), [job.id])
        job.status = "queued"
        self.db.commit()
        with self.assertRaises(RuntimeError):
            asyncio.run(scheduler.run_job_now(job.id, "default"))
        self.assertEqual(scheduler._claim_due_jobs("default"), [])
        scheduler._release_job(job.id)

    def test_api_pages_keep_all_seen_digests_across_cursor_progress(self) -> None:
        source = DataSource(
            name=f"API cursor source {self.suffix}",
            source_type="api",
            config={
                "url": "http://api.test/items",
                "pagination_type": "page",
                "page_size": 1,
            },
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"API cursor job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="tabular_standard",
            scan_type="api",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        first_content = b"id,value\n1,first\n"
        second_content = b"id,value\n2,second\n"
        pages = [
            {
                "filename": "api_page_1.csv",
                "content": first_content,
                "row_count": 1,
                "page_number": 1,
                "continuation_page": 2,
                "continuation_url": "http://api.test/items",
                "metadata": {
                    "schema_digest": "schema-v1",
                    "page_digest": "page-1",
                },
                "has_more": False,
                "completed": False,
            },
            {
                "filename": "api_page_2.csv",
                "content": second_content,
                "row_count": 1,
                "page_number": 2,
                "continuation_page": 3,
                "continuation_url": "http://api.test/items",
                "metadata": {
                    "schema_digest": "schema-v1",
                    "page_digest": "page-2",
                },
                "has_more": False,
                "completed": True,
            },
        ]
        ingest_counter = 0

        def fake_ingest(*args, **kwargs):
            nonlocal ingest_counter
            ingest_counter += 1
            job.last_run_id = f"run-{ingest_counter}"
            return True

        scheduler = AutoScanScheduler()
        with (
            patch(
                "app.auto_scan.iter_api_source_pages",
                return_value=iter(pages),
            ),
            patch.object(
                scheduler,
                "_ingest_file",
                side_effect=fake_ingest,
            ),
        ):
            scheduler._scan_api(
                self.db,
                job,
                source,
                "default",
            )

        seen = dict((job.scan_state or {}).get("seen") or {})
        first_key = (
            f"api:{source.id}:http://api.test/items:page:1"
        )
        second_key = (
            f"api:{source.id}:http://api.test/items:page:2"
        )
        self.assertEqual(
            seen.get(first_key),
            hashlib.sha256(first_content).hexdigest(),
        )
        self.assertEqual(
            seen.get(second_key),
            hashlib.sha256(second_content).hexdigest(),
        )

    def test_api_drain_stops_when_persisted_cursor_is_complete(self) -> None:
        source = DataSource(
            name=f"API drain source {self.suffix}",
            source_type="api",
            config={
                "url": "http://api.test/items",
                "pagination_type": "page",
            },
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"API drain job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="tabular_standard",
            scan_type="api",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        calls = 0

        async def fake_run(job_id: str, space_id: str) -> None:
            nonlocal calls
            calls += 1
            db = SessionLocal()
            try:
                current = db.get(AutoScanJob, job_id)
                assert current is not None
                current.status = "ready"
                current.last_run_id = f"run-{calls}"
                current.scan_state = {
                    **(current.scan_state or {}),
                    "api": {
                        "generation": 1,
                        "completed": calls >= 3,
                        "has_more": calls < 3,
                        "continuation_page": calls + 1 if calls < 3 else None,
                    },
                }
                db.commit()
            finally:
                db.close()

        scheduler = AutoScanScheduler()
        with patch.object(
            scheduler,
            "_run_job_limited",
            new=fake_run,
        ):
            asyncio.run(
                scheduler.run_job_now(
                    job.id,
                    "default",
                    drain=True,
                )
            )

        self.assertEqual(calls, 3)
        self.db.expire_all()
        finished = self.db.get(AutoScanJob, job.id)
        assert finished is not None
        self.assertTrue((finished.scan_state or {})["api"]["completed"])
        self.assertFalse((finished.scan_state or {})["api"]["has_more"])

    def test_unreliable_header_pauses_then_single_item_retry_resumes(self) -> None:
        root = Path(self.temporary.name)
        source_file = root / "ambiguous.csv"
        source_file.write_text(
            "A,B\nC,D\n1,2\n3,4\n",
            encoding="utf-8",
        )
        source = DataSource(
            name=f"Header confirmation source {self.suffix}",
            source_type="local_dir",
            config={"path": str(root)},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Header confirmation job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="local",
            path=str(root),
            file_pattern="*.csv",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
            scheduler._scan_job_sync(job.id, "default")
        self.db.expire_all()
        job = self.db.get(AutoScanJob, job.id)
        self.assertEqual(job.status, "paused")
        scan_run = self.db.get(
            AutoScanRun,
            str((job.scan_state or {})["last_scan_run_id"]),
        )
        event = self.db.scalar(
            select(AutoScanEvent).where(
                AutoScanEvent.scan_run_id == scan_run.id
            )
        )
        self.assertEqual(event.status, "requires_confirmation")

        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
            result = asyncio.run(
                scheduler.retry_event(
                    scan_run.id,
                    event.id,
                    "default",
                    parse_plan={
                        "sheet_name": "ambiguous.csv",
                        "header_mode": "manual",
                        "header_row": 1,
                    },
                )
            )

        self.db.expire_all()
        job = self.db.get(AutoScanJob, job.id)
        event = self.db.get(AutoScanEvent, event.id)
        self.assertEqual(result["event"]["status"], "succeeded")
        self.assertEqual(event.status, "succeeded")
        self.assertEqual(job.status, "ready")
        self.assertGreater(job.processed_count, 0)
        self.assertEqual(
            self.db.scalar(
                select(DatasetRecord).where(
                    DatasetRecord.dataset_id == self.dataset.id
                )
            ).payload["A"],
            "C",
        )

    def test_scan_concurrency_limit_is_runtime_configurable(self) -> None:
        scheduler = AutoScanScheduler()
        scheduler.set_max_concurrency(2)
        self.assertEqual(scheduler.concurrency_status()["max_concurrency"], 2)
        scheduler.set_max_concurrency(99)
        self.assertEqual(scheduler.concurrency_status()["max_concurrency"], 32)

    def test_scan_job_can_be_paused_and_resumed(self) -> None:
        source = DataSource(
            name=f"Pause source {self.suffix}",
            source_type="local_dir",
            config={"path": self.temporary.name},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Pause job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="local",
            path=self.temporary.name,
            file_pattern="*.csv",
            enabled=True,
            status="ready",
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        self.assertTrue(asyncio.run(scheduler.pause_job(job.id, timeout=1)))
        self.db.expire_all()
        paused = self.db.get(AutoScanJob, job.id)
        self.assertEqual(paused.status, "paused")
        self.assertIsNone(paused.next_scan_at)

        self.assertTrue(asyncio.run(scheduler.resume_job(job.id)))
        self.db.expire_all()
        resumed = self.db.get(AutoScanJob, job.id)
        self.assertEqual(resumed.status, "ready")
        self.assertIsNotNone(resumed.next_scan_at)

    def test_oversized_local_file_is_rejected_before_reading(self) -> None:
        root = Path(self.temporary.name)
        oversized = root / "oversized.csv"
        oversized.write_text(
            "id,value\n" + ("1," + "x" * 40 + "\n"),
            encoding="utf-8",
        )
        small = root / "small.csv"
        small.write_text("id\n1\n", encoding="utf-8")
        source = DataSource(
            name=f"Oversized source {self.suffix}",
            source_type="local_dir",
            config={"path": str(root)},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Oversized job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="local",
            path=str(root),
            file_pattern="*.csv",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()
        with (
            patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]),
            patch("app.auto_scan.MAX_UPLOAD_BYTES", 20),
        ):
            asyncio.run(
                scheduler.run_job_now(
                    job.id,
                    "default",
                    drain=True,
                )
            )
        self.db.expire_all()
        scan_run = self.db.scalar(
            select(AutoScanRun)
            .where(AutoScanRun.job_id == job.id)
            .order_by(AutoScanRun.created_at.desc())
            .limit(1)
        )
        self.assertIsNotNone(scan_run)

        events = {
            event.item_name: event
            for event in self.db.scalars(
                select(AutoScanEvent).where(
                    AutoScanEvent.scan_run_id == scan_run.id
                )
            ).all()
        }
        self.assertEqual(events["oversized.csv"].status, "failed")
        self.assertIn("超过上限", events["oversized.csv"].message)
        self.assertEqual(events["small.csv"].status, "succeeded")
        self.assertEqual(events["small.csv"].message, "")
        self.assertEqual(scan_run.failed_count, 1)
        self.assertEqual(scan_run.added_count, 1)
        self.assertEqual(
            self.db.scalar(
                select(DatasetRecord).where(
                    DatasetRecord.dataset_id == self.dataset.id
                )
            ).payload["id"],
            "1",
        )

    def test_database_full_snapshot_removes_stale_rows(self) -> None:
        source_path = Path(self.temporary.name) / "source.db"
        source_url = f"sqlite+pysqlite:///{source_path.as_posix()}"
        connection = sqlite3.connect(source_path)
        try:
            connection.execute(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT)"
            )
            connection.executemany(
                "INSERT INTO items (id, value) VALUES (?, ?)",
                [(1, "old"), (2, "keep")],
            )
            connection.commit()
        finally:
            connection.close()

        source = DataSource(
            name=f"Database snapshot {self.suffix}",
            source_type="mysql",
            config={
                "query_mode": "table",
                "table_name": "items",
            },
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Database job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="database",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with patch("app.auto_scan.database_url", return_value=source_url):
            scheduler._scan_database(self.db, job, source, "default")
            self.assertEqual(len(self._records()), 2)

            connection = sqlite3.connect(source_path)
            try:
                connection.execute(
                    "INSERT INTO items (id, value) VALUES (3, 'new')"
                )
                connection.commit()
            finally:
                connection.close()
            scheduler._scan_database(self.db, job, source, "default")
            self.assertEqual(
                {row.payload["value"] for row in self._records()},
                {"old", "keep", "new"},
            )

            connection = sqlite3.connect(source_path)
            try:
                connection.execute("DELETE FROM items WHERE id = 1")
                connection.execute(
                    "UPDATE items SET value = 'updated' WHERE id = 2"
                )
                connection.commit()
            finally:
                connection.close()

            scheduler._scan_database(self.db, job, source, "default")

        rows = self._records()
        self.assertEqual(len(rows), 2)
        self.assertEqual(
            {row.payload["value"] for row in rows},
            {"updated", "new"},
        )

    def test_database_snapshot_ignores_unchanged_row_order(self) -> None:
        source_path = Path(self.temporary.name) / "unordered-source.db"
        source_url = f"sqlite+pysqlite:///{source_path.as_posix()}"
        connection = sqlite3.connect(source_path)
        try:
            connection.execute(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT)"
            )
            connection.executemany(
                "INSERT INTO items (id, value) VALUES (?, ?)",
                [(1, "a"), (2, "b")],
            )
            connection.commit()
        finally:
            connection.close()
        source = DataSource(
            name=f"Unordered snapshot {self.suffix}",
            source_type="mysql",
            config={
                "query_mode": "table",
                "table_names": ["items"],
            },
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Unordered job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="database",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with patch("app.auto_scan.database_url", return_value=source_url):
            scheduler._scan_database(self.db, job, source, "default")
            first_run_ids = {row.run_id for row in self._records()}

            connection = sqlite3.connect(source_path)
            try:
                connection.execute("DELETE FROM items")
                connection.executemany(
                    "INSERT INTO items (id, value) VALUES (?, ?)",
                    [(2, "b"), (1, "a")],
                )
                connection.commit()
            finally:
                connection.close()

            scheduler._scan_database(self.db, job, source, "default")

        self.assertEqual({row.run_id for row in self._records()}, first_run_ids)
        self.assertEqual(job.processed_count, 1)

    def test_database_snapshot_prunes_dedicated_record_table(self) -> None:
        source_path = Path(self.temporary.name) / "dedicated-source.db"
        source_url = f"sqlite+pysqlite:///{source_path.as_posix()}"
        connection = sqlite3.connect(source_path)
        try:
            connection.execute(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT)"
            )
            connection.executemany(
                "INSERT INTO items (id, value) VALUES (?, ?)",
                [(1, "old"), (2, "keep")],
            )
            connection.commit()
        finally:
            connection.close()
        self.dataset.storage_mode = "dedicated"
        source = DataSource(
            name=f"Dedicated database snapshot {self.suffix}",
            source_type="mysql",
            config={
                "query_mode": "table",
                "table_name": "items",
            },
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Dedicated database job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="database",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with patch("app.auto_scan.database_url", return_value=source_url):
            scheduler._scan_database(self.db, job, source, "default")
            self.db.refresh(self.dataset)
            self.assertEqual(
                count_dedicated_records(
                    self.db.get_bind(),
                    self.dataset.physical_table,
                ),
                2,
            )

            connection = sqlite3.connect(source_path)
            try:
                connection.execute(
                    "INSERT INTO items (id, value) VALUES (3, 'new')"
                )
                connection.commit()
            finally:
                connection.close()
            scheduler._scan_database(self.db, job, source, "default")
            self.assertEqual(
                {
                    row["payload"]["value"]
                    for row in sample_dedicated_records(
                        self.db.get_bind(),
                        self.dataset.physical_table,
                        limit=10,
                    )
                },
                {"old", "keep", "new"},
            )

            connection = sqlite3.connect(source_path)
            try:
                connection.execute("DELETE FROM items WHERE id = 1")
                connection.execute(
                    "UPDATE items SET value = 'updated' WHERE id = 2"
                )
                connection.commit()
            finally:
                connection.close()
            scheduler._scan_database(self.db, job, source, "default")

        rows = sample_dedicated_records(
            self.db.get_bind(),
            self.dataset.physical_table,
            limit=10,
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual(
            {row["payload"]["value"] for row in rows},
            {"updated", "new"},
        )

    def test_single_table_snapshot_is_idempotent_and_updates_by_primary_key(self) -> None:
        source_path = Path(self.temporary.name) / "single-table-source.db"
        source_url = f"sqlite+pysqlite:///{source_path.as_posix()}"
        connection = sqlite3.connect(source_path)
        try:
            connection.execute(
                "CREATE TABLE customers (id INTEGER PRIMARY KEY, value TEXT)"
            )
            connection.executemany(
                "INSERT INTO customers (id, value) VALUES (?, ?)",
                [(1, "first"), (2, "second")],
            )
            connection.commit()
        finally:
            connection.close()
        source = DataSource(
            name=f"Single table source {self.suffix}",
            source_type="mysql",
            config={
                "query_mode": "table",
                "table_name": "customers",
            },
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Single table job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="database",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with patch("app.auto_scan.database_url", return_value=source_url):
            scheduler._scan_database(self.db, job, source, "default")
            self.db.refresh(self.dataset)
            self.assertTrue(
                any(
                    table.upsert_keys == ["id"]
                    for table in tables_for_dataset(
                        self.db,
                        self.dataset.id,
                    )
                )
            )
            first = self._records()
            self.assertEqual(len(first), 2)
            first_run_ids = {row.run_id for row in first}
            first_processed = job.processed_count

            scheduler._scan_database(self.db, job, source, "default")
            self.assertEqual(job.processed_count, first_processed)
            self.assertEqual({row.run_id for row in self._records()}, first_run_ids)

            repeat_job = AutoScanJob(
                name=f"Repeated single table job {self.suffix}",
                source_id=source.id,
                dataset_id=self.dataset.id,
                template_code="auto",
                scan_type="database",
                enabled=True,
            )
            self.db.add(repeat_job)
            self.db.commit()
            scheduler._scan_database(self.db, repeat_job, source, "default")
            self.assertIsNone(repeat_job.last_run_id)
            self.assertEqual(repeat_job.processed_count, 0)
            self.assertEqual({row.run_id for row in self._records()}, first_run_ids)

            connection = sqlite3.connect(source_path)
            try:
                connection.execute(
                    "UPDATE customers SET value = 'updated' WHERE id = 1"
                )
                connection.commit()
            finally:
                connection.close()

            scheduler._scan_database(self.db, job, source, "default")
            updated = self._records()
            self.assertEqual(len(updated), 2)
            self.assertEqual(
                next(
                    row.payload["value"]
                    for row in updated
                    if row.source_object == "customers"
                        and str(row.payload["id"]) == "1"
                ),
                "updated",
            )
            self.assertEqual({row.source_object for row in updated}, {"customers"})
            self.assertEqual(len({row.record_key for row in updated}), 2)
            updated_run_id = job.last_run_id

            connection = sqlite3.connect(source_path)
            try:
                connection.execute(
                    "UPDATE customers SET value = 'first' WHERE id = 1"
                )
                connection.commit()
            finally:
                connection.close()

            scheduler._scan_database(self.db, job, source, "default")
            self.assertNotEqual(job.last_run_id, updated_run_id)
            self.assertEqual(
                next(
                    row.payload["value"]
                    for row in self._records()
                    if row.source_object == "customers"
                    and str(row.payload["id"]) == "1"
                ),
                "first",
            )

    def test_delete_job_removes_scan_runs_and_events_first(self) -> None:
        source = DataSource(
            name=f"Delete source {self.suffix}",
            source_type="local_dir",
            config={"path": self.temporary.name},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"Delete job {self.suffix}",
            source_id=source.id,
            dataset_id=self.dataset.id,
            template_code="auto",
            scan_type="local",
            path=self.temporary.name,
            enabled=True,
        )
        self.db.add(job)
        self.db.flush()
        scan_run = AutoScanRun(job_id=job.id, source_id=source.id)
        self.db.add(scan_run)
        self.db.flush()
        self.db.add(
            AutoScanEvent(
                scan_run_id=scan_run.id,
                item_name="bad.csv",
                status="failed",
            )
        )
        self.db.commit()

        with patch(
            "app.auto_scan_api.auto_scan_scheduler.cancel_job",
            new=AsyncMock(return_value=True),
        ):
            response = asyncio.run(delete_job(job.id, db=self.db))

        self.assertEqual(response, {"deleted": True})
        self.assertIsNone(self.db.get(AutoScanJob, job.id))
        self.assertIsNone(self.db.get(AutoScanRun, scan_run.id))
        self.assertIsNone(
            self.db.scalar(
                select(AutoScanEvent).where(
                    AutoScanEvent.scan_run_id == scan_run.id
                )
            )
        )

    def test_retry_route_establishes_space_context(self) -> None:
        app = FastAPI()
        app.include_router(auto_scan_router)

        def override_db(request: Request):
            request.state.data_space_id = "default"
            yield self.db

        app.dependency_overrides[get_db] = override_db
        expected = {"scan_run_id": "scan-run", "event_id": "event"}
        with patch(
            "app.auto_scan_api.auto_scan_scheduler.retry_event",
            new=AsyncMock(return_value=expected),
        ):
            response = TestClient(app).post(
                "/api/auto-scan/runs/scan-run/events/event/retry",
                json={},
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), expected)


if __name__ == "__main__":
    unittest.main()
