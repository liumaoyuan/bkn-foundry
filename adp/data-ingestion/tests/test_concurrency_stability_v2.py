# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from threading import BoundedSemaphore
from unittest.mock import patch
from uuid import uuid4

import httpx
from sqlalchemy import select

from app import source_connectors, task_executors
from app.auto_scan import AutoScanScheduler
from app.database import (
    SessionLocal,
    _calculate_pool_options,
    _engine_options,
    init_database,
)
from app.models import (
    AutoScanEvent,
    AutoScanJob,
    AutoScanRun,
    DataSource,
    Dataset,
)
from app.runtime_metrics import reset_metrics


class ConcurrencyStabilityV2Test(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()

    def tearDown(self) -> None:
        reset_metrics()

    def test_connection_pool_defaults_and_budget_are_enforced(self) -> None:
        options = _engine_options("mysql+pymysql://user:secret@db/example")
        self.assertEqual(options["pool_size"], 8)
        self.assertEqual(options["max_overflow"], 8)
        self.assertEqual(_calculate_pool_options(
            desired_pool=8,
            desired_overflow=8,
            used=60,
            budget=64,
        ), (4, 0))
        with self.assertRaisesRegex(RuntimeError, "连接预算已用尽"):
            _calculate_pool_options(
                desired_pool=8,
                desired_overflow=8,
                used=64,
                budget=64,
            )

    def test_ingestion_total_gate_is_shared_and_reentrant(self) -> None:
        semaphore = BoundedSemaphore(1)
        active = 0
        peak = 0
        lock = threading.Lock()

        def work(_index: int) -> None:
            nonlocal active, peak
            with task_executors.ingestion_total_slot():
                with lock:
                    active += 1
                    peak = max(peak, active)
                time.sleep(0.05)
                with lock:
                    active -= 1

        with patch.object(
            task_executors,
            "_INGESTION_TOTAL_SLOTS",
            semaphore,
        ):
            with ThreadPoolExecutor(max_workers=4) as executor:
                list(executor.map(work, range(4)))
        self.assertEqual(peak, 1)
        snapshot = task_executors.task_runtime_snapshot()
        self.assertEqual(
            snapshot["executors"]["ingestion_total_concurrency"],
            task_executors.INGESTION_TOTAL_CONCURRENCY,
        )
        self.assertIn("ingestion_total", snapshot)
        self.assertIsInstance(snapshot["ingestion_total"]["active"], (int, float))
        json.dumps(snapshot)

    def test_auto_scan_exposes_source_specific_limits(self) -> None:
        scheduler = AutoScanScheduler()
        status = scheduler.concurrency_status()
        self.assertEqual(
            status["source_limits"],
            {
                "filesystem": scheduler._limits_by_kind["filesystem"],
                "api": scheduler._limits_by_kind["api"],
                "database": scheduler._limits_by_kind["database"],
            },
        )
        self.assertLessEqual(
            status["source_limits"]["database"],
            status["max_concurrency"],
        )

    def test_api_retry_tracks_retry_count_and_honors_retry_after(self) -> None:
        responses = [
            httpx.Response(
                429,
                request=httpx.Request("GET", "https://api.test/items"),
                headers={"Retry-After": "0"},
            ),
            httpx.Response(
                200,
                request=httpx.Request("GET", "https://api.test/items"),
                headers={"content-type": "application/json"},
                json={"items": []},
            ),
        ]
        metadata: dict[str, object] = {}
        with (
            patch.object(
                source_connectors,
                "_limited_api_response",
                side_effect=responses,
            ) as request,
            patch.object(source_connectors.time, "sleep"),
        ):
            response = source_connectors._limited_api_response_with_retry(
                "GET",
                "https://api.test/items",
                timeout=5,
                response_metadata=metadata,
            )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(request.call_count, 2)
        self.assertEqual(metadata["retry_count"], 1)

    def test_database_scan_uses_batches_and_enforces_row_limit(self) -> None:
        suffix = uuid4().hex[:10]
        db = SessionLocal()
        with tempfile.TemporaryDirectory() as directory:
            source_path = Path(directory) / "source.db"
            connection = sqlite3.connect(source_path)
            try:
                connection.execute(
                    "CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT)"
                )
                connection.executemany(
                    "INSERT INTO items VALUES (?, ?)",
                    [(1, "a"), (2, "b"), (3, "c")],
                )
                connection.commit()
            finally:
                connection.close()
            dataset = Dataset(
                id=f"batch-{suffix}",
                name=f"Batch {suffix}",
                slug=f"batch-{suffix}",
                description="",
                data_type="tabular",
                target_table=f"batch_{suffix}",
            )
            source = DataSource(
                name=f"batch-source-{suffix}",
                source_type="mysql",
                config={"table_names": ["items"]},
            )
            db.add_all([dataset, source])
            db.flush()
            job = AutoScanJob(
                name=f"batch-job-{suffix}",
                source_id=source.id,
                dataset_id=dataset.id,
                template_code="auto",
                scan_type="database",
                enabled=True,
            )
            db.add(job)
            db.commit()
            scan_run = AutoScanScheduler._begin_scan_run(db, job, "database")
            second_scan_run = None
            try:
                from app.source_connectors import database_source_query

                with (
                    patch(
                        "app.auto_scan.database_url",
                        return_value=f"sqlite+pysqlite:///{source_path.as_posix()}",
                    ),
                    patch(
                        "app.auto_scan.database_source_query",
                        side_effect=database_source_query,
                    ),
                    patch("app.auto_scan.DATABASE_SOURCE_BATCH_SIZE", 1),
                    patch("app.auto_scan.DATABASE_SOURCE_MAX_ROWS", 2),
                ):
                    AutoScanScheduler()._scan_database(
                        db,
                        job,
                        source,
                        "default",
                        scan_run=scan_run,
                    )
                event = db.scalar(
                    select(AutoScanEvent).where(
                        AutoScanEvent.scan_run_id == scan_run.id,
                        AutoScanEvent.change_type == "failed",
                    )
                )
                self.assertIsNotNone(event)
                self.assertIn("行数超过上限 2", event.message)
                second_scan_run = AutoScanScheduler._begin_scan_run(
                    db,
                    job,
                    "database",
                )
                with (
                    patch(
                        "app.auto_scan.database_url",
                        return_value=f"sqlite+pysqlite:///{source_path.as_posix()}",
                    ),
                    patch(
                        "app.auto_scan.database_source_query",
                        side_effect=database_source_query,
                    ),
                    patch("app.auto_scan.DATABASE_SOURCE_BATCH_SIZE", 1),
                    patch("app.auto_scan.DATABASE_SOURCE_MAX_ROWS", 100),
                    patch("app.auto_scan.MAX_UPLOAD_BYTES", 10),
                ):
                    AutoScanScheduler()._scan_database(
                        db,
                        job,
                        source,
                        "default",
                        scan_run=second_scan_run,
                    )
                memory_event = db.scalar(
                    select(AutoScanEvent).where(
                        AutoScanEvent.scan_run_id == second_scan_run.id,
                        AutoScanEvent.change_type == "failed",
                    )
                )
                self.assertIsNotNone(memory_event)
                self.assertIn("内存保护上限", memory_event.message)
            finally:
                db.rollback()
                db.query(AutoScanEvent).filter(
                    AutoScanEvent.scan_run_id.in_(
                        [
                            item.id
                            for item in (scan_run, second_scan_run)
                            if item is not None
                        ]
                    )
                ).delete(synchronize_session=False)
                db.query(AutoScanRun).filter(
                    AutoScanRun.id.in_(
                        [
                            item.id
                            for item in (scan_run, second_scan_run)
                            if item is not None
                        ]
                    )
                ).delete(synchronize_session=False)
                db.query(AutoScanJob).filter(AutoScanJob.id == job.id).delete(
                    synchronize_session=False
                )
                db.query(DataSource).filter(DataSource.id == source.id).delete(
                    synchronize_session=False
                )
                db.query(Dataset).filter(Dataset.id == dataset.id).delete(
                    synchronize_session=False
                )
                db.commit()
                db.close()


if __name__ == "__main__":
    unittest.main()
