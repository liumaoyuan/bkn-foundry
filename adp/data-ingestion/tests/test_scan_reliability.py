# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch
from uuid import uuid4

from sqlalchemy import select

from app.auto_scan import AutoScanScheduler, mark_source_mounts_stale
from app.database import SessionLocal, init_database
from app.dataset_service import create_dataset_record
from app.models import (
    AutoScanEvent,
    AutoScanJob,
    AutoScanRun,
    DataSource,
    Dataset,
    DatasetPublication,
    DatasetRecord,
    DatasetTable,
    IngestionRun,
)
from app.record_storage import (
    count_dedicated_records,
    drop_dedicated_table,
    sample_dedicated_records,
)
from app.seed import seed_database
from app.storage import storage


class ScanReliabilityTest(unittest.TestCase):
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
        self.root = Path(self.temporary.name)
        self.db = SessionLocal()
        self.suffix = uuid4().hex[:10]
        self.datasets: list[Dataset] = []
        self.runs: list[str] = []

    def tearDown(self) -> None:
        self.db.rollback()
        job_ids = list(
            self.db.scalars(
                select(AutoScanJob.id).where(AutoScanJob.name.like(f"%{self.suffix}%"))
            )
        )
        if job_ids:
            self.db.query(AutoScanEvent).filter(
                AutoScanEvent.scan_run_id.in_(
                    select(AutoScanRun.id).where(AutoScanRun.job_id.in_(job_ids))
                )
            ).delete(synchronize_session=False)
            self.db.query(AutoScanRun).filter(AutoScanRun.job_id.in_(job_ids)).delete(
                synchronize_session=False
            )
            self.db.query(AutoScanJob).filter(AutoScanJob.id.in_(job_ids)).delete(
                synchronize_session=False
            )
        self.db.query(DataSource).filter(
            DataSource.name.like(f"%{self.suffix}%")
        ).delete(synchronize_session=False)
        self.db.commit()
        for dataset in self.datasets:
            refreshed = self.db.get(Dataset, dataset.id)
            if refreshed is None:
                continue
            tables = list(
                self.db.scalars(
                    select(DatasetTable).where(
                        DatasetTable.dataset_id == refreshed.id
                    )
                ).all()
            )
            for table in tables:
                drop_dedicated_table(
                    self.db.connection(),
                    table.physical_table,
                )
            if refreshed.physical_table:
                drop_dedicated_table(
                    self.db.connection(),
                    refreshed.physical_table,
                )
            self.db.query(DatasetTable).filter(
                DatasetTable.dataset_id == refreshed.id
            ).delete(synchronize_session=False)
            self.db.delete(refreshed)
        self.db.commit()
        for run_id in self.runs:
            for stored_path in self.db.execute(
                select(DatasetRecord.asset_path).where(DatasetRecord.run_id == run_id)
            ).scalars():
                if stored_path:
                    storage.delete(stored_path)
        self.db.close()
        self.temporary.cleanup()

    def _dataset(self, name: str) -> Dataset:
        dataset = create_dataset_record(
            self.db,
            name=f"{name} {self.suffix}",
            data_type="tabular",
        )
        self.datasets.append(dataset)
        return dataset

    def _local_job(self, dataset: Dataset) -> tuple[DataSource, AutoScanJob]:
        source = DataSource(
            name=f"local-source-{self.suffix}",
            source_type="local_dir",
            config={"path": str(self.root)},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"local-job-{self.suffix}",
            source_id=source.id,
            dataset_id=dataset.id,
            template_code="auto",
            scan_type="local",
            path=str(self.root),
            file_pattern="*.csv",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        return source, job

    def test_startup_reset_finishes_interrupted_scan_runs(self) -> None:
        dataset = self._dataset("startup-reset")
        source, job = self._local_job(dataset)
        job.status = "running"
        scan_run = AutoScanRun(
            job_id=job.id,
            source_id=source.id,
            scope=str(self.root),
            status="running",
        )
        self.db.add(scan_run)
        self.db.commit()

        AutoScanScheduler._reset_interrupted_jobs()

        self.db.expire_all()
        refreshed_job = self.db.get(AutoScanJob, job.id)
        refreshed_run = self.db.get(AutoScanRun, scan_run.id)
        self.assertEqual(refreshed_job.status, "error")
        self.assertIn("服务重启", refreshed_job.last_error)
        self.assertEqual(refreshed_run.status, "failed")
        self.assertIn("服务重启", refreshed_run.error_message)
        self.assertIsNotNone(refreshed_run.finished_at)

    def test_unreadable_local_file_does_not_block_other_files(self) -> None:
        broken = self.root / "broken.csv"
        good = self.root / "good.csv"
        broken.write_text("id,value\n1,broken\n", encoding="utf-8")
        good.write_text("id,value\n2,good\n", encoding="utf-8")
        dataset = self._dataset("unreadable-file")
        source, job = self._local_job(dataset)
        scan_run = AutoScanScheduler._begin_scan_run(
            self.db,
            job,
            str(self.root),
        )
        assert scan_run is not None
        real_read_local_file = AutoScanScheduler._read_local_file

        def read_local_file(path: Path, *, filename: str = "") -> bytes:
            if path.name == broken.name:
                raise PermissionError("file is locked")
            return real_read_local_file(path, filename=filename)

        with (
            patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(self.root)]),
            patch.object(
                AutoScanScheduler,
                "_read_local_file",
                staticmethod(read_local_file),
            ),
        ):
            AutoScanScheduler()._scan_local(
                self.db,
                job,
                source,
                "default",
                scan_run=scan_run,
            )
        AutoScanScheduler._finish_scan_run(self.db, scan_run)
        self.db.expire_all()

        self.db.refresh(dataset)
        records: list[dict] = []
        tables = list(
            self.db.scalars(
                select(DatasetTable).where(
                    DatasetTable.dataset_id == dataset.id
                )
            )
        )
        for table in tables:
            if table.physical_table:
                records.extend(
                    sample_dedicated_records(
                        self.db.get_bind(),
                        table.physical_table,
                        limit=10,
                    )
                )
            else:
                records.extend(
                    {
                        "payload": record.payload or {},
                    }
                    for record in self.db.scalars(
                        select(DatasetRecord).where(
                            DatasetRecord.table_id == table.id
                        )
                    )
                )
        self.assertEqual(
            {record["payload"]["value"] for record in records},
            {"good"},
        )
        failed_events = list(
            self.db.scalars(
                select(AutoScanEvent).where(
                    AutoScanEvent.scan_run_id == scan_run.id,
                    AutoScanEvent.change_type == "failed",
                )
            )
        )
        self.assertEqual(
            [event.item_name for event in failed_events],
            ["broken.csv"],
        )
        self.assertIn("file is locked", job.last_error)

    def test_same_content_at_different_paths_is_deduplicated(self) -> None:
        (self.root / "a.csv").write_text("id,value\n1,same\n", encoding="utf-8")
        (self.root / "b.csv").write_text("id,value\n1,same\n", encoding="utf-8")
        dataset = self._dataset("same-content")
        source, job = self._local_job(dataset)
        scan_run = AutoScanScheduler._begin_scan_run(self.db, job, str(self.root))
        assert scan_run is not None

        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(self.root)]):
            AutoScanScheduler()._scan_local(
                self.db,
                job,
                source,
                "default",
                scan_run=scan_run,
            )
        AutoScanScheduler._finish_scan_run(self.db, scan_run)

        self.db.expire_all()
        records = sample_dedicated_records(
            self.db.get_bind(),
            dataset.physical_table,
            limit=10,
        )
        self.assertEqual(
            {record["source_object"] for record in records},
            {str((self.root / "a.csv").resolve())},
        )
        persisted = self.db.get(AutoScanRun, scan_run.id)
        self.assertEqual(persisted.added_count, 1)
        self.assertEqual(persisted.unchanged_count, 1)
        self.assertEqual(
            self.db.get(DatasetPublication, dataset.id).status,
            "pending",
        )

    def test_rename_and_delete_are_recorded_without_premature_cleanup(self) -> None:
        original = self.root / "a.csv"
        original.write_text("id,value\n1,same\n", encoding="utf-8")
        dataset = self._dataset("rename")
        source, job = self._local_job(dataset)
        scheduler = AutoScanScheduler()

        first = scheduler._begin_scan_run(self.db, job, str(self.root))
        assert first is not None
        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(self.root)]):
            scheduler._scan_local(self.db, job, source, "default", scan_run=first)
        scheduler._finish_scan_run(self.db, first)

        renamed = self.root / "b.csv"
        original.rename(renamed)
        second = scheduler._begin_scan_run(self.db, job, str(self.root))
        assert second is not None
        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(self.root)]):
            scheduler._scan_local(self.db, job, source, "default", scan_run=second)
        scheduler._finish_scan_run(self.db, second)
        self.db.expire_all()
        event_types = set(
            self.db.scalars(
                select(AutoScanEvent.change_type).where(
                    AutoScanEvent.scan_run_id == second.id
                )
            )
        )
        self.assertIn("renamed", event_types)

        renamed.unlink()
        third = scheduler._begin_scan_run(self.db, job, str(self.root))
        assert third is not None
        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(self.root)]):
            scheduler._scan_local(self.db, job, source, "default", scan_run=third)
        self.db.expire_all()
        self.assertGreater(
            count_dedicated_records(
                self.db.get_bind(),
                dataset.physical_table,
            ),
            0,
        )

        fourth = scheduler._begin_scan_run(self.db, job, str(self.root))
        assert fourth is not None
        with (
            patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(self.root)]),
            patch("app.auto_scan.mark_source_object_mounts_stale") as mark_mounts_stale,
        ):
            scheduler._scan_local(self.db, job, source, "default", scan_run=fourth)
        mark_mounts_stale.assert_called_once()
        self.assertIsNot(mark_mounts_stale.call_args.args[0], self.db)
        self.db.expire_all()
        self.assertEqual(
            count_dedicated_records(
                self.db.get_bind(),
                dataset.physical_table,
            ),
            0,
        )

    def test_rename_in_same_timestamp_keeps_table_metadata_and_state(self) -> None:
        original = self.root / "original.csv"
        original.write_text("id,value\n1,same\n", encoding="utf-8")
        dataset = self._dataset("rename-same-second")
        source, job = self._local_job(dataset)
        scheduler = AutoScanScheduler()

        first = scheduler._begin_scan_run(self.db, job, str(self.root))
        assert first is not None
        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(self.root)]):
            scheduler._scan_local(self.db, job, source, "default", scan_run=first)
        scheduler._finish_scan_run(self.db, first)
        first_run = self.db.scalar(
            select(IngestionRun).where(
                IngestionRun.source_id == source.id,
                IngestionRun.source_object == str(original.resolve()),
            )
        )
        assert first_run is not None

        renamed = self.root / "renamed.csv"
        original.rename(renamed)
        second = scheduler._begin_scan_run(self.db, job, str(self.root))
        assert second is not None
        second.started_at = first_run.created_at
        self.db.commit()
        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(self.root)]):
            scheduler._scan_local(self.db, job, source, "default", scan_run=second)
        scheduler._finish_scan_run(self.db, second)

        rename_event = self.db.scalar(
            select(AutoScanEvent).where(
                AutoScanEvent.scan_run_id == second.id,
                AutoScanEvent.item_name == "renamed.csv",
            )
        )
        assert rename_event is not None
        self.assertEqual(rename_event.change_type, "renamed")
        self.assertEqual(rename_event.status, "skipped")
        self.assertEqual(rename_event.table_id, first_run.table_id)
        self.assertEqual(
            rename_event.table_name,
            first_run.table.display_name if first_run.table else "",
        )

        self.db.expire_all()
        refreshed = self.db.get(AutoScanJob, job.id)
        assert refreshed is not None
        source_tables = (refreshed.scan_state or {}).get("source_tables") or {}
        self.assertIn(str(renamed.resolve()), source_tables)
        self.assertNotIn(str(original.resolve()), source_tables)

        third = scheduler._begin_scan_run(self.db, refreshed, str(self.root))
        assert third is not None
        with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(self.root)]):
            scheduler._scan_local(
                self.db,
                refreshed,
                source,
                "default",
                scan_run=third,
            )
        deleted = self.db.scalars(
            select(AutoScanEvent).where(
                AutoScanEvent.scan_run_id == third.id,
                AutoScanEvent.change_type == "deleted",
            )
        ).all()
        self.assertEqual(deleted, [])

    def test_mount_cleanup_uses_control_session_and_is_best_effort(self) -> None:
        control_session = MagicMock()
        with (
            patch(
                "app.auto_scan.SessionLocal",
                return_value=control_session,
            ),
            patch(
                "app.auto_scan.mark_source_object_mounts_stale",
                return_value=2,
            ) as update_mounts,
        ):
            changed = mark_source_mounts_stale(
                source_space_id="space-1",
                dataset_id="dataset-1",
                source_object="/data/file.csv",
                actor="auto-scan",
                table_id="table-1",
            )
        self.assertEqual(changed, 2)
        update_mounts.assert_called_once_with(
            control_session,
            source_space_id="space-1",
            dataset_id="dataset-1",
            source_object="/data/file.csv",
            actor="auto-scan",
            table_id="table-1",
        )
        control_session.commit.assert_called_once()
        control_session.close.assert_called_once()

        failing_session = MagicMock()
        with (
            patch(
                "app.auto_scan.SessionLocal",
                return_value=failing_session,
            ),
            patch(
                "app.auto_scan.mark_source_object_mounts_stale",
                side_effect=RuntimeError("mount registry unavailable"),
            ),
            self.assertLogs("app.auto_scan", level="WARNING"),
        ):
            changed = mark_source_mounts_stale(
                source_space_id="space-1",
                dataset_id="dataset-1",
                source_object="/data/file.csv",
                actor="auto-scan",
            )
        self.assertEqual(changed, 0)
        failing_session.rollback.assert_called_once()
        failing_session.close.assert_called_once()

    def test_database_multi_table_maps_each_table_independently(self) -> None:
        source_path = self.root / "source.db"
        connection = sqlite3.connect(source_path)
        try:
            connection.execute(
                "CREATE TABLE customers (id INTEGER PRIMARY KEY, value TEXT)"
            )
            connection.execute(
                "CREATE TABLE orders (id INTEGER PRIMARY KEY, amount INTEGER)"
            )
            connection.executemany(
                "INSERT INTO customers VALUES (?, ?)",
                [(1, "a"), (2, "b")],
            )
            connection.execute("INSERT INTO orders VALUES (1, 9)")
            connection.commit()
        finally:
            connection.close()
        dataset = self._dataset("multi-table")
        source = DataSource(
            name=f"database-source-{self.suffix}",
            source_type="mysql",
            config={
                "query_mode": "table",
                "table_names": ["customers", "orders"],
            },
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"database-job-{self.suffix}",
            source_id=source.id,
            dataset_id=dataset.id,
            template_code="auto",
            scan_type="database",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scan_run = AutoScanScheduler._begin_scan_run(self.db, job, "database")
        assert scan_run is not None

        source_url = f"sqlite+pysqlite:///{source_path.as_posix()}"
        with patch("app.auto_scan.database_url", return_value=source_url):
            AutoScanScheduler()._scan_database(
                self.db,
                job,
                source,
                "default",
                scan_run=scan_run,
            )
        AutoScanScheduler._finish_scan_run(self.db, scan_run)
        self.db.expire_all()

        table_ids = list((job.scan_state or {}).get("table_ids") or [])
        self.assertEqual(len(table_ids), 2)
        self.assertFalse((job.scan_state or {}).get("table_dataset_ids"))
        tables = [
            self.db.get(DatasetTable, table_id)
            for table_id in table_ids
        ]
        self.assertTrue(all(item is not None for item in tables))
        self.assertEqual(
            sorted(item.record_count for item in tables if item),
            [1, 2],
        )
        self.assertEqual(
            sorted(item.display_name for item in tables if item),
            ["customers", "orders"],
        )
        events = self.db.scalars(
            select(AutoScanEvent).where(AutoScanEvent.scan_run_id == scan_run.id)
        ).all()
        self.assertEqual(
            sorted(event.item_name for event in events if event.change_type == "added"),
            ["customers", "orders"],
        )
        self.assertTrue(
            all(
                event.table_id
                for event in events
                if event.change_type == "added"
            )
        )

    def test_database_connection_failure_never_runs_deletion_reconciliation(
        self,
    ) -> None:
        dataset = self._dataset("database-failure")
        source = DataSource(
            name=f"database-failure-source-{self.suffix}",
            source_type="mysql",
            config={"table_names": ["customers"]},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"database-failure-job-{self.suffix}",
            source_id=source.id,
            dataset_id=dataset.id,
            template_code="auto",
            scan_type="database",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()

        with (
            patch(
                "app.auto_scan.create_engine",
                side_effect=RuntimeError("source unavailable"),
            ),
            patch.object(scheduler, "_reconcile_missing_objects") as reconcile,
        ):
            with self.assertRaisesRegex(RuntimeError, "source unavailable"):
                scheduler._scan_database(
                    self.db,
                    job,
                    source,
                    "default",
                )

        reconcile.assert_not_called()

    def test_one_database_table_failure_does_not_block_another_table(self) -> None:
        source_path = self.root / "partial.db"
        connection = sqlite3.connect(source_path)
        try:
            connection.execute(
                "CREATE TABLE customers (id INTEGER PRIMARY KEY, value TEXT)"
            )
            connection.execute(
                "CREATE TABLE orders (id INTEGER PRIMARY KEY, amount INTEGER)"
            )
            connection.execute("INSERT INTO customers VALUES (1, 'ok')")
            connection.execute("INSERT INTO orders VALUES (1, 10)")
            connection.commit()
        finally:
            connection.close()
        dataset = self._dataset("partial-database")
        source = DataSource(
            name=f"partial-database-source-{self.suffix}",
            source_type="mysql",
            config={"table_names": ["customers", "orders"]},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"partial-database-job-{self.suffix}",
            source_id=source.id,
            dataset_id=dataset.id,
            template_code="auto",
            scan_type="database",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scan_run = AutoScanScheduler._begin_scan_run(self.db, job, "database")
        assert scan_run is not None
        from app.source_connectors import database_source_query as real_query

        def selective_query(engine, config):
            if config.get("table_name") == "orders":
                raise RuntimeError("orders query failed")
            return real_query(engine, config)

        with (
            patch(
                "app.auto_scan.database_url",
                return_value=f"sqlite+pysqlite:///{source_path.as_posix()}",
            ),
            patch(
                "app.auto_scan.database_source_query",
                side_effect=selective_query,
            ),
        ):
            AutoScanScheduler()._scan_database(
                self.db,
                job,
                source,
                "default",
                scan_run=scan_run,
            )
        AutoScanScheduler._finish_scan_run(self.db, scan_run)
        self.db.expire_all()

        table_ids = list((job.scan_state or {}).get("table_ids") or [])
        customer_table = self.db.scalar(
            select(DatasetTable).where(
                DatasetTable.id.in_(table_ids),
                DatasetTable.display_name == "customers",
            )
        )
        self.assertIsNotNone(customer_table)
        self.assertEqual(customer_table.record_count, 1)
        self.assertEqual(self.db.get(Dataset, dataset.id).record_count, 1)
        failed_events = self.db.scalars(
            select(AutoScanEvent).where(
                AutoScanEvent.scan_run_id == scan_run.id,
                AutoScanEvent.change_type == "failed",
            )
        ).all()
        self.assertEqual([event.item_name for event in failed_events], ["orders"])

    def test_database_schema_change_and_deletion_are_audited(self) -> None:
        source_path = self.root / "audited.db"
        connection = sqlite3.connect(source_path)
        try:
            connection.execute(
                "CREATE TABLE customers (id INTEGER PRIMARY KEY, value TEXT)"
            )
            connection.execute(
                "CREATE TABLE orders (id INTEGER PRIMARY KEY, amount INTEGER)"
            )
            connection.execute("INSERT INTO customers VALUES (1, 'ok')")
            connection.execute("INSERT INTO orders VALUES (1, 10)")
            connection.commit()
        finally:
            connection.close()
        dataset = self._dataset("audited-database")
        source = DataSource(
            name=f"audited-database-source-{self.suffix}",
            source_type="mysql",
            config={"table_names": ["customers", "orders"]},
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"audited-database-job-{self.suffix}",
            source_id=source.id,
            dataset_id=dataset.id,
            template_code="auto",
            scan_type="database",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()
        source_url = f"sqlite+pysqlite:///{source_path.as_posix()}"

        with patch("app.auto_scan.database_url", return_value=source_url):
            scheduler._scan_database(self.db, job, source, "default")
        orders_dataset = next(
            table
            for table in self.db.scalars(
                select(DatasetTable).where(
                    DatasetTable.dataset_id == dataset.id
                )
            )
            if table.display_name == "orders"
        )

        connection = sqlite3.connect(source_path)
        try:
            connection.execute("ALTER TABLE customers ADD COLUMN note TEXT")
            connection.execute("DROP TABLE orders")
            connection.commit()
        finally:
            connection.close()

        second = scheduler._begin_scan_run(self.db, job, "database")
        assert second is not None
        with patch("app.auto_scan.database_url", return_value=source_url):
            scheduler._scan_database(
                self.db,
                job,
                source,
                "default",
                scan_run=second,
            )
        scheduler._finish_scan_run(self.db, second)
        self.db.expire_all()
        second_events = self.db.scalars(
            select(AutoScanEvent).where(AutoScanEvent.scan_run_id == second.id)
        ).all()
        self.assertTrue(
            any(
                event.change_type == "schema_changed" and event.item_name == "customers"
                for event in second_events
            )
        )

        third = scheduler._begin_scan_run(self.db, job, "database")
        assert third is not None
        with patch("app.auto_scan.database_url", return_value=source_url):
            scheduler._scan_database(
                self.db,
                job,
                source,
                "default",
                scan_run=third,
            )
        scheduler._finish_scan_run(self.db, third)
        self.db.expire_all()
        self.assertEqual(
            count_dedicated_records(
                self.db.get_bind(),
                orders_dataset.physical_table,
            ),
            0,
        )

    def test_database_incremental_scan_uses_watermark_and_periodic_full(self) -> None:
        source_path = self.root / "incremental.db"
        connection = sqlite3.connect(source_path)
        try:
            connection.execute(
                "CREATE TABLE customers ("
                "id INTEGER PRIMARY KEY, value TEXT, updated_at TEXT)"
            )
            connection.execute(
                "INSERT INTO customers VALUES (1, 'first', '2026-01-01T00:00:00')"
            )
            connection.commit()
        finally:
            connection.close()
        dataset = self._dataset("incremental-database")
        source = DataSource(
            name=f"incremental-source-{self.suffix}",
            source_type="mysql",
            config={
                "table_names": ["customers"],
                "sync_mode": "incremental",
                "watermark_column": "updated_at",
                "initial_cursor": "2025-12-31T00:00:00",
            },
        )
        self.db.add(source)
        self.db.flush()
        job = AutoScanJob(
            name=f"incremental-job-{self.suffix}",
            source_id=source.id,
            dataset_id=dataset.id,
            template_code="auto",
            scan_type="database",
            enabled=True,
        )
        self.db.add(job)
        self.db.commit()
        scheduler = AutoScanScheduler()
        source_url = f"sqlite+pysqlite:///{source_path.as_posix()}"
        with patch("app.auto_scan.database_url", return_value=source_url):
            scheduler._scan_database(self.db, job, source, "default")

        connection = sqlite3.connect(source_path)
        try:
            connection.execute(
                "INSERT INTO customers VALUES (2, 'second', '2026-01-02T00:00:00')"
            )
            connection.commit()
        finally:
            connection.close()

        second = scheduler._begin_scan_run(self.db, job, "database")
        assert second is not None
        with patch("app.auto_scan.database_url", return_value=source_url):
            scheduler._scan_database(
                self.db,
                job,
                source,
                "default",
                scan_run=second,
            )
        scheduler._finish_scan_run(self.db, second)
        self.db.expire_all()

        self.assertEqual(dataset.record_count, 2)
        runs = self.db.scalars(
            select(IngestionRun)
            .where(IngestionRun.dataset_id == dataset.id)
            .order_by(IngestionRun.created_at)
        ).all()
        self.assertTrue(runs[-1].source_context["incremental"])
        self.assertEqual(runs[-1].fetched_count, 1)
        cursors = job.scan_state["table_cursors"]
        customer_cursor = next(
            value
            for key, value in cursors.items()
            if key.endswith(":customers")
        )
        self.assertEqual(customer_cursor, "2026-01-02T00:00:00")


if __name__ == "__main__":
    unittest.main()
