# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import io
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from openpyxl import Workbook
from sqlalchemy import inspect, select

from app.auto_scan import AutoScanScheduler
from app.database import SessionLocal, init_database
from app.dataset_service import create_dataset_record
from app.dataset_table_service import tables_for_dataset
from app.models import (
    AutoScanJob,
    DataSource,
    Dataset,
    DatasetTable,
    IngestionRun,
)
from app.record_storage import (
    count_dedicated_records,
    sample_dedicated_records,
)
from app.seed import seed_database
from app.schemas import SourceRouteSpec
from app.source_routing import (
    create_source_routes,
    resolve_scan_target,
)
from app.structured_profile_service import create_structured_profile


def _workbook(path: Path) -> None:
    workbook = Workbook()
    workbook.remove(workbook.active)
    for name in ("Left", "Right"):
        sheet = workbook.create_sheet(name)
        sheet.append(["id", "value"])
        sheet.append([1, name])
    workbook.save(path)
    workbook.close()


class AutoScanTablesV2Test(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()
        db = SessionLocal()
        try:
            seed_database(db)
        finally:
            db.close()

    def _dataset(self, db, name: str):
        return create_dataset_record(
            db,
            name=f"{name} {uuid4().hex[:10]}",
            description="",
            data_type="mixed",
        )

    def test_local_folder_matches_tables_and_deletes_only_affected_source(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "orders.csv").write_text(
                "id,name\n1,alpha\n2,beta\n",
                encoding="utf-8",
            )
            (root / "orders_more.csv").write_text(
                "id,name\n3,gamma\n",
                encoding="utf-8",
            )
            (root / "suppliers.csv").write_text(
                "id,code\n1,S1\n",
                encoding="utf-8",
            )
            _workbook(root / "book.xlsx")
            db = SessionLocal()
            dataset = self._dataset(db, "Local table scan")
            dataset.upsert_keys = ["id"]
            db.commit()
            source = DataSource(
                name=f"Local source {uuid4().hex[:8]}",
                source_type="local_dir",
                config={"path": str(root)},
            )
            db.add(source)
            db.flush()
            job = AutoScanJob(
                name=f"Local job {uuid4().hex[:8]}",
                source_id=source.id,
                dataset_id=dataset.id,
                template_code="auto",
                scan_type="local",
                path=str(root),
                file_pattern="*",
                enabled=True,
            )
            db.add(job)
            db.commit()
            scheduler = AutoScanScheduler()
            with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
                scheduler._scan_local(db, job, source, "default")
            db.expire_all()
            tables = tables_for_dataset(db, dataset.id)
            by_name = {table.display_name: table for table in tables}
            self.assertEqual(
                {
                    table.display_name
                    for table in tables
                },
                {
                    "orders",
                    "orders_more",
                    "suppliers",
                    "book_Left",
                    "book_Right",
                },
            )

            self.assertEqual(
                count_dedicated_records(
                    db.get_bind(),
                    by_name["orders"].physical_table,
                ),
                2,
            )
            self.assertEqual(
                count_dedicated_records(
                    db.get_bind(),
                    by_name["orders_more"].physical_table,
                ),
                1,
            )
            self.assertEqual(
                count_dedicated_records(
                    db.get_bind(),
                    by_name["suppliers"].physical_table,
                ),
                1,
            )
            self.assertEqual(
                db.get(Dataset, dataset.id).record_count,
                6,
            )
            suppliers_version = by_name["suppliers"].current_version_number
            orders_version_before = by_name["orders"].current_version_number
            original_orders = sample_dedicated_records(
                db.get_bind(),
                by_name["orders"].physical_table,
                limit=10,
            )
            original_id_by_name = {
                str(item["payload"].get("name")): item["id"]
                for item in original_orders
            }
            self.assertIn("source_table_maps", job.scan_state)
            self.assertEqual(
                len(job.scan_state["table_ids"]),
                5,
            )

            (root / "orders.csv").write_text(
                "id,name\n1,alpha-updated\n2,beta\n",
                encoding="utf-8",
            )
            with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
                scheduler._scan_local(db, job, source, "default")
            db.expire_all()
            orders_updated = db.get(DatasetTable, by_name["orders"].id)
            updated_orders = sample_dedicated_records(
                db.get_bind(),
                orders_updated.physical_table,
                limit=10,
            )
            self.assertEqual(
                orders_updated.current_version_number,
                orders_version_before + 1,
            )
            self.assertEqual(
                {
                    str(item["payload"].get("name")): item["id"]
                    for item in updated_orders
                },
                {
                    "alpha-updated": original_id_by_name["alpha"],
                    "beta": original_id_by_name["beta"],
                },
            )
            orders_version_before_delete = (
                orders_updated.current_version_number
            )

            (root / "orders.csv").unlink()
            with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
                scheduler._scan_local(db, job, source, "default")
                db.expire_all()
                orders_before_confirm = db.get(
                    DatasetTable,
                    by_name["orders"].id,
                )
                self.assertEqual(
                    count_dedicated_records(
                        db.get_bind(),
                        orders_before_confirm.physical_table,
                    ),
                    2,
                )
                scheduler._scan_local(db, job, source, "default")
            db.expire_all()
            orders_after = db.get(DatasetTable, by_name["orders"].id)
            suppliers_after = db.get(DatasetTable, by_name["suppliers"].id)
            self.assertEqual(
                count_dedicated_records(
                    db.get_bind(),
                    orders_after.physical_table,
                ),
                0,
            )
            self.assertEqual(
                orders_after.current_version_number,
                orders_version_before_delete + 1,
            )
            self.assertEqual(
                suppliers_after.current_version_number,
                suppliers_version,
            )
            self.assertEqual(
                count_dedicated_records(
                    db.get_bind(),
                    suppliers_after.physical_table,
                ),
                1,
            )
            dataset_version_before_book_delete = db.get(
                Dataset,
                dataset.id,
            ).current_version_number
            left_version = db.get(
                DatasetTable,
                by_name["book_Left"].id,
            ).current_version_number
            right_version = db.get(
                DatasetTable,
                by_name["book_Right"].id,
            ).current_version_number
            (root / "book.xlsx").unlink()
            with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
                scheduler._scan_local(db, job, source, "default")
                scheduler._scan_local(db, job, source, "default")
            db.expire_all()
            book_left = db.get(DatasetTable, by_name["book_Left"].id)
            book_right = db.get(DatasetTable, by_name["book_Right"].id)
            self.assertEqual(
                book_left.current_version_number,
                left_version + 1,
            )
            self.assertEqual(
                book_right.current_version_number,
                right_version + 1,
            )
            self.assertEqual(
                db.get(Dataset, dataset.id).current_version_number,
                dataset_version_before_book_delete + 1,
            )
            db.close()

    def test_local_structured_scan_uses_profile_and_full_schema(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "records.xml").write_text(
                """
                <root>
                  <record><device_no>00001</device_no><value>A</value></record>
                  <record><device_no>00002</device_no><value>B</value><late>yes</late></record>
                </root>
                """,
                encoding="utf-8",
            )
            db = SessionLocal()
            try:
                dataset = self._dataset(db, "Structured local scan")
                dataset.data_type = "tabular"
                profile = create_structured_profile(
                    db,
                    space_id="default",
                    name=f"Local XML {uuid4().hex[:8]}",
                    description="",
                    config={
                        "format": "xml",
                        "record_path": "/root/record",
                        "identifier_fields": ["device_no"],
                    },
                    created_by="tester",
                )
                source = DataSource(
                    name=f"Structured local {uuid4().hex[:8]}",
                    source_type="local_dir",
                    config={"path": str(root)},
                )
                db.add(source)
                db.flush()
                job = AutoScanJob(
                    name=f"Structured run {uuid4().hex[:8]}",
                    source_id=source.id,
                    dataset_id=dataset.id,
                    template_code="structured_standard",
                    structured_profile_id=profile["id"],
                    structured_profile_version=1,
                    scan_type="local",
                    path=str(root),
                    file_pattern="*.xml",
                    enabled=True,
                )
                db.add(job)
                db.commit()
                with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
                    AutoScanScheduler()._scan_local(db, job, source, "default")
                db.expire_all()
                runs = list(
                    db.scalars(
                        select(IngestionRun).where(
                            IngestionRun.dataset_id == dataset.id,
                            IngestionRun.template_code
                            == "structured_standard",
                        )
                    ).all()
                )
                self.assertEqual(len(runs), 1)
                self.assertEqual(
                    runs[0].status,
                    "success",
                    runs[0].error_message,
                )
                self.assertEqual(
                    runs[0].structured_profile_id,
                    profile["id"],
                )
                table = db.get(DatasetTable, runs[0].table_id)
                self.assertIn(
                    "late",
                    {field["name"] for field in table.field_schema},
                )
                self.assertIn(
                    "late",
                    {
                        field["name"]
                        for field in runs[0].schema_snapshot["field_schema"]
                    },
                )
                db.refresh(job)
                self.assertEqual(
                    job.schema_snapshot["profile_id"],
                    profile["id"],
                )
            finally:
                db.close()

    def test_database_scan_uses_table_state_and_isolates_source_tables(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            source_path = Path(directory) / "source.db"
            connection = sqlite3.connect(source_path)
            try:
                connection.execute(
                    "CREATE TABLE customers "
                    "(id INTEGER PRIMARY KEY, value TEXT, updated_at TEXT)"
                )
                connection.execute(
                    "CREATE TABLE orders "
                    "(id INTEGER PRIMARY KEY, amount INTEGER, updated_at TEXT)"
                )
                connection.executemany(
                    "INSERT INTO customers VALUES (?, ?, ?)",
                    [
                        (1, "a", "2026-01-01"),
                        (2, "b", "2026-01-01"),
                    ],
                )
                connection.execute(
                    "INSERT INTO orders VALUES (1, 10, '2026-01-01')"
                )
                connection.commit()
            finally:
                connection.close()
            db = SessionLocal()
            dataset = self._dataset(db, "Database tables")
            source = DataSource(
                name=f"Database source {uuid4().hex[:8]}",
                source_type="mysql",
                config={
                    "query_mode": "table",
                    "table_names": ["customers", "orders"],
                },
            )
            db.add(source)
            db.flush()
            job = AutoScanJob(
                name=f"Database job {uuid4().hex[:8]}",
                source_id=source.id,
                dataset_id=dataset.id,
                template_code="auto",
                scan_type="database",
                enabled=True,
            )
            db.add(job)
            db.commit()
            source_url = f"sqlite+pysqlite:///{source_path.as_posix()}"
            scheduler = AutoScanScheduler()
            with patch("app.auto_scan.database_url", return_value=source_url):
                scheduler._scan_database(db, job, source, "default")
            db.expire_all()
            tables = tables_for_dataset(db, dataset.id)
            self.assertEqual(
                {table.display_name for table in tables},
                {"customers", "orders"},
            )
            self.assertFalse(job.scan_state.get("table_dataset_ids"))
            self.assertEqual(len(job.scan_state.get("table_ids") or []), 2)
            customers = next(
                table for table in tables
                if table.display_name == "customers"
            )
            orders = next(
                table for table in tables
                if table.display_name == "orders"
            )
            self.assertEqual(customers.upsert_keys, ["id"])
            self.assertEqual(orders.upsert_keys, ["id"])
            self.assertEqual(
                count_dedicated_records(
                    db.get_bind(),
                    customers.physical_table,
                ),
                2,
            )
            self.assertEqual(
                count_dedicated_records(
                    db.get_bind(),
                    orders.physical_table,
                ),
                1,
            )
            order_version = orders.current_version_number

            connection = sqlite3.connect(source_path)
            try:
                connection.execute(
                    "DELETE FROM customers WHERE id = 2"
                )
                connection.execute(
                    "UPDATE customers SET value = 'updated' WHERE id = 1"
                )
                connection.commit()
            finally:
                connection.close()
            with patch("app.auto_scan.database_url", return_value=source_url):
                scheduler._scan_database(db, job, source, "default")
            db.expire_all()
            customers = db.get(DatasetTable, customers.id)
            orders = db.get(DatasetTable, orders.id)
            self.assertEqual(
                count_dedicated_records(
                    db.get_bind(),
                    customers.physical_table,
                ),
                1,
            )
            self.assertEqual(customers.current_version_number, 2)
            self.assertEqual(orders.current_version_number, order_version)
            self.assertEqual(
                count_dedicated_records(
                    db.get_bind(),
                    orders.physical_table,
                ),
                1,
            )
            current_customers = sample_dedicated_records(
                db.get_bind(),
                customers.physical_table,
                limit=10,
            )
            self.assertEqual(
                current_customers[0]["payload"]["value"],
                "updated",
            )

            connection = sqlite3.connect(source_path)
            try:
                connection.execute(
                    "ALTER TABLE orders ADD COLUMN status TEXT"
                )
                connection.execute(
                    "UPDATE orders SET status = 'new' WHERE id = 1"
                )
                connection.commit()
            finally:
                connection.close()
            with patch("app.auto_scan.database_url", return_value=source_url):
                scheduler._scan_database(db, job, source, "default")
            db.expire_all()
            order_tables = [
                table
                for table in tables_for_dataset(db, dataset.id)
                if str(
                    (table.source_metadata or {}).get("source_identity")
                    or ""
                ).endswith("\0orders\0")
            ]
            self.assertEqual(len(order_tables), 2)
            self.assertTrue(
                any(
                    "status"
                    in {
                        field["name"]
                        for field in table.field_schema
                    }
                    for table in order_tables
                )
            )
            db.close()

    def test_route_target_table_is_validated_and_returned(self) -> None:
        db = SessionLocal()
        dataset = self._dataset(db, "Route target")
        tables = tables_for_dataset(db, dataset.id)
        default_table = tables[0]
        source = DataSource(
            name=f"Route source {uuid4().hex[:8]}",
            source_type="local_dir",
            config={"path": tempfile.gettempdir()},
        )
        db.add(source)
        db.flush()
        routes = create_source_routes(
            db,
            source=source,
            routes=[
                SourceRouteSpec(
                    match={"file_type": "csv"},
                    target_dataset_id=dataset.id,
                    target_table_id=default_table.id,
                    matching_strategy="fixed",
                    template_code="tabular_standard",
                )
            ],
        )
        self.assertEqual(routes[0].target_table_id, default_table.id)
        self.assertEqual(routes[0].matching_strategy, "fixed")
        job = AutoScanJob(
            name="target table job",
            source_id=source.id,
            dataset_id=dataset.id,
            target_table_id=default_table.id,
            routing_mode="single",
            template_code="tabular_standard",
            scan_type="local",
        )
        target = resolve_scan_target(
            db,
            job=job,
            file_type="csv",
            filename="a.csv",
        )
        self.assertEqual(target["target_table_id"], default_table.id)
        self.assertEqual(target["matching_strategy"], "fixed")
        db.close()


if __name__ == "__main__":
    unittest.main()
