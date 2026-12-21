# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from datetime import UTC, datetime
from pathlib import Path
import tempfile
from time import time_ns

from fastapi import HTTPException
from sqlalchemy import create_engine, inspect, select, text
from starlette.requests import Request

from app.database import (
    SessionLocal,
    _ensure_dataset_record_table_unique,
    init_database,
)
from app.dataset_table_service import (
    backfill_dataset_tables,
    create_dataset_table_record,
    delete_dataset_table,
    infer_table_field_schema,
    resolve_dataset_table,
    table_schema_signature,
)
from app.dataset_service import create_dataset_record
from app.main import dataset_schema, datasets as list_datasets, delete_dataset, overview
from app.models import (
    Dataset,
    DatasetRecord,
    DatasetTable,
    IngestionBatch,
    IngestionRun,
)
from app.record_storage import (
    drop_dedicated_table,
    ensure_record_table,
    insert_dedicated_records,
)
from app.seed import seed_database


class DatasetTableModelMigrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()
        db = SessionLocal()
        try:
            seed_database(db)
        finally:
            db.close()

    def test_backfill_creates_one_default_table_idempotently(self) -> None:
        suffix = str(time_ns())
        db = SessionLocal()
        table_name = f"di_records_migration_{suffix[-12:]}"
        try:
            dataset = Dataset(
                id=f"migration-{suffix[-20:]}",
                name=f"Migration {suffix}",
                slug=f"migration-{suffix}",
                data_type="tabular",
                target_table=f"migration_{suffix}",
                physical_table=table_name,
                storage_mode="dedicated",
            )
            db.add(dataset)
            db.commit()
            ensure_record_table(db.get_bind(), table_name)

            first = backfill_dataset_tables(db)
            second = backfill_dataset_tables(db)
            tables = list(
                db.scalars(
                    select(DatasetTable).where(
                        DatasetTable.dataset_id == dataset.id
                    )
                )
            )
            self.assertEqual(len(tables), 1)
            self.assertTrue(tables[0].is_default)
            self.assertEqual(tables[0].physical_table, table_name)
            self.assertGreaterEqual(first["tables_created"], 1)
            self.assertEqual(second["tables_created"], 0)
        finally:
            db.rollback()
            try:
                drop_dedicated_table(db.get_bind(), table_name)
            except Exception:
                pass
            dataset = db.get(Dataset, f"migration-{suffix[-20:]}")
            if dataset is not None:
                db.query(DatasetTable).filter(
                    DatasetTable.dataset_id == dataset.id
                ).delete(synchronize_session=False)
                db.delete(dataset)
                db.commit()
            db.close()

    def test_new_dataset_persists_default_table(self) -> None:
        suffix = str(time_ns())
        db = SessionLocal()
        dataset = None
        try:
            dataset = create_dataset_record(
                db,
                name=f"Default table {suffix}",
                description="",
                data_type="tabular",
            )
            table = db.scalar(
                select(DatasetTable).where(
                    DatasetTable.dataset_id == dataset.id,
                    DatasetTable.is_default.is_(True),
                )
            )
            self.assertIsNotNone(table)
            self.assertEqual(table.physical_table, dataset.physical_table)
            self.assertEqual(dataset.default_table_id, table.id)
            self.assertEqual(dataset.table_count, 1)
        finally:
            db.rollback()
            if dataset is not None:
                try:
                    drop_dedicated_table(
                        db.get_bind(),
                        dataset.physical_table,
                    )
                except Exception:
                    pass
                db.query(DatasetTable).filter(
                    DatasetTable.dataset_id == dataset.id
                ).delete(synchronize_session=False)
                db.query(Dataset).filter(
                    Dataset.id == dataset.id
                ).delete(synchronize_session=False)
                db.commit()
            db.close()

    def test_delete_dataset_with_ingestion_batch(self) -> None:
        suffix = str(time_ns())
        db = SessionLocal()
        dataset = None
        dataset_id = ""
        physical_table = ""
        try:
            dataset = create_dataset_record(
                db,
                name=f"Delete dataset {suffix}",
                description="",
                data_type="tabular",
            )
            batch = IngestionBatch(
                dataset_id=dataset.id,
                original_name="orders.csv",
                status="success",
            )
            db.add(batch)
            db.flush()
            run = IngestionRun(
                dataset_id=dataset.id,
                table_id=dataset.default_table_id,
                batch_id=batch.id,
                template_code="tabular_standard",
                status="success",
                original_name="orders.csv",
            )
            db.add(run)
            db.commit()
            dataset_id = dataset.id
            physical_table = dataset.physical_table
            batch_id = batch.id
            run_id = run.id

            request = Request(
                {
                    "type": "http",
                    "method": "DELETE",
                    "path": f"/api/datasets/{dataset_id}",
                    "headers": [],
                    "state": {},
                }
            )
            request.state.data_space_id = "default"
            response = delete_dataset(
                dataset_id,
                request,
                permanent=True,
                reason="测试彻底删除",
                confirm=True,
                db=db,
            )
            self.assertEqual(response.status_code, 204)
            db.expire_all()
            self.assertIsNone(db.get(Dataset, dataset_id))
            self.assertIsNone(db.get(IngestionBatch, batch_id))
            self.assertIsNone(db.get(IngestionRun, run_id))
        finally:
            db.rollback()
            if dataset_id and db.get(Dataset, dataset_id) is not None:
                try:
                    drop_dedicated_table(
                        db.get_bind(),
                        physical_table,
                    )
                except Exception:
                    pass
                db.query(DatasetTable).filter(
                    DatasetTable.dataset_id == dataset_id
                ).delete(synchronize_session=False)
                db.query(Dataset).filter(
                    Dataset.id == dataset_id
                ).delete(synchronize_session=False)
                db.commit()
            db.close()

    def test_legacy_excel_child_maps_to_parent_table_and_old_id(self) -> None:
        suffix = str(time_ns())
        db = SessionLocal()
        before_overview_records = overview(db)["records"]
        parent_id = f"parent-{suffix[-20:]}"
        child_id = f"child-{suffix[-20:]}"
        child_physical = f"di_excel_legacy_{suffix[-12:]}"
        try:
            parent = Dataset(
                id=parent_id,
                name=f"Excel parent {suffix}",
                slug=f"excel-parent-{suffix}",
                data_type="tabular",
                target_table="excel_parent",
            )
            child = Dataset(
                id=child_id,
                name=f"Excel parent / Orders {suffix}",
                slug=f"excel-child-{suffix}",
                data_type="tabular",
                target_table="orders",
                physical_table=child_physical,
                storage_mode="dedicated",
                source_metadata={
                    "kind": "excel_sheet",
                    "base_dataset_id": parent_id,
                    "sheet_name": "Orders",
                    "workbook_name": "orders.xlsx",
                },
            )
            db.add_all([parent, child])
            db.commit()
            ensure_record_table(db.get_bind(), child_physical)
            run = IngestionRun(
                dataset_id=child_id,
                template_code="tabular_standard",
                status="success",
                original_name="orders.xlsx",
                file_type="excel",
                fingerprint=f"fp-{suffix}",
                dedupe_fingerprint=f"dedupe-{suffix}",
                source_path="",
            )
            db.add(run)
            db.flush()
            db.add(
                DatasetRecord(
                    dataset_id=child_id,
                    run_id=run.id,
                    fingerprint=f"record-{suffix}",
                    data_type="row",
                    payload={"id": 1},
                )
            )
            db.commit()
            insert_dedicated_records(
                db.get_bind(),
                child_physical,
                [
                    {
                        "id": f"legacy-{suffix[-12:]}",
                        "table_id": "",
                        "run_id": run.id,
                        "fingerprint": f"legacy-fp-{suffix}",
                        "record_key": "",
                        "data_type": "row",
                        "asset_path": "",
                        "row_index": 0,
                        "payload": {"id": 1},
                        "created_at": datetime.now(UTC),
                    }
                ],
            )

            backfill_dataset_tables(db)
            db.expire_all()
            alias = db.scalar(
                select(DatasetTable).where(
                    DatasetTable.legacy_dataset_id == child_id
                )
            )
            self.assertIsNotNone(alias)
            self.assertEqual(alias.dataset_id, parent_id)
            self.assertEqual(alias.physical_table, child_physical)
            self.assertEqual(alias.record_count, 1)
            self.assertEqual(db.get(Dataset, parent_id).record_count, 1)
            self.assertEqual(db.get(Dataset, child_id).record_count, 1)
            self.assertEqual(overview(db)["records"], before_overview_records + 1)
            visible = list_datasets(
                q=str(suffix),
                targetable=False,
                db=db,
            )
            self.assertEqual([item.id for item in visible], [parent_id])
            resolved, _, error = resolve_dataset_table(
                db,
                dataset_id=child_id,
                create_default=False,
            )
            self.assertEqual(error, "")
            self.assertEqual(resolved.id, alias.id)
            stored_run = db.get(IngestionRun, run.id)
            self.assertEqual(stored_run.table_id, alias.id)
            stored_record = db.scalar(
                select(DatasetRecord).where(
                    DatasetRecord.run_id == run.id
                )
            )
            self.assertEqual(stored_record.table_id, alias.id)
        finally:
            db.rollback()
            try:
                db.query(DatasetRecord).filter(
                    DatasetRecord.dataset_id.in_([parent_id, child_id])
                ).delete(synchronize_session=False)
                db.query(IngestionRun).filter(
                    IngestionRun.dataset_id.in_([parent_id, child_id])
                ).delete(synchronize_session=False)
                db.query(DatasetTable).filter(
                    DatasetTable.dataset_id.in_([parent_id, child_id])
                ).delete(synchronize_session=False)
                db.query(Dataset).filter(
                    Dataset.id.in_([parent_id, child_id])
                ).delete(synchronize_session=False)
                db.commit()
                drop_dedicated_table(db.get_bind(), child_physical)
            except Exception:
                db.rollback()
            db.close()

    def test_schema_signature_ignores_column_order_but_not_types(self) -> None:
        first_fields = infer_table_field_schema(
            ["name", "id"],
            [{"name": "alpha", "id": 1}],
            primary_keys=["id"],
        )
        second_fields = infer_table_field_schema(
            ["id", "name"],
            [{"id": 1, "name": "alpha"}],
            primary_keys=["id"],
        )
        changed_fields = infer_table_field_schema(
            ["id", "name"],
            [{"id": {"nested": 1}, "name": "alpha"}],
            primary_keys=["id"],
        )
        first_signature = table_schema_signature(
            first_fields,
            table_type="tabular",
        )
        second_signature = table_schema_signature(
            second_fields,
            table_type="tabular",
        )
        changed_signature = table_schema_signature(
            changed_fields,
            table_type="tabular",
        )
        self.assertEqual(first_signature, second_signature)
        self.assertNotEqual(first_signature, changed_signature)

    def test_same_fingerprint_is_allowed_in_two_tables_and_delete_is_isolated(self) -> None:
        suffix = str(time_ns())
        db = SessionLocal()
        dataset = Dataset(
            id=f"multi-{suffix[-20:]}",
            name=f"Multi table {suffix}",
            slug=f"multi-table-{suffix}",
            data_type="tabular",
            target_table="multi_table",
        )
        try:
            db.add(dataset)
            db.commit()
            first = create_dataset_table_record(
                db,
                dataset=dataset,
                display_name="Orders",
                table_type="tabular",
            )
            second = create_dataset_table_record(
                db,
                dataset=dataset,
                display_name="Items",
                table_type="tabular",
            )
            run = IngestionRun(
                dataset_id=dataset.id,
                table_id=first.id,
                template_code="tabular_standard",
                status="success",
                original_name="orders.xlsx",
                file_type="excel",
                fingerprint=f"file-{suffix}",
                dedupe_fingerprint=f"dedupe-{suffix}",
                source_path="",
            )
            db.add(run)
            db.flush()
            db.add_all(
                [
                    DatasetRecord(
                        dataset_id=dataset.id,
                        table_id=first.id,
                        run_id=run.id,
                        fingerprint="same-fingerprint",
                        data_type="row",
                        payload={"id": 1},
                    ),
                    DatasetRecord(
                        dataset_id=dataset.id,
                        table_id=second.id,
                        run_id=run.id,
                        fingerprint="same-fingerprint",
                        data_type="row",
                        payload={"id": 1},
                    ),
                ]
            )
            db.commit()
            record_ids = {
                first.id: f"first-{suffix[-12:]}",
                second.id: f"second-{suffix[-12:]}",
            }
            created_at = run.created_at
            for table in (first, second):
                insert_dedicated_records(
                    db.get_bind(),
                    table.physical_table,
                    [
                        {
                            "id": record_ids[table.id],
                            "table_id": table.id,
                            "run_id": run.id,
                            "fingerprint": "same-fingerprint",
                            "record_key": "",
                            "data_type": "row",
                            "asset_path": "",
                            "row_index": 0,
                            "payload": {"id": 1},
                            "created_at": created_at,
                        }
                    ],
                )
            first_physical = first.physical_table
            second_physical = second.physical_table
            second_record_id = db.scalar(
                select(DatasetRecord.id).where(
                    DatasetRecord.table_id == second.id
                )
            )
            delete_dataset_table(db, first)
            db.commit()
            self.assertFalse(
                inspect(db.get_bind()).has_table(first_physical)
            )
            self.assertTrue(
                inspect(db.get_bind()).has_table(second_physical)
            )
            self.assertEqual(
                db.scalar(
                    select(DatasetTable.id).where(DatasetTable.id == second.id)
                ),
                second.id,
            )
            self.assertEqual(
                db.scalar(
                    select(DatasetRecord.id).where(
                        DatasetRecord.table_id == second.id
                    )
                ),
                second_record_id,
            )
        finally:
            db.rollback()
            try:
                tables = list(
                    db.scalars(
                        select(DatasetTable).where(
                            DatasetTable.dataset_id == dataset.id
                        )
                    )
                )
                for table in tables:
                    drop_dedicated_table(db.get_bind(), table.physical_table)
                db.query(DatasetRecord).filter(
                    DatasetRecord.dataset_id == dataset.id
                ).delete(synchronize_session=False)
                db.query(IngestionRun).filter(
                    IngestionRun.dataset_id == dataset.id
                ).delete(synchronize_session=False)
                db.query(DatasetTable).filter(
                    DatasetTable.dataset_id == dataset.id
                ).delete(synchronize_session=False)
                db.query(Dataset).filter(Dataset.id == dataset.id).delete(
                    synchronize_session=False
                )
                db.commit()
            except Exception:
                db.rollback()
            db.close()

    def test_legacy_dataset_endpoint_refuses_ambiguous_multi_table_read(self) -> None:
        suffix = str(time_ns())
        db = SessionLocal()
        dataset = Dataset(
            id=f"ambig-{suffix[-20:]}",
            name=f"Ambiguous {suffix}",
            slug=f"ambiguous-{suffix}",
            data_type="tabular",
            target_table="ambiguous",
        )
        try:
            db.add(dataset)
            db.commit()
            create_dataset_table_record(
                db,
                dataset=dataset,
                display_name="Orders",
            )
            create_dataset_table_record(
                db,
                dataset=dataset,
                display_name="Items",
            )
            db.commit()
            with self.assertRaises(HTTPException) as context:
                dataset_schema(dataset.id, sample_size=10, db=db)
            self.assertEqual(context.exception.status_code, 409)
            self.assertEqual(
                len(context.exception.detail["tables"]),
                2,
            )
        finally:
            db.rollback()
            try:
                for table in db.scalars(
                    select(DatasetTable).where(
                        DatasetTable.dataset_id == dataset.id
                    )
                ):
                    drop_dedicated_table(db.get_bind(), table.physical_table)
                db.query(DatasetTable).filter(
                    DatasetTable.dataset_id == dataset.id
                ).delete(synchronize_session=False)
                db.query(Dataset).filter(Dataset.id == dataset.id).delete(
                    synchronize_session=False
                )
                db.commit()
            except Exception:
                db.rollback()
            db.close()

    def test_sqlite_legacy_unique_constraint_is_rebuilt_without_data_loss(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as directory:
            database_path = Path(directory) / "legacy.db"
            engine = create_engine(
                f"sqlite+pysqlite:///{database_path.as_posix()}"
            )
            try:
                with engine.begin() as connection:
                    connection.execute(
                        text(
                            "CREATE TABLE dataset_records ("
                            "id VARCHAR(32) PRIMARY KEY, "
                            "dataset_id VARCHAR(32) NOT NULL, "
                            "run_id VARCHAR(32) NOT NULL, "
                            "fingerprint VARCHAR(96) NOT NULL, "
                            "record_key VARCHAR(96) NOT NULL DEFAULT '', "
                            "data_type VARCHAR(32) NOT NULL, "
                            "payload TEXT NOT NULL, "
                            "asset_path TEXT NOT NULL, "
                            "source_id VARCHAR(32) NULL, "
                            "source_object VARCHAR(255) NOT NULL DEFAULT '', "
                            "source_locator TEXT NULL, "
                            "created_at DATETIME NOT NULL, "
                            "CONSTRAINT uq_dataset_record_fingerprint "
                            "UNIQUE (dataset_id, fingerprint)"
                            ")"
                        )
                    )
                    connection.execute(
                        text(
                            "INSERT INTO dataset_records "
                            "(id, dataset_id, run_id, fingerprint, record_key, "
                            "data_type, payload, asset_path, source_id, source_object, "
                            "source_locator, created_at) VALUES "
                            "('record-1', 'dataset-1', 'run-1', 'fingerprint-1', '', "
                            "'row', '{}', '', NULL, '', '{}', :created_at)"
                        ),
                        {"created_at": datetime.now(UTC)},
                    )
                _ensure_dataset_record_table_unique(engine)
                inspector = inspect(engine)
                unique_columns = {
                    tuple(item.get("column_names") or ())
                    for item in inspector.get_unique_constraints("dataset_records")
                }
                unique_columns.update(
                    tuple(item.get("column_names") or ())
                    for item in inspector.get_indexes("dataset_records")
                    if item.get("unique")
                )
                self.assertIn(
                    ("dataset_id", "table_id", "fingerprint"),
                    unique_columns,
                )
                self.assertNotIn(
                    ("dataset_id", "fingerprint"),
                    unique_columns,
                )
                with engine.connect() as connection:
                    self.assertEqual(
                        connection.scalar(
                            text("SELECT COUNT(*) FROM dataset_records")
                        ),
                        1,
                    )
            finally:
                engine.dispose()


if __name__ == "__main__":
    unittest.main()
