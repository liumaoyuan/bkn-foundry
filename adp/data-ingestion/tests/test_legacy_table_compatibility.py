# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import asyncio
import unittest
from datetime import UTC, datetime
from time import time_ns
from types import SimpleNamespace
from unittest.mock import patch

from fastapi import BackgroundTasks
from sqlalchemy import select
from starlette.requests import Request

from app.database import SessionLocal, init_database
from app.dataset_export_api import create_table_export
from app.dataset_table_api import (
    dataset_table_contract,
    dataset_table_records,
)
from app.dataset_table_service import (
    create_dataset_table_record,
    resolve_dataset_table,
)
from app.main import (
    create_table_quality_check,
    publish_dataset_table,
    run_full_quality_check,
)
from app.models import (
    DataQualityCheck,
    Dataset,
    DatasetAuditLog,
    DatasetExportTask,
    DatasetRecordSnapshot,
    DatasetTable,
    DatasetTablePublication,
    IngestionRun,
)
from app.record_storage import (
    drop_dedicated_table,
    insert_dedicated_records,
)
from app.schemas import DatasetExportCreate
from app.seed import seed_database


def _request() -> Request:
    return Request(
        {
            "type": "http",
            "method": "POST",
            "path": "/",
            "headers": [(b"authorization", b"Bearer test-token")],
            "state": {
                "caller": SimpleNamespace(subject="test-user"),
                "data_space_id": "default",
            },
        }
    )


class LegacyTableCompatibilityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()
        db = SessionLocal()
        try:
            seed_database(db)
        finally:
            db.close()

    def test_legacy_excel_table_supports_records_quality_export_and_publish(
        self,
    ) -> None:
        suffix = str(time_ns())
        db = SessionLocal()
        parent = Dataset(
            id=f"legacy-parent-{suffix[-12:]}",
            name=f"Legacy parent {suffix}",
            slug=f"legacy-parent-{suffix}",
            data_type="tabular",
            target_table="legacy_parent",
        )
        child = Dataset(
            id=f"legacy-child-{suffix[-12:]}",
            name=f"Legacy parent / Orders {suffix}",
            slug=f"legacy-child-{suffix}",
            data_type="tabular",
            target_table="orders",
            storage_mode="dedicated",
            source_metadata={
                "kind": "excel_sheet",
                "base_dataset_id": parent.id,
                "sheet_name": "Orders",
            },
        )
        physical_table = f"di_excel_legacy_{suffix[-12:]}"
        child.physical_table = physical_table
        try:
            db.add_all([parent, child])
            db.commit()
            table = create_dataset_table_record(
                db,
                dataset=parent,
                display_name="Orders",
                legacy_dataset_id=child.id,
                physical_table=physical_table,
                commit=True,
            )
            run = IngestionRun(
                dataset_id=child.id,
                table_id=table.id,
                template_code="tabular_standard",
                status="success",
                original_name="orders.xlsx",
                file_type="excel",
                fingerprint=f"fp-{suffix}",
                dedupe_fingerprint=f"dedupe-{suffix}",
                source_path="",
            )
            db.add(run)
            db.commit()
            db.refresh(run)
            insert_dedicated_records(
                db.get_bind(),
                physical_table,
                [
                    {
                        "id": f"record-{suffix[-12:]}",
                        "table_id": "",
                        "run_id": run.id,
                        "fingerprint": f"record-fp-{suffix}",
                        "record_key": "",
                        "data_type": "row",
                        "asset_path": "",
                        "row_index": 0,
                        "payload": {"id": 1, "name": "legacy"},
                        "created_at": datetime.now(UTC),
                    }
                ],
            )
            table = db.get(DatasetTable, table.id)
            table.record_count = 1
            db.commit()

            resolved, tables, error = resolve_dataset_table(
                db,
                dataset_id=child.id,
                table_id=table.id,
                create_default=False,
            )
            self.assertEqual(error, "")
            self.assertEqual(resolved.id, table.id)
            self.assertEqual([item.id for item in tables], [table.id])

            record_page = dataset_table_records(
                child.id,
                table.id,
                page=1,
                page_size=20,
                q=None,
                run_id=None,
                db=db,
            )
            self.assertEqual(record_page["total"], 1)
            self.assertEqual(record_page["table_id"], table.id)

            contract = dataset_table_contract(
                child.id,
                table.id,
                _request(),
                sample_size=10,
                db=db,
            )
            self.assertEqual(contract["table_id"], table.id)
            self.assertEqual(contract["table"]["dataset_id"], parent.id)

            quality = create_table_quality_check(
                child.id,
                table.id,
                _request(),
                BackgroundTasks(),
                db,
            )
            run_full_quality_check(quality["id"], child.id, "default")
            db.expire_all()
            check = db.get(DataQualityCheck, quality["id"])
            self.assertIsNotNone(check)
            self.assertEqual(check.status, "completed")
            self.assertEqual(
                db.get(DatasetTable, table.id).quality_status,
                "passed",
            )

            export = create_table_export(
                child.id,
                table.id,
                DatasetExportCreate(
                    export_format="jsonl",
                    include_history=False,
                    include_raw=False,
                ),
                _request(),
                BackgroundTasks(),
                db,
            )
            self.assertEqual(export["dataset_id"], child.id)
            self.assertEqual(export["table_ids"], [table.id])

            async def fake_sync(*_args, **_kwargs):
                return {
                    "catalog_id": "catalog-legacy",
                    "resource_id": "resource-legacy",
                    "discovery_started": False,
                }

            with (
                patch(
                    "app.main.resolve_data_space",
                    return_value=SimpleNamespace(id="default"),
                ),
                patch(
                    "app.main.sync_catalog_serialized",
                    side_effect=fake_sync,
                ),
            ):
                published = asyncio.run(
                    publish_dataset_table(
                        child.id,
                        table.id,
                        _request(),
                        db,
                    )
                )
            self.assertEqual(published["table_id"], table.id)
            publication = db.get(DatasetTablePublication, table.id)
            self.assertIsNotNone(publication)
            self.assertEqual(publication.status, "ready")
        finally:
            db.rollback()
            table_row = db.scalar(
                select(DatasetTable).where(
                    DatasetTable.legacy_dataset_id == child.id
                )
            )
            physical_table_name = (
                table_row.physical_table if table_row is not None else ""
            )
            if table_row is not None:
                db.query(DatasetTablePublication).filter(
                    DatasetTablePublication.table_id == table_row.id
                ).delete(synchronize_session=False)
                db.query(DatasetRecordSnapshot).filter(
                    DatasetRecordSnapshot.table_id == table_row.id
                ).delete(synchronize_session=False)
                db.query(DataQualityCheck).filter(
                    DataQualityCheck.dataset_id == child.id
                ).delete(synchronize_session=False)
                db.query(DatasetExportTask).filter(
                    DatasetExportTask.dataset_id == child.id
                ).delete(synchronize_session=False)
                db.query(DatasetAuditLog).filter(
                    DatasetAuditLog.dataset_id == child.id
                ).delete(synchronize_session=False)
                db.query(DatasetTable).filter(
                    DatasetTable.id == table_row.id
                ).delete(synchronize_session=False)
            db.query(IngestionRun).filter(
                IngestionRun.dataset_id == child.id
            ).delete(synchronize_session=False)
            db.query(Dataset).filter(
                Dataset.id.in_([parent.id, child.id])
            ).delete(synchronize_session=False)
            db.commit()
            if physical_table_name:
                drop_dedicated_table(
                    db.get_bind(),
                    physical_table_name,
                )
            db.close()


if __name__ == "__main__":
    unittest.main()
