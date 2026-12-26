# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import asyncio
import io
import json
import time
import unittest
from time import time_ns

from fastapi import BackgroundTasks, UploadFile
from sqlalchemy import func, select
from starlette.requests import Request

from app.database import SessionLocal, init_database
from app.main import create_run
from app.models import (
    BulkBatchItem,
    Dataset,
    DatasetRecord,
    DatasetTable,
    IngestionRun,
)
from app.pipeline import run_pipeline
from app.seed import seed_database
from app.structured_profile_service import create_structured_profile
from app.storage import storage


def _request() -> Request:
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
    return request


def _xml(records: list[str]) -> bytes:
    return (
        '<?xml version="1.0" encoding="utf-8"?>'
        "<root>"
        + "".join(records)
        + "</root>"
    ).encode("utf-8")


def _wait_for_run(db, run_id: str) -> IngestionRun:
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        db.expire_all()
        run = db.get(IngestionRun, run_id)
        if run is not None and run.status in {
            "success",
            "success_with_warnings",
            "failed",
            "cancelled",
        }:
            return run
        time.sleep(0.05)
    raise AssertionError(f"入库任务在超时前未结束：{run_id}")


class StructuredPipelineIntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()
        storage.ensure_ready()
        db = SessionLocal()
        try:
            seed_database(db)
        finally:
            db.close()

    def test_full_file_schema_evolves_one_table_and_pins_profile(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Structured schema evolution {suffix}",
                slug=f"structured-schema-{suffix}",
                description="",
                data_type="tabular",
                target_table="structured_schema",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            profile = create_structured_profile(
                db,
                space_id="default",
                name=f"XML schema profile {suffix}",
                description="",
                config={
                    "format": "xml",
                    "record_path": "/root/record",
                    "identifier_fields": ["device_no"],
                    "collection_paths": ["tags/tag"],
                    "primary_key": ["device_no"],
                },
                created_by="tester",
            )
            db.commit()

            records_one = [
                (
                    f"<record><device_no>{index:05d}</device_no>"
                    f"<amount>{index}</amount>"
                    f"<tags><tag code=\"A\"/></tags>"
                    + (
                        "<late_field>after-preview</late_field>"
                        if index == 21
                        else ""
                    )
                    + "</record>"
                )
                for index in range(1, 22)
            ]
            first = asyncio.run(
                create_run(
                    background_tasks=BackgroundTasks(),
                    request=_request(),
                    file=UploadFile(
                        filename="first.xml",
                        file=io.BytesIO(_xml(records_one)),
                    ),
                    dataset_id=dataset.id,
                    template_code="structured_standard",
                    source_id=None,
                    structured_profile_id=profile["id"],
                    structured_profile_version=1,
                    db=db,
                )
            )
            first_run = _wait_for_run(db, first["id"])
            self.assertEqual(first_run.status, "success", first_run.error_message)
            row_validate = next(
                stage
                for stage in first_run.stages
                if stage.stage_key == "row_validate"
            )
            self.assertEqual(row_validate.error_message, "")
            self.assertEqual(first_run.structured_profile_id, profile["id"])
            self.assertEqual(first_run.structured_profile_version, 1)
            bulk_item = db.get(BulkBatchItem, first_run.bulk_item_id)
            self.assertIsNotNone(bulk_item)
            self.assertGreaterEqual(
                int(
                    (bulk_item.checkpoint or {}).get(
                        "structured_committed_segments"
                    )
                    or 0
                ),
                1,
            )
            self.assertEqual(
                (bulk_item.checkpoint or {}).get(
                    "structured_checkpoint_kind"
                ),
                "completed_normalized_segment_index",
            )
            self.assertIn(
                "late_field",
                {
                    item["name"]
                    for item in first_run.schema_snapshot["field_schema"]
                },
            )
            first_table = db.get(DatasetTable, first_run.table_id)
            self.assertIsNotNone(first_table)
            self.assertIn(
                "late_field",
                {
                    item["name"]
                    for item in first_table.field_schema
                },
            )

            second_content = _xml(
                [
                    "<record><device_no>00022</device_no>"
                    "<amount>22.5</amount>"
                    "<tags><tag code=\"B\"/><tag code=\"C\"/></tags>"
                    "<second_file_field>new</second_file_field></record>",
                    "<record><device_no>00023</device_no>"
                    "<amount>23</amount><tags/></record>",
                ]
            )
            second = asyncio.run(
                create_run(
                    background_tasks=BackgroundTasks(),
                    request=_request(),
                    file=UploadFile(
                        filename="second.xml",
                        file=io.BytesIO(second_content),
                    ),
                    dataset_id=dataset.id,
                    template_code="structured_standard",
                    source_id=None,
                    structured_profile_id=profile["id"],
                    structured_profile_version=1,
                    db=db,
                )
            )
            second_run = _wait_for_run(db, second["id"])
            self.assertEqual(second_run.status, "success", second_run.error_message)
            self.assertEqual(second_run.table_id, first_table.id)
            self.assertEqual(
                db.scalar(
                    select(func.count(DatasetTable.id)).where(
                        DatasetTable.dataset_id == dataset.id
                    )
                ),
                1,
            )
            evolved = db.get(DatasetTable, first_table.id)
            self.assertIn(
                "second_file_field",
                {
                    item["name"]
                    for item in evolved.field_schema
                },
            )
            record_count = db.scalar(
                select(func.count(DatasetRecord.id)).where(
                    DatasetRecord.dataset_id == dataset.id
                )
            )
            self.assertEqual(
                record_count,
                23,
                {
                    "first_inserted": first_run.inserted_count,
                    "second_inserted": second_run.inserted_count,
                    "second_duplicates": second_run.duplicate_count,
                    "second_fetched": second_run.fetched_count,
                    "first_error": first_run.error_message,
                    "second_error": second_run.error_message,
                    "second_quality": second_run.quality_metadata,
                },
            )
            device_field = next(
                item
                for item in evolved.field_schema
                if item["name"] == "device_no"
            )
            self.assertEqual(device_field["data_type"], "string")
        finally:
            db.close()

    def test_all_invalid_jsonl_fails_the_ingestion_run(self) -> None:
        db = SessionLocal()
        try:
            suffix = str(time_ns())
            dataset = Dataset(
                name=f"Structured invalid JSONL {suffix}",
                slug=f"structured-invalid-jsonl-{suffix}",
                description="",
                data_type="tabular",
                target_table="structured_invalid_jsonl",
            )
            db.add(dataset)
            db.commit()
            db.refresh(dataset)
            created = asyncio.run(
                create_run(
                    background_tasks=BackgroundTasks(),
                    request=_request(),
                    file=UploadFile(
                        filename="all-invalid.jsonl",
                        file=io.BytesIO(
                            b'{"id":\n'
                            b'["not-an-object"]\n'
                        ),
                    ),
                    dataset_id=dataset.id,
                    template_code="structured_standard",
                    source_id=None,
                    db=db,
                )
            )
            failed_run = _wait_for_run(db, created["id"])
            self.assertEqual(failed_run.status, "failed")
            self.assertIn("所有结构化记录均未通过", failed_run.error_message)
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


if __name__ == "__main__":
    unittest.main()

