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
from uuid import uuid4

from openpyxl import Workbook
from PIL import Image
from sqlalchemy import inspect, select

from app.database import SessionLocal, init_database
from app.dataset_service import create_dataset_record, prepare_excel_sheet_runs
from app.dataset_table_service import (
    match_or_create_dataset_table,
    table_schema_signature,
)
from app.file_inspector import (
    MULTI_SHEET_INFORMATIONAL_WARNING,
    inspect_file,
)
from app.ingestion_service import (
    create_ingestion_run,
    find_duplicate_ingestion_run,
    repair_excel_sheet_informational_warnings,
)
from app.main import download_cleaning_rejected
from app.models import (
    Dataset,
    DatasetRecordRevision,
    DatasetRecordSnapshot,
    DatasetTable,
    IngestionBatch,
    IngestionRun,
    StageRun,
)
from app.pipeline import run_pipeline
from app.record_storage import (
    count_dedicated_records,
    sample_dedicated_records,
)
from app.seed import seed_database
from app.structured_ingestion import inspect_structured_file
from app.table_record_service import current_table_records, load_version_snapshot
from app.table_record_service import (
    write_table_records as write_table_records_original,
)
from app.version_service import (
    restore_preview,
    restore_table_version,
    update_table_records,
)


def _workbook_bytes(
    sheets: dict[str, list[list[object]]],
) -> bytes:
    workbook = Workbook()
    workbook.remove(workbook.active)
    for name, rows in sheets.items():
        sheet = workbook.create_sheet(name)
        for row in rows:
            sheet.append(row)
    output = io.BytesIO()
    workbook.save(output)
    workbook.close()
    return output.getvalue()


class TableIngestionV2Test(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()
        db = SessionLocal()
        try:
            seed_database(db)
        finally:
            db.close()

    def _dataset(
        self,
        *,
        name: str,
        upsert_keys: list[str] | None = None,
    ):
        db = SessionLocal()
        dataset = create_dataset_record(
            db,
            name=f"{name} {uuid4().hex[:10]}",
            description="",
            data_type="mixed",
            upsert_keys=upsert_keys or [],
        )
        return db, dataset

    def _ingest(
        self,
        db,
        dataset,
        *,
        filename: str,
        content: bytes,
        template_code: str = "tabular_standard",
        cleaning_rules: dict | None = None,
    ) -> tuple[DatasetTable, IngestionRun]:
        inspection = inspect_file(filename, content)
        table, _, _ = match_or_create_dataset_table(
            db,
            dataset=dataset,
            inspection=inspection,
            filename=filename,
            template_code=template_code,
            source_object=filename,
            ambiguous_policy="first",
        )
        run = create_ingestion_run(
            db,
            filename=filename,
            content=content,
            dataset_id=dataset.id,
            table_id=table.id,
            template_code=template_code,
            source_object=filename,
            source_context={
                "kind": "file",
                "filename": filename,
                "table_id": table.id,
                "cleaning_rules": cleaning_rules or {},
            },
            inspection_override=inspection,
        )
        run_pipeline(run.id, "default")
        db.expire_all()
        return db.get(DatasetTable, table.id), db.get(IngestionRun, run.id)

    def test_retry_reuses_empty_table_for_same_source(self) -> None:
        db, dataset = self._dataset(name="Failed retry table")
        filename = "warships.csv"
        first_inspection = inspect_file(
            filename,
            b"id,length\nS18,64.41\xe5\x85\xac\xe5\xb0\xba\n",
        )
        first_table, first_action, _ = match_or_create_dataset_table(
            db,
            dataset=dataset,
            inspection=first_inspection,
            filename=filename,
            template_code="tabular_standard",
            source_object=filename,
        )
        db.commit()

        self.assertIn(first_action, {"create", "reuse"})
        self.assertEqual(first_table.record_count, 0)

        retry_inspection = inspect_file(
            filename,
            b"id,length,length_text\nS18,64.41,64.41\xe5\x85\xac\xe5\xb0\xba\n",
        )
        retry_table, retry_action, reason = match_or_create_dataset_table(
            db,
            dataset=dataset,
            inspection=retry_inspection,
            filename=filename,
            template_code="tabular_standard",
            source_object=filename,
        )
        db.commit()

        self.assertEqual(retry_action, "reuse")
        self.assertEqual(retry_table.id, first_table.id)
        self.assertIn("空表", reason)
        tables = db.scalars(
            select(DatasetTable).where(DatasetTable.dataset_id == dataset.id)
        ).all()
        self.assertEqual(len(tables), 1)

        retry_table.record_count = 1
        db.commit()
        new_table, new_action, _ = match_or_create_dataset_table(
            db,
            dataset=dataset,
            inspection=retry_inspection,
            filename=filename,
            template_code="tabular_standard",
            source_object=filename,
        )
        self.assertEqual(new_action, "create")
        self.assertNotEqual(new_table.id, retry_table.id)
        db.commit()
        db.close()

    def test_multi_sheet_creates_tables_in_one_dataset_and_isolates_versions(
        self,
    ) -> None:
        db, dataset = self._dataset(name="Excel multi table")
        first_content = _workbook_bytes(
            {
                "Orders": [["id", "value"], [1, "a"], [2, "b"]],
                "Items": [["id", "value"], [10, "x"], [11, "y"]],
            }
        )
        plans = prepare_excel_sheet_runs(
            db,
            base_dataset=dataset,
            filename="workbook.xlsx",
            content=first_content,
            template_code="tabular_standard",
            source_id=None,
            space_id="default",
        )
        self.assertEqual(len(plans), 2)
        self.assertEqual({plan.dataset.id for plan in plans}, {dataset.id})
        self.assertEqual(len({plan.table.id for plan in plans}), 2)
        self.assertEqual(len({plan.table.physical_table for plan in plans}), 2)
        self.assertEqual(len({plan.run.batch_id for plan in plans}), 1)
        for plan in plans:
            run_pipeline(plan.run.id, "default")
        db.expire_all()
        orders_table = next(
            plan.table for plan in plans
            if plan.table.source_metadata.get("sheet_name") == "Orders"
        )
        items_table = next(
            plan.table for plan in plans
            if plan.table.source_metadata.get("sheet_name") == "Items"
        )
        self.assertEqual(
            count_dedicated_records(
                db.get_bind(),
                orders_table.physical_table,
            ),
            2,
        )
        self.assertEqual(
            count_dedicated_records(
                db.get_bind(),
                items_table.physical_table,
            ),
            2,
        )
        orders_run = db.get(IngestionRun, plans[0].run.id)
        items_run = db.get(IngestionRun, plans[1].run.id)
        self.assertEqual(orders_run.version_number, 1)
        self.assertEqual(items_run.version_number, 1)
        for sheet_run in (orders_run, items_run):
            self.assertEqual(sheet_run.status, "success")
            self.assertEqual(sheet_run.extraction_status, "success")
            self.assertEqual(
                list((sheet_run.quality_metadata or {}).get("warnings") or []),
                [],
            )

        repeated = prepare_excel_sheet_runs(
            db,
            base_dataset=dataset,
            filename="workbook.xlsx",
            content=first_content,
            template_code="tabular_standard",
            source_id=None,
            space_id="default",
        )
        self.assertTrue(all(plan.duplicate for plan in repeated))

        changed_content = _workbook_bytes(
            {
                "Orders": [["id", "value"], [1, "changed"], [2, "b"]],
                "Items": [["id", "value"], [10, "x"], [11, "y"]],
            }
        )
        changed_plans = prepare_excel_sheet_runs(
            db,
            base_dataset=dataset,
            filename="workbook.xlsx",
            content=changed_content,
            template_code="tabular_standard",
            source_id=None,
            space_id="default",
        )
        changed_by_sheet = {
            str(
                (
                    plan.table.source_metadata
                    if plan.table is not None
                    else {}
                ).get("sheet_name")
                or ""
            ): plan
            for plan in changed_plans
        }
        self.assertFalse(changed_by_sheet["Orders"].duplicate)
        self.assertNotEqual(
            changed_by_sheet["Orders"].table.id,
            orders_table.id,
        )
        self.assertTrue(changed_by_sheet["Items"].duplicate)
        self.assertEqual(
            changed_by_sheet["Items"].table.id,
            items_table.id,
        )
        for plan in changed_plans:
            if not plan.duplicate:
                run_pipeline(plan.run.id, "default")
        db.expire_all()
        orders = db.get(DatasetTable, orders_table.id)
        items = db.get(DatasetTable, items_table.id)
        self.assertEqual(orders.current_version_number, 1)
        self.assertEqual(items.current_version_number, 1)
        self.assertEqual(
            db.get(
                DatasetTable,
                changed_by_sheet["Orders"].table.id,
            ).current_version_number,
            1,
        )
        self.assertEqual(db.get(Dataset, dataset.id).current_version_number, 2)
        db.close()

    def test_repair_removes_workbook_notice_from_sheet_tasks(self) -> None:
        db, dataset = self._dataset(name="Excel sheet warning repair")
        content = _workbook_bytes(
            {
                "Orders": [["id", "value"], [1, "a"]],
                "Items": [["id", "value"], [2, "b"]],
            }
        )
        clean_run = create_ingestion_run(
            db,
            filename="repair.xlsx",
            content=content,
            dataset_id=dataset.id,
            template_code="tabular_standard",
            source_context={
                "sheet_mode": "table",
                "sheet_name": "Orders",
                "sheet_names": ["Orders"],
            },
        )
        clean_run.status = "success"
        clean_run.extraction_status = "warning"
        clean_run.quality_metadata = {
            "extraction_status": "warning",
            "warnings": [MULTI_SHEET_INFORMATIONAL_WARNING],
            "cleaning": {"rejected_count": 0},
        }
        clean_validate = db.scalar(
            select(StageRun).where(
                StageRun.run_id == clean_run.id,
                StageRun.stage_key == "validate",
            )
        )
        clean_validate.status = "warning"
        clean_validate.summary = {
            "warnings": [MULTI_SHEET_INFORMATIONAL_WARNING],
        }
        clean_validate.logs = [MULTI_SHEET_INFORMATIONAL_WARNING]

        real_warning_run = create_ingestion_run(
            db,
            filename="repair.xlsx",
            content=content,
            dataset_id=dataset.id,
            template_code="tabular_standard",
            source_context={
                "sheet_mode": "table",
                "sheet_name": "Items",
                "sheet_names": ["Items"],
            },
        )
        real_warning_run.status = "success"
        real_warning_run.extraction_status = "warning"
        real_warning_run.quality_metadata = {
            "extraction_status": "warning",
            "warnings": [
                MULTI_SHEET_INFORMATIONAL_WARNING,
                "工作表为空或未检测到表头。",
            ],
            "cleaning": {"rejected_count": 0},
        }
        db.commit()

        repaired = repair_excel_sheet_informational_warnings(db)
        db.expire_all()

        self.assertGreaterEqual(repaired, 2)
        clean_result = db.get(IngestionRun, clean_run.id)
        self.assertEqual(clean_result.extraction_status, "success")
        self.assertEqual(
            (clean_result.quality_metadata or {}).get("warnings"),
            [],
        )
        clean_stage = db.scalar(
            select(StageRun).where(
                StageRun.run_id == clean_run.id,
                StageRun.stage_key == "validate",
            )
        )
        self.assertEqual(clean_stage.status, "success")
        self.assertEqual(clean_stage.logs, ["文件格式与内容校验通过。"])

        real_result = db.get(IngestionRun, real_warning_run.id)
        self.assertEqual(real_result.extraction_status, "warning")
        self.assertEqual(
            (real_result.quality_metadata or {}).get("warnings"),
            ["工作表为空或未检测到表头。"],
        )
        db.close()

    def test_csv_matches_schema_reuses_table_and_dedupes_file(self) -> None:
        db, dataset = self._dataset(name="CSV schema match")
        table_one, run_one = self._ingest(
            db,
            dataset,
            filename="orders-a.csv",
            content=b"id,name\n1,alpha\n",
        )
        table_two, run_two = self._ingest(
            db,
            dataset,
            filename="orders-a.csv",
            content=b"id,name\n1,beta\n",
        )
        table_three, run_three = self._ingest(
            db,
            dataset,
            filename="orders-c.csv",
            content=b"id,amount\n3,10.5\n",
        )
        self.assertNotEqual(table_one.id, table_two.id)
        self.assertNotEqual(table_one.id, table_three.id)
        self.assertNotEqual(
            table_one.physical_table,
            table_three.physical_table,
        )
        self.assertEqual(run_one.version_number, 1)
        self.assertEqual(run_two.version_number, 1)
        self.assertEqual(table_one.current_version_number, 1)
        self.assertEqual(table_two.current_version_number, 1)
        self.assertEqual(run_three.version_number, 1)
        duplicate = find_duplicate_ingestion_run(
            db,
            dataset_id=dataset.id,
            fingerprint=run_two.fingerprint,
            template_code="tabular_standard",
            dedupe_fingerprint=run_two.dedupe_fingerprint,
        )
        self.assertIsNotNone(duplicate)
        self.assertEqual(duplicate.id, run_two.id)
        db.close()

    def test_new_schema_table_only_inherits_present_business_keys(self) -> None:
        db, dataset = self._dataset(
            name="Table-level business keys",
            upsert_keys=["id"],
        )
        orders, orders_run = self._ingest(
            db,
            dataset,
            filename="orders.csv",
            content=b"id,name\n1,Alpha\n",
        )
        products, products_run = self._ingest(
            db,
            dataset,
            filename="products.csv",
            content=b"sku,title\nS-1,Widget\n",
        )
        self.assertNotEqual(orders.id, products.id)
        self.assertEqual(orders.upsert_keys, ["id"])
        self.assertEqual(products.upsert_keys, [])
        self.assertEqual(orders_run.status, "success")
        self.assertEqual(products_run.status, "success")
        self.assertEqual(
            count_dedicated_records(
                db.get_bind(),
                products.physical_table,
            ),
            1,
        )
        db.close()

    def test_business_key_update_revision_version_and_restore(self) -> None:
        db, dataset = self._dataset(
            name="Business key versions",
            upsert_keys=["id"],
        )
        table, run_one = self._ingest(
            db,
            dataset,
            filename="products.csv",
            content=b"id,value\n1,first\n",
        )
        self.assertEqual(run_one.version_number, 1)
        current = current_table_records(db, table)
        result = update_table_records(
            db,
            table=table,
            updates=[
                {
                    "record_id": current[0]["id"],
                    "payload": {"value": "second"},
                }
            ],
            expected_current_run_id=table.current_run_id,
            reason="版本管理修改业务记录",
            actor="tester",
            confirm=True,
        )
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        run_two = db.get(IngestionRun, str(result["run_id"]))
        self.assertEqual(run_two.version_number, 2)
        self.assertFalse(
            db.get(IngestionRun, run_one.id).is_current
        )
        snapshot = load_version_snapshot(db, table, run_two.id)
        self.assertEqual(snapshot[0]["payload"]["value"], "second")
        revisions = list(
            db.scalars(
                select(DatasetRecordRevision).where(
                    DatasetRecordRevision.table_id == table.id,
                    DatasetRecordRevision.run_id == run_two.id,
                )
            )
        )
        self.assertEqual(len(revisions), 1)
        self.assertEqual(revisions[0].before_payload["value"], "first")
        self.assertEqual(revisions[0].after_payload["value"], "second")

        preview = restore_preview(
            db,
            table=table,
            target_run=run_one,
        )
        self.assertTrue(preview["can_restore"])
        self.assertEqual(preview["summary"]["modified_count"], 1)
        restored = restore_table_version(
            db,
            table=table,
            target_run=run_one,
            expected_current_run_id=run_two.id,
            reason="恢复到已验证版本",
            confirm=True,
            actor="tester",
        )
        self.assertFalse(restored["no_change"])
        self.assertEqual(restored["new_version_number"], 3)
        self.assertEqual(restored["restored_from_run_id"], run_one.id)
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        current = load_version_snapshot(
            db,
            table,
            table.current_run_id,
        )
        self.assertEqual(current[0]["payload"]["value"], "first")
        self.assertEqual(
            db.scalar(
                select(IngestionRun.version_number).where(
                    IngestionRun.id == run_two.id
                )
            ),
            2,
        )
        db.close()

    def test_restore_to_smaller_snapshot_updates_table_record_count(self) -> None:
        db, dataset = self._dataset(
            name="Restore smaller snapshot",
            upsert_keys=["id"],
        )
        table, run_one = self._ingest(
            db,
            dataset,
            filename="snapshot-one.json",
            content=b'[{"id":1,"value":"one"}]',
            template_code="structured_standard",
        )
        table, run_two = self._ingest(
            db,
            dataset,
            filename="snapshot-two.json",
            content=b'[{"id":2,"value":"two"}]',
            template_code="structured_standard",
        )
        self.assertEqual(table.record_count, 2)
        restored = restore_table_version(
            db,
            table=table,
            target_run=run_one,
            expected_current_run_id=run_two.id,
            reason="恢复到一条记录的版本",
            confirm=True,
            actor="tester",
        )
        self.assertEqual(restored["new_version_number"], 3)
        db.expire_all()
        current_table = db.get(DatasetTable, table.id)
        self.assertEqual(current_table.record_count, 1)
        self.assertEqual(
            count_dedicated_records(
                db.get_bind(),
                current_table.physical_table,
            ),
            1,
        )
        db.close()

    def test_structured_json_jsonl_xml_yaml_tsv(self) -> None:
        db, dataset = self._dataset(name="Structured formats")
        json_table, json_run = self._ingest(
            db,
            dataset,
            filename="orders.json",
            content=(
                b'[{"id":1,"customer":{"name":"A"},"tags":["x","y"]}]'
            ),
            template_code="structured_standard",
        )
        self.assertEqual(json_run.status, "success")
        payload = sample_dedicated_records(
            db.get_bind(),
            json_table.physical_table,
            limit=5,
        )[0]["payload"]
        self.assertEqual(payload["customer.name"], "A")
        self.assertEqual(payload["tags"], ["x", "y"])

        jsonl_table, jsonl_run = self._ingest(
            db,
            dataset,
            filename="events.ndjson",
            content=b'{"id":1}\nnot-json\n{"id":2}\n',
            template_code="structured_standard",
        )
        self.assertEqual(jsonl_run.status, "success")
        self.assertEqual(jsonl_run.extraction_status, "warning")
        self.assertEqual(
            count_dedicated_records(
                db.get_bind(),
                jsonl_table.physical_table,
            ),
            2,
        )
        self.assertEqual(
            jsonl_run.quality_metadata["metadata"]["rejected_count"],
            1,
        )

        xml_table, xml_run = self._ingest(
            db,
            dataset,
            filename="items.xml",
            content=(
                b'<root xmlns:x="urn:test">'
                b'<x:record id="1"><x:name>Alpha</x:name></x:record>'
                b'<x:record id="2"><x:name>Beta</x:name></x:record>'
                b"</root>"
            ),
            template_code="structured_standard",
        )
        self.assertEqual(xml_run.status, "success")
        xml_rows = sample_dedicated_records(
            db.get_bind(),
            xml_table.physical_table,
            limit=5,
        )
        self.assertEqual(
            {item["payload"]["@id"] for item in xml_rows},
            {"1", "2"},
        )
        self.assertEqual(
            {item["payload"]["name"] for item in xml_rows},
            {"Alpha", "Beta"},
        )

        yaml_table, yaml_run = self._ingest(
            db,
            dataset,
            filename="config.yaml",
            content=b"id: 1\nname: Alpha\n",
            template_code="structured_standard",
        )
        self.assertEqual(yaml_run.status, "success")
        self.assertEqual(
            count_dedicated_records(
                db.get_bind(),
                yaml_table.physical_table,
            ),
            1,
        )

        tsv_table, tsv_run = self._ingest(
            db,
            dataset,
            filename="metrics.tsv",
            content=b"id\tvalue\n1\t3.5\n",
            template_code="structured_standard",
        )
        self.assertEqual(tsv_run.status, "success")
        self.assertEqual(
            count_dedicated_records(
                db.get_bind(),
                tsv_table.physical_table,
            ),
            1,
        )
        with self.assertRaises(ValueError):
            inspect_file(
                "unsafe.yaml",
                b"value: !!python/object/apply:os.system ['echo bad']\n",
            )
        db.close()

    def test_yaml_records_list_is_unwrapped(self) -> None:
        db, dataset = self._dataset(name="Structured yaml records")
        table, run = self._ingest(
            db,
            dataset,
            filename="records.yaml",
            content=(
                b"records:\n"
                b"  - id: 1\n"
                b"    name: Alpha\n"
                b"  - id: 2\n"
                b"    name: Beta\n"
            ),
            template_code="structured_standard",
        )
        self.assertEqual(run.status, "success")
        rows = sample_dedicated_records(
            db.get_bind(),
            table.physical_table,
            limit=5,
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual({item["payload"]["id"] for item in rows}, {1, 2})
        self.assertEqual(
            {item["payload"]["name"] for item in rows},
            {"Alpha", "Beta"},
        )
        self.assertNotIn("records", rows[0]["payload"])
        db.close()

    def test_structured_inspection_streams_jsonl_and_counts_all_xml_rows(
        self,
    ) -> None:
        jsonl = inspect_structured_file(
            "items.jsonl",
            b'{"id":1}\nnot-json\n{"id":2}\n',
        )
        self.assertEqual(jsonl["metadata"]["row_count"], 2)
        self.assertEqual(jsonl["metadata"]["parse_error_count"], 1)
        xml_content = (
            "<root>"
            + "".join(f'<item id="{index}"/>' for index in range(28))
            + "</root>"
        ).encode("utf-8")
        xml = inspect_structured_file("items.xml", xml_content)
        self.assertEqual(xml["metadata"]["row_count"], 28)
        self.assertEqual(len(xml["rows"]), 20)

    def test_cleaning_rules_report_rejections_and_keep_original_data(self) -> None:
        db, dataset = self._dataset(name="Cleaning rules")
        table, run = self._ingest(
            db,
            dataset,
            filename="cleaning.csv",
            content=(
                b'id,name,active,amount\n'
                b' 1 , Alpha ,yes,"1,234.5"\n'
                b'2,,"no","bad-number"\n'
            ),
            cleaning_rules={
                "field_types": {
                    "id": "integer",
                    "active": "boolean",
                    "amount": "number",
                },
                "required_fields": ["name"],
            },
        )
        self.assertEqual(run.status, "success")
        self.assertEqual(run.inserted_count, 1)
        self.assertEqual(run.extraction_status, "warning")
        self.assertEqual(
            run.quality_metadata["cleaning"]["rejected_count"],
            1,
        )
        self.assertIn(
            "required_field_missing",
            {
                error["code"]
                for error in run.quality_metadata["cleaning"][
                    "rejected_preview"
                ][0]["errors"]
            },
        )
        rows = sample_dedicated_records(
            db.get_bind(),
            table.physical_table,
            limit=10,
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["payload"]["id"], 1)
        self.assertIs(rows[0]["payload"]["active"], True)
        self.assertEqual(rows[0]["payload"]["amount"], 1234.5)
        row_validate = next(
            stage for stage in run.stages
            if stage.stage_key == "row_validate"
        )
        self.assertEqual(row_validate.rejected_count, 1)
        self.assertTrue(row_validate.rule_version.startswith("clean-v1:"))
        response = download_cleaning_rejected(run.id, db)
        self.assertEqual(response.media_type, "application/x-ndjson")
        self.assertIn(
            "attachment",
            response.headers["content-disposition"],
        )

        async def read_rejected_body() -> bytes:
            return b"".join(
                [chunk async for chunk in response.body_iterator]
            )

        rejected_body = asyncio.run(read_rejected_body())
        self.assertIn(b"bad-number", rejected_body)
        db.close()

    def test_ocr_pipeline_writes_page_records_and_does_not_hide_warnings(
        self,
    ) -> None:
        db, dataset = self._dataset(name="OCR pipeline")
        encoded = io.BytesIO()
        Image.new("RGB", (24, 18), "white").save(
            encoded,
            format="PNG",
        )
        content = encoded.getvalue()
        inspection = inspect_file("scan.png", content)
        table, _, _ = match_or_create_dataset_table(
            db,
            dataset=dataset,
            inspection=inspection,
            filename="scan.png",
            template_code="ocr_standard",
            source_object="scan.png",
            ambiguous_policy="first",
        )
        run = create_ingestion_run(
            db,
            filename="scan.png",
            content=content,
            dataset_id=dataset.id,
            table_id=table.id,
            template_code="ocr_standard",
            source_object="scan.png",
            source_context={"kind": "file", "filename": "scan.png"},
            inspection_override=inspection,
        )
        mocked_pages = [
            {
                "record_type": "ocr_page",
                "source_file": "scan.png",
                "sha256": run.fingerprint,
                "media_type": "image/png",
                "page_number": 1,
                "page_count": 1,
                "width": 24,
                "height": 18,
                "recognized_text": "Hello OCR",
                "text_preview": "Hello OCR",
                "text_length": 9,
                "text_truncated": False,
                "ocr_raw_text": "Hello OCR",
                "ocr_engine": "rapidocr",
                "ocr_language": "eng",
                "ocr_confidence": 0.91,
                "ocr_status": "success",
                "ocr_warnings": [],
                "blocks": [],
                "cleaning": {},
            }
        ]
        with patch(
            "app.ocr_ingestion.ocr_content",
            return_value=(
                mocked_pages,
                {
                    "ocr": {
                        "page_count": 1,
                        "engine": "rapidocr",
                        "language": "eng",
                    },
                    "extraction_status": "success",
                    "warnings": [],
                },
            ),
        ):
            run_pipeline(run.id, "default")
        db.expire_all()
        run = db.get(IngestionRun, run.id)
        table = db.get(DatasetTable, table.id)
        self.assertEqual(run.status, "success")
        records = sample_dedicated_records(
            db.get_bind(),
            table.physical_table,
            limit=5,
        )
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["payload"]["record_type"], "ocr_page")
        self.assertEqual(records[0]["payload"]["recognized_text"], "Hello OCR")
        self.assertEqual(run.version_number, 1)
        ocr_raw_save = next(
            stage
            for stage in run.stages
            if stage.stage_key == "ocr_raw_save"
        )
        self.assertEqual(ocr_raw_save.status, "success")
        db.close()

    def test_failed_dedicated_write_does_not_change_current_version(self) -> None:
        db, dataset = self._dataset(
            name="Failed write rollback",
            upsert_keys=["id"],
        )
        first_table, first_run = self._ingest(
            db,
            dataset,
            filename="stable.csv",
            content=b"id,value\n1,original\n",
        )
        # Create through the normal entry point so the batch and file storage exist.
        content = b"id,value\n1,new-1\n2,new-2\n3,new-3\n4,new-4\n5,new-5\n"
        run = create_ingestion_run(
            db,
            filename="stable.csv",
            content=content,
            dataset_id=dataset.id,
            table_id=first_table.id,
            template_code="tabular_standard",
            source_object="stable.csv",
            inspection_override=inspect_file("stable.csv", content),
        )
        calls = 0

        def flaky_write(*args, **kwargs):
            nonlocal calls
            calls += 1
            result = write_table_records_original(*args, **kwargs)
            if calls == 2:
                raise RuntimeError("simulated write failure")
            return result

        with (
            patch("app.pipeline.INGESTION_INSERT_BATCH_SIZE", 2),
            patch("app.pipeline.write_table_records", side_effect=flaky_write),
        ):
            run_pipeline(run.id, "default")
        db.expire_all()
        table = db.get(DatasetTable, first_table.id)
        failed_run = db.get(IngestionRun, run.id)
        self.assertEqual(failed_run.status, "failed")
        self.assertFalse(failed_run.is_current)
        self.assertEqual(table.current_run_id, first_run.id)
        current = load_version_snapshot(
            db,
            table,
            table.current_run_id,
        )
        self.assertEqual(len(current), 1)
        self.assertEqual(current[0]["payload"]["value"], "original")
        self.assertEqual(
            db.scalar(
                select(DatasetRecordRevision.id).where(
                    DatasetRecordRevision.run_id == run.id
                ).limit(1)
            ),
            None,
        )
        db.close()

    def test_cleaning_uses_semantic_reference_without_fk_on_natural_key(
        self,
    ) -> None:
        db, dataset = self._dataset(name="Semantic cleaning reference")
        self._ingest(
            db,
            dataset,
            filename="customers.csv",
            content=b"customer_id,customer_name\nC1,Alice\n",
        )
        orders, order_run = self._ingest(
            db,
            dataset,
            filename="orders.csv",
            content=(
                b"order_id,order_no,customer_id,order_amount,status,created_at\n"
                b"O1,SO1,C1,10.00,\xe5\xb7\xb2\xe6\x94\xaf\xe4\xbb\x98,"
                b"2026-12-01 10:00:00\n"
                b"O2,SO2,C1,20.00,\xe5\xb7\xb2\xe7\xad\xbe\xe6\x94\xb6,"
                b"2026-12-01 11:00:00\n"
            ),
        )
        self.assertEqual(order_run.status, "success")
        summary_lines = [
            "order_no,customer_id,customer_name,order_amount,status,created_at"
        ]
        for index in range(10):
            summary_lines.append(
                f"SO{index + 10},C1,Alice,{index + 30}.00,"
                "已支付,2026-12-02 10:00:00"
            )
        summary_lines.extend(
            [
                "SO20,C404,Unknown,10.00,已支付,2026-12-02 10:00:00",
                "SO21,C1,Alice,10.00,派送中,2026-12-02 10:00:00",
                "SO22,C1,Alice,不是数字,已支付,2026-12-02 10:00:00",
                "SO23,C1,Alice,10.00,已支付,2026-13-40 08:00:00",
                "SO10,C1,Alice,999.00,已支付,2026-12-02 10:00:00",
            ]
        )
        summary, summary_run = self._ingest(
            db,
            dataset,
            filename="order_summary.csv",
            content=("\n".join(summary_lines) + "\n").encode("utf-8"),
        )

        self.assertNotEqual(summary.id, orders.id)
        self.assertEqual(summary_run.status, "success")
        cleaning = summary_run.quality_metadata["cleaning"]
        self.assertEqual(cleaning["rejected_count"], 4)
        self.assertEqual(summary_run.inserted_count, 11)
        self.assertGreater(cleaning["warning_count"], 0)
        profile = cleaning["reference_profile"]
        self.assertEqual(profile["foreign_key_fields"], ["customer_id"])
        self.assertIn(orders.id, profile["semantic_reference_table_ids"])
        codes = {
            error["code"]
            for rejected in cleaning["rejected_preview"]
            for error in rejected["errors"]
        }
        self.assertTrue(
            {
                "foreign_key_violation",
                "type_conversion_failed",
                "unique_key_conflict",
            }.issubset(codes)
        )
        self.assertNotIn("enum_value_invalid", codes)
        db.close()

    def test_exception_table_does_not_inherit_order_status_enum(self) -> None:
        db, dataset = self._dataset(name="Exception enum domain")
        self._ingest(
            db,
            dataset,
            filename="customers.csv",
            content=b"customer_id,customer_name\nC1,Alice\n",
        )
        self._ingest(
            db,
            dataset,
            filename="orders.csv",
            content=(
                b"order_id,order_no,customer_id,order_amount,status,created_at\n"
                b"O1,SO1,C1,10.00,\xe5\xb7\xb2\xe6\x94\xaf\xe4\xbb\x98,"
                b"2026-12-01 10:00:00\n"
                b"O2,SO2,C1,20.00,\xe5\xb7\xb2\xe6\x94\xaf\xe4\xbb\x98,"
                b"2026-12-01 11:00:00\n"
            ),
        )
        _, exception_run = self._ingest(
            db,
            dataset,
            filename="exceptions.csv",
            content=(
                b"exception_id,order_no,exception_type,status,owner,"
                b"created_at,resolved_at\n"
                b"EX1,SO1,\xe7\x89\xa9\xe6\xb5\x81,\xe6\x89\xa7\xe8\xa1\x8c"
                b"\xe4\xb8\xad,Wang,2026-12-01 12:00:00,\n"
                b"EX2,SO2,\xe5\x9c\xb0\xe5\x9d\x80,\xe6\x96\xb0\xe5\xbb\xba,"
                b"Li,2026-12-01 12:10:00,\n"
            ),
        )

        self.assertEqual(exception_run.status, "success")
        cleaning = exception_run.quality_metadata["cleaning"]
        self.assertEqual(cleaning["rejected_count"], 0)
        self.assertEqual(exception_run.inserted_count, 2)
        self.assertEqual(
            cleaning["reference_profile"]["semantic_reference_table_ids"],
            [],
        )
        db.close()

    def test_excel_sheet_reuses_table_without_scoped_duplicates(self) -> None:
        db, dataset = self._dataset(name="Excel cross-file dedupe")
        existing, existing_run = self._ingest(
            db,
            dataset,
            filename="customer.csv",
            content=(
                b"customer_id,customer_name,level,status\n"
                b"C1,Alice,normal,active\n"
            ),
        )
        content = _workbook_bytes(
            {
                "客户档案": [
                    ["customer_id", "customer_name", "level", "status"],
                    ["C1", "Alice", "normal", "active"],
                    ["C1", "Alice", "normal", "active"],
                    ["C2", "Bob", "vip", "active"],
                ]
            }
        )
        plans = prepare_excel_sheet_runs(
            db,
            base_dataset=dataset,
            filename="customers.xlsx",
            content=content,
            template_code="tabular_standard",
            source_id=None,
            space_id="default",
        )
        self.assertEqual(len(plans), 1)
        self.assertNotEqual(plans[0].table.id, existing.id)
        run_pipeline(plans[0].run.id, "default")
        db.expire_all()

        refreshed = db.get(DatasetTable, plans[0].table.id)
        sheet_run = db.get(IngestionRun, plans[0].run.id)
        self.assertEqual(existing_run.status, "success")
        self.assertEqual(sheet_run.status, "success")
        self.assertEqual(sheet_run.inserted_count, 2)
        self.assertEqual(sheet_run.duplicate_count, 1)
        self.assertEqual(refreshed.record_count, 2)
        self.assertEqual(db.get(DatasetTable, existing.id).record_count, 1)
        db.close()


if __name__ == "__main__":
    unittest.main()
