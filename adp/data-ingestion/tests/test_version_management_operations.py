# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import io
import tempfile
import unittest
from datetime import UTC, datetime
from unittest.mock import patch
from pathlib import Path
from uuid import uuid4

from fastapi.testclient import TestClient
from openpyxl import Workbook
from PIL import Image
from sqlalchemy import func, select

from app.config import TEXT_PREVIEW_MAX_CHARS
from app.database import SessionLocal, init_database
from app.auto_scan import AutoScanScheduler
from app.dataset_export_service import iter_table_export_rows
from app.dataset_service import create_dataset_record, prepare_excel_sheet_runs
from app.dataset_table_service import (
    _backfill_versions_for_table,
    match_or_create_dataset_table,
    stable_record_id_for_table,
    tables_for_dataset,
)
from app.file_inspector import inspect_file
from app.ingestion_service import (
    backfill_dataset_versions,
    create_ingestion_run,
    find_duplicate_ingestion_run,
    ingestion_dedupe_fingerprint,
)
from app.main import app
from app.models import (
    AutoScanJob,
    AutoScanRun,
    DataSource,
    Dataset,
    DatasetRecordRevision,
    DatasetRecordSnapshot,
    DatasetTable,
    IngestionBatch,
    IngestionRun,
    utc_now,
)
from app.pipeline import run_pipeline
from app.report_graph.models import (
    ReportGraphCollection,
    ReportGraphCollectionVersion,
)
from app.record_contract import RecordValidationError
from app.seed import seed_database
from app.table_record_service import (
    current_table_records,
    load_version_snapshot,
)
from app.version_service import (
    delete_table_records,
    logical_delete_dataset_table,
    mark_dataset_deleted,
    restore_deleted_dataset_table,
    restore_table_version,
    update_table_records,
)


def _image_bytes(color: tuple[int, int, int]) -> bytes:
    image = Image.new("RGB", (8, 8), color)
    output = io.BytesIO()
    image.save(output, format="PNG")
    return output.getvalue()


def _workbook_bytes(sheet_name: str, rows: list[list[object]]) -> bytes:
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = sheet_name
    for row in rows:
        sheet.append(row)
    output = io.BytesIO()
    workbook.save(output)
    workbook.close()
    return output.getvalue()


class VersionManagementOperationsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()
        db = SessionLocal()
        try:
            seed_database(db)
        finally:
            db.close()

    def _dataset(self, name: str) -> tuple:
        db = SessionLocal()
        dataset = create_dataset_record(
            db,
            name=f"{name} {uuid4().hex[:8]}",
            description="",
            data_type="mixed",
        )
        return db, dataset

    def _ingest(
        self,
        db,
        dataset: Dataset,
        *,
        filename: str,
        content: bytes,
        template_code: str,
        batch_id: str = "",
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
            batch_id=batch_id,
            template_code=template_code,
            source_object=filename,
            source_context={
                "kind": "file",
                "filename": filename,
                "table_id": table.id,
            },
            inspection_override=inspection,
        )
        run_pipeline(run.id, "default")
        db.expire_all()
        return db.get(DatasetTable, table.id), db.get(IngestionRun, run.id)

    def _ingest_ocr_pages(
        self,
        db,
        dataset: Dataset,
        *,
        filename: str,
        color: tuple[int, int, int],
        texts: list[str],
    ) -> tuple[DatasetTable, IngestionRun]:
        content = _image_bytes(color)
        inspection = inspect_file(filename, content)
        table, _, _ = match_or_create_dataset_table(
            db,
            dataset=dataset,
            inspection=inspection,
            filename=filename,
            template_code="ocr_standard",
            source_object=filename,
            ambiguous_policy="first",
        )
        run = create_ingestion_run(
            db,
            filename=filename,
            content=content,
            dataset_id=dataset.id,
            table_id=table.id,
            template_code="ocr_standard",
            source_object=filename,
            source_context={"kind": "file", "filename": filename},
            inspection_override=inspection,
        )
        digest = __import__("hashlib").sha256(content).hexdigest()
        pages = [
            {
                "record_type": "ocr_page",
                "source_file": filename,
                "sha256": digest,
                "media_type": "image/png",
                "page_number": index,
                "page_count": len(texts),
                "width": 8,
                "height": 8,
                "recognized_text": text,
                "text_preview": text,
                "text_length": len(text),
                "text_truncated": False,
                "ocr_raw_text": text,
                "ocr_engine": "rapidocr",
                "ocr_language": "eng",
                "ocr_confidence": 0.9,
                "ocr_status": "success",
                "ocr_warnings": [],
                "blocks": [],
                "cleaning": {},
            }
            for index, text in enumerate(texts, start=1)
        ]
        metadata = {
            "ocr": {
                "page_count": len(pages),
                "engine": "rapidocr",
                "language": "eng",
            },
            "extraction_status": "success",
            "warnings": [],
        }
        with patch("app.ocr_ingestion.ocr_content", return_value=(pages, metadata)):
            run_pipeline(run.id, "default")
        db.expire_all()
        return db.get(DatasetTable, table.id), db.get(IngestionRun, run.id)

    def test_dataset_creation_waits_for_first_ingest_to_create_version(
        self,
    ) -> None:
        db, dataset = self._dataset("First ingest version")
        self.assertEqual(dataset.current_version_number, 0)
        initial_table = db.scalar(
            select(DatasetTable).where(DatasetTable.dataset_id == dataset.id)
        )
        self.assertIsNotNone(initial_table)
        assert initial_table is not None
        self.assertEqual(initial_table.current_version_number, 0)
        self.assertEqual(
            db.scalar(
                select(func.count(IngestionRun.id)).where(
                    IngestionRun.dataset_id == dataset.id
                )
            ),
            0,
        )

        table, first_run = self._ingest(
            db,
            dataset,
            filename="first-version.csv",
            content=b"name,value\nalpha,1\n",
            template_code="tabular_standard",
        )
        db.expire_all()
        refreshed_dataset = db.get(Dataset, dataset.id)
        refreshed_table = db.get(DatasetTable, table.id)
        assert refreshed_dataset is not None
        assert refreshed_table is not None
        self.assertEqual(first_run.version_number, 1)
        self.assertEqual(first_run.dataset_version_number, 1)
        self.assertEqual(refreshed_table.current_version_number, 1)
        self.assertEqual(refreshed_dataset.current_version_number, 1)
        with (
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            grouped = client.get(
                "/api/versions",
                params={
                    "asset_type": "dataset",
                    "dataset_id": dataset.id,
                    "group_by": "dataset",
                    "page": 1,
                    "page_size": 20,
                },
                headers={"x-data-ingestion-space": "default"},
            )
        self.assertEqual(grouped.status_code, 200, grouped.text)
        body = grouped.json()
        self.assertEqual(body["group_total"], 1)
        self.assertEqual(body["total"], 1)
        self.assertEqual(len(body["items"]), 1)
        self.assertEqual(body["items"][0]["version_number"], 1)
        db.close()

    def test_partial_table_edit_creates_versions_and_keeps_history(self) -> None:
        db, dataset = self._dataset("Version edit")
        table, first_run = self._ingest(
            db,
            dataset,
            filename="orders.csv",
            content=b"id,name\n1,alpha\n2,beta\n",
            template_code="tabular_standard",
        )
        current = current_table_records(db, table)
        target = next(item for item in current if item["payload"]["id"] == "1")
        target_stable_id = stable_record_id_for_table(
            dataset_id=dataset.id,
            table=table,
            fingerprint=str(target.get("fingerprint") or ""),
            record_key=str(target.get("record_key") or ""),
        )
        result = update_table_records(
            db,
            table=table,
            updates=[
                {
                    "stable_record_id": target_stable_id,
                    "record_id": target["id"],
                    "payload": {"name": "alpha-updated"},
                }
            ],
            expected_current_run_id=table.current_run_id,
            reason="人工修正订单名称",
            actor="tester",
            confirm=True,
        )
        self.assertFalse(result["no_change"])
        db.expire_all()
        refreshed = db.get(DatasetTable, table.id)
        self.assertEqual(refreshed.current_version_number, 2)
        self.assertEqual(
            db.get(Dataset, dataset.id).current_version_number,
            2,
        )
        latest = current_table_records(db, refreshed)
        self.assertEqual(
            next(item for item in latest if item["payload"]["id"] == "1")[
                "payload"
            ]["name"],
            "alpha-updated",
        )
        original = load_version_snapshot(db, refreshed, first_run.id)
        self.assertEqual(
            next(item for item in original if item["payload"]["id"] == "1")[
                "payload"
            ]["name"],
            "alpha",
        )
        db.close()

    def test_table_edit_replaces_business_fields_and_rejects_system_fields(
        self,
    ) -> None:
        db, dataset = self._dataset("Table scoped edit")
        table, _ = self._ingest(
            db,
            dataset,
            filename="items.json",
            content=b'[{"id":"1","name":"alpha"}]',
            template_code="structured_standard",
        )
        target = current_table_records(db, table)[0]
        result = update_table_records(
            db,
            table=table,
            updates=[
                {
                    "record_id": target["id"],
                    "payload": {
                        "id": "1",
                        "title": "renamed",
                        "extra": "new value",
                    },
                }
            ],
            expected_current_run_id=table.current_run_id,
            reason="重命名并新增业务字段",
            actor="tester",
            confirm=True,
            replace_editable_payload=True,
            field_schema=[
                {
                    "name": "id",
                    "data_type": "integer",
                    "nullable": False,
                    "primary_key": False,
                    "position": 1,
                },
                {
                    "name": "title",
                    "data_type": "string",
                    "nullable": True,
                    "primary_key": False,
                    "position": 2,
                },
                {
                    "name": "extra",
                    "data_type": "string",
                    "nullable": True,
                    "primary_key": False,
                    "position": 3,
                },
            ],
            field_mappings={"name": "title"},
        )
        self.assertFalse(result["no_change"])
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        updated = current_table_records(db, table)[0]["payload"]
        self.assertEqual(updated["title"], "renamed")
        self.assertEqual(updated["extra"], "new value")
        self.assertNotIn("name", updated)

        with self.assertRaisesRegex(ValueError, "不能修改表结构"):
            update_table_records(
                db,
                table=table,
                updates=[
                    {
                        "record_id": current_table_records(db, table)[0]["id"],
                        "payload": {"__sheet_name": "Tampered"},
                    }
                ],
                expected_current_run_id=table.current_run_id,
                reason="尝试修改系统字段",
                actor="tester",
                confirm=True,
            )
        db.rollback()
        db.close()

    def test_document_edit_only_allows_recognized_content(self) -> None:
        db, dataset = self._dataset("Document scoped edit")
        table, _ = self._ingest(
            db,
            dataset,
            filename="guide.md",
            content=b"# Guide\n\nOriginal recognized text.",
            template_code="document_standard",
        )
        target = current_table_records(db, table)[0]
        original_document_id = target["payload"]["documentId"]
        original_sha256 = target["payload"]["fileSha256"]
        with self.assertRaisesRegex(ValueError, "只能修改识别文字"):
            update_table_records(
                db,
                table=table,
                updates=[
                    {
                        "record_id": target["id"],
                        "payload": {
                            "documentId": "tampered",
                            "content": "Changed",
                        },
                    }
                ],
                expected_current_run_id=table.current_run_id,
                reason="尝试修改文档系统字段",
                actor="tester",
                confirm=True,
            )
        db.rollback()
        table = db.get(DatasetTable, table.id)
        result = update_table_records(
            db,
            table=table,
            updates=[
                {
                    "record_id": target["id"],
                    "payload": {"content": "Corrected recognized text."},
                }
            ],
            expected_current_run_id=table.current_run_id,
            reason="修正识别文字",
            actor="tester",
            confirm=True,
        )
        self.assertFalse(result["no_change"])
        db.expire_all()
        updated = current_table_records(
            db,
            db.get(DatasetTable, table.id),
        )[0]["payload"]
        self.assertEqual(updated["content"], "Corrected recognized text.")
        self.assertEqual(
            updated["recognized_text"],
            "Corrected recognized text.",
        )
        self.assertEqual(updated["text_preview"], "Corrected recognized text.")
        self.assertEqual(updated["text_length"], len("Corrected recognized text."))
        self.assertEqual(updated["documentId"], original_document_id)
        self.assertEqual(updated["fileSha256"], original_sha256)
        db.close()

    def test_ocr_edit_only_allows_recognized_text(self) -> None:
        db, dataset = self._dataset("OCR scoped edit")
        encoded = io.BytesIO()
        Image.new("RGB", (24, 18), "white").save(encoded, format="PNG")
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
        pages = [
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
                pages,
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
        table = db.get(DatasetTable, table.id)
        target = current_table_records(db, table)[0]
        with self.assertRaisesRegex(ValueError, "只能修改识别文字"):
            update_table_records(
                db,
                table=table,
                updates=[
                    {
                        "record_id": target["id"],
                        "payload": {"page_number": 99},
                    }
                ],
                expected_current_run_id=table.current_run_id,
                reason="尝试修改 OCR 系统字段",
                actor="tester",
                confirm=True,
            )
        db.rollback()
        table = db.get(DatasetTable, table.id)
        result = update_table_records(
            db,
            table=table,
            updates=[
                {
                    "record_id": target["id"],
                    "payload": {"recognized_text": "Corrected OCR text"},
                }
            ],
            expected_current_run_id=table.current_run_id,
            reason="修正 OCR 识别文字",
            actor="tester",
            confirm=True,
        )
        self.assertFalse(result["no_change"])
        db.expire_all()
        updated = current_table_records(
            db,
            db.get(DatasetTable, table.id),
        )[0]["payload"]
        self.assertEqual(updated["recognized_text"], "Corrected OCR text")
        self.assertEqual(updated["text"], "Corrected OCR text")
        self.assertEqual(updated["text_preview"], "Corrected OCR text")
        self.assertEqual(updated["text_length"], len("Corrected OCR text"))
        self.assertEqual(updated["page_number"], 1)
        self.assertEqual(updated["ocr_raw_text"], "Hello OCR")
        db.close()

    def test_replace_ocr_page_replaces_only_selected_document_pages(self) -> None:
        db, dataset = self._dataset("Replace OCR pages")

        def ingest_ocr(
            filename: str,
            color: tuple[int, int, int],
            texts: list[str],
        ) -> tuple[DatasetTable, IngestionRun]:
            encoded = io.BytesIO()
            Image.new("RGB", (24, 18), color).save(encoded, format="PNG")
            content = encoded.getvalue()
            inspection = inspect_file(filename, content)
            table, _, _ = match_or_create_dataset_table(
                db,
                dataset=dataset,
                inspection=inspection,
                filename=filename,
                template_code="ocr_standard",
                source_object=filename,
                ambiguous_policy="first",
            )
            run = create_ingestion_run(
                db,
                filename=filename,
                content=content,
                dataset_id=dataset.id,
                table_id=table.id,
                template_code="ocr_standard",
                source_object=filename,
                source_context={"kind": "file", "filename": filename},
                inspection_override=inspection,
            )
            digest = __import__("hashlib").sha256(content).hexdigest()
            pages = [
                {
                    "record_type": "ocr_page",
                    "source_file": filename,
                    "sha256": digest,
                    "media_type": "image/png",
                    "page_number": index,
                    "page_count": len(texts),
                    "width": 24,
                    "height": 18,
                    "recognized_text": text,
                    "text_preview": text,
                    "text_length": len(text),
                    "text_truncated": False,
                    "ocr_raw_text": text,
                    "ocr_engine": "rapidocr",
                    "ocr_language": "eng",
                    "ocr_confidence": 0.9,
                    "ocr_status": "success",
                    "ocr_warnings": [],
                    "blocks": [],
                    "cleaning": {},
                }
                for index, text in enumerate(texts, start=1)
            ]
            metadata = {
                "ocr": {
                    "page_count": len(pages),
                    "engine": "rapidocr",
                    "language": "eng",
                },
                "extraction_status": "success",
                "warnings": [],
            }
            with patch("app.ocr_ingestion.ocr_content", return_value=(pages, metadata)):
                run_pipeline(run.id, "default")
            db.expire_all()
            return db.get(DatasetTable, table.id), db.get(IngestionRun, run.id)

        table, first_run = ingest_ocr(
            "first-scan.png",
            (255, 0, 0),
            ["First page", "Second page"],
        )
        table, second_run = ingest_ocr(
            "second-scan.png",
            (0, 255, 0),
            ["Other first", "Other second"],
        )
        current = current_table_records(db, table)
        self.assertEqual(len(current), 4)
        first_document_records = [
            item
            for item in current
            if item["payload"].get("documentId") == first_run.fingerprint
        ]
        second_document_records = [
            item
            for item in current
            if item["payload"].get("documentId") == second_run.fingerprint
        ]
        self.assertEqual(len(first_document_records), 2)
        self.assertEqual(len(second_document_records), 2)
        first_expected_record = sorted(
            first_document_records,
            key=lambda item: int(
                item["payload"].get("page_number")
                or item["payload"].get("pageIndex")
                or 0
            ),
        )[0]
        expected_first_stable_id = stable_record_id_for_table(
            dataset_id=dataset.id,
            table=table,
            fingerprint=str(first_expected_record.get("fingerprint") or ""),
            record_key=str(first_expected_record.get("record_key") or ""),
        )

        replacement_content = io.BytesIO()
        Image.new("RGB", (24, 18), (0, 0, 255)).save(
            replacement_content,
            format="PNG",
        )
        replacement_bytes = replacement_content.getvalue()
        replacement_digest = __import__("hashlib").sha256(
            replacement_bytes
        ).hexdigest()
        replacement_page = {
            "record_type": "ocr_page",
            "source_file": "first-scan.png",
            "sha256": replacement_digest,
            "media_type": "image/png",
            "page_number": 1,
            "page_count": 1,
            "width": 24,
            "height": 18,
            "recognized_text": "Corrected first scan",
            "text_preview": "Corrected first scan",
            "text_length": len("Corrected first scan"),
            "text_truncated": False,
            "ocr_raw_text": "Corrected first scan",
            "ocr_engine": "rapidocr",
            "ocr_language": "eng",
            "ocr_confidence": 0.95,
            "ocr_status": "success",
            "ocr_warnings": [],
            "blocks": [],
            "cleaning": {},
        }
        with (
            patch(
                "app.ocr_ingestion.ocr_content",
                return_value=(
                    [replacement_page],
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
            ),
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            preview = client.post(
                (
                    f"/api/datasets/{dataset.id}/tables/{table.id}/records/"
                    f"{first_document_records[0]['id']}/replace-file/preview"
                ),
                files={
                    "file": (
                        "first-scan.png",
                        replacement_bytes,
                        "image/png",
                    )
                },
                headers={"x-data-ingestion-space": "default"},
            )
            self.assertEqual(preview.status_code, 200, preview.text)
            self.assertEqual(preview.json()["passed_records"], 1)
            response = client.post(
                (
                    f"/api/datasets/{dataset.id}/tables/{table.id}/records/"
                    f"{first_document_records[0]['id']}/replace-file"
                ),
                data={
                    "reason": "重新上传第一份扫描件",
                    "expected_current_run_id": table.current_run_id,
                    "confirm": "true",
                },
                files={
                    "file": (
                        "first-scan.png",
                        replacement_bytes,
                        "image/png",
                    )
                },
                headers={"x-data-ingestion-space": "default"},
            )
        self.assertEqual(response.status_code, 200, response.text)
        db.expire_all()
        refreshed = db.get(DatasetTable, table.id)
        updated = current_table_records(db, refreshed)
        self.assertEqual(len(updated), 3)
        replaced_document = [
            item
            for item in updated
            if item["payload"].get("documentId") == first_run.fingerprint
        ]
        untouched_document = [
            item
            for item in updated
            if item["payload"].get("documentId") == second_run.fingerprint
        ]
        self.assertEqual(len(replaced_document), 1)
        replaced_stable_id = stable_record_id_for_table(
            dataset_id=dataset.id,
            table=refreshed,
            fingerprint=str(replaced_document[0].get("fingerprint") or ""),
            record_key=str(replaced_document[0].get("record_key") or ""),
        )
        self.assertEqual(
            replaced_stable_id,
            expected_first_stable_id,
        )
        self.assertEqual(
            replaced_document[0]["payload"]["recognized_text"],
            "Corrected first scan",
        )
        self.assertEqual(len(untouched_document), 2)
        self.assertEqual(
            {
                item["payload"]["recognized_text"]
                for item in untouched_document
            },
            {"Other first", "Other second"},
        )
        db.close()

    def test_media_record_content_cannot_be_edited_directly(self) -> None:
        db, dataset = self._dataset("Media scoped edit")
        table, _ = self._ingest(
            db,
            dataset,
            filename="photo.png",
            content=_image_bytes((20, 40, 60)),
            template_code="media_standard",
        )
        target = current_table_records(db, table)[0]
        with self.assertRaisesRegex(ValueError, "图片和视频记录不支持直接修改"):
            update_table_records(
                db,
                table=table,
                updates=[
                    {
                        "record_id": target["id"],
                        "payload": {"filename": "tampered.png"},
                    }
                ],
                expected_current_run_id=table.current_run_id,
                reason="尝试直接修改图片字段",
                actor="tester",
                confirm=True,
            )
        db.rollback()
        db.close()

    def test_delete_record_is_versioned_and_permanent_delete_removes_history(
        self,
    ) -> None:
        db, dataset = self._dataset("Version delete")
        table, _ = self._ingest(
            db,
            dataset,
            filename="orders.csv",
            content=b"id,name\n1,alpha\n2,beta\n",
            template_code="tabular_standard",
            )
        target = next(
            item
            for item in current_table_records(db, table)
            if item["payload"]["id"] == "1"
        )
        result = delete_table_records(
            db,
            table=table,
            identifiers=[target["id"]],
            expected_current_run_id=table.current_run_id,
            reason="删除错误记录",
            actor="tester",
            confirm=True,
            permanent=False,
        )
        self.assertEqual(result["deleted_count"], 1)
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        self.assertEqual(table.record_count, 1)
        self.assertEqual(table.current_version_number, 2)
        target2 = current_table_records(db, table)[0]
        delete_table_records(
            db,
            table=table,
            identifiers=[target2["id"]],
            expected_current_run_id=table.current_run_id,
            reason="彻底删除剩余记录",
            actor="tester",
            confirm=True,
            permanent=True,
        )
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        self.assertEqual(table.record_count, 0)
        remaining_snapshots = db.scalar(
            select(func.count(DatasetRecordSnapshot.id)).where(
                DatasetRecordSnapshot.table_id == table.id,
                DatasetRecordSnapshot.fingerprint
                == target2["fingerprint"],
            )
        )
        self.assertEqual(remaining_snapshots, 0)
        db.close()

    def test_long_document_delete_requires_all_chunks(self) -> None:
        db, dataset = self._dataset("Long document group delete")
        table, _ = self._ingest(
            db,
            dataset,
            filename="long-group.md",
            content=(
                "# Long guide\n\n"
                + ("A" * 4200)
                + "\n\n# End\n\nLast section"
            ).encode("utf-8"),
            template_code="document_standard",
        )
        records = current_table_records(db, table)
        self.assertGreaterEqual(len(records), 2)

        with self.assertRaisesRegex(ValueError, "请删除整篇文档"):
            delete_table_records(
                db,
                table=table,
                identifiers=[records[0]["id"]],
                expected_current_run_id=table.current_run_id,
                reason="尝试只删除一个分块",
                actor="tester",
                confirm=True,
            )
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        self.assertEqual(table.current_version_number, 1)
        self.assertEqual(len(current_table_records(db, table)), len(records))

        result = delete_table_records(
            db,
            table=table,
            identifiers=[item["id"] for item in records],
            expected_current_run_id=table.current_run_id,
            reason="删除整篇长文档",
            actor="tester",
            confirm=True,
        )
        self.assertEqual(result["deleted_count"], len(records))
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        self.assertEqual(table.record_count, 0)
        self.assertEqual(table.current_version_number, 2)
        self.assertEqual(current_table_records(db, table), [])
        db.close()

    def test_deleting_one_long_document_keeps_other_documents(self) -> None:
        db, dataset = self._dataset("Delete one document group")
        table, first_run = self._ingest(
            db,
            dataset,
            filename="first-long.md",
            content=(
                "# First document\n\n"
                + ("A" * 4200)
                + "\n\n# Tail\n\nFirst tail"
            ).encode("utf-8"),
            template_code="document_standard",
        )
        first_records = current_table_records(db, table)
        self.assertGreaterEqual(len(first_records), 2)

        table, second_run = self._ingest(
            db,
            dataset,
            filename="second-long.md",
            content=(
                "# Second document\n\n"
                + ("B" * 4200)
                + "\n\n# Tail\n\nSecond tail"
            ).encode("utf-8"),
            template_code="document_standard",
        )
        all_records = current_table_records(db, table)
        first_group = [
            item
            for item in all_records
            if item["payload"].get("documentId") == first_run.fingerprint
        ]
        second_group = [
            item
            for item in all_records
            if item["payload"].get("documentId") == second_run.fingerprint
        ]
        self.assertEqual(len(first_group), len(first_records))
        self.assertGreaterEqual(len(second_group), 2)

        with self.assertRaisesRegex(ValueError, "请删除整篇文档"):
            delete_table_records(
                db,
                table=table,
                identifiers=[
                    *[item["id"] for item in first_group],
                    second_group[0]["id"],
                ],
                expected_current_run_id=table.current_run_id,
                reason="混合选择包含另一文档的单个分块",
                actor="tester",
                confirm=True,
            )
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        self.assertEqual(table.current_version_number, 2)
        self.assertEqual(len(current_table_records(db, table)), len(all_records))

        result = delete_table_records(
            db,
            table=table,
            identifiers=[item["id"] for item in first_group],
            expected_current_run_id=table.current_run_id,
            reason="删除整篇第一篇文档",
            actor="tester",
            confirm=True,
        )
        self.assertEqual(result["deleted_count"], len(first_group))
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        remaining = current_table_records(db, table)
        self.assertEqual(
            {item["payload"].get("documentId") for item in remaining},
            {second_run.fingerprint},
        )
        self.assertEqual(len(remaining), len(second_group))
        self.assertEqual(table.current_version_number, 3)
        db.close()

    def test_short_document_delete_removes_whole_document(self) -> None:
        db, dataset = self._dataset("Short document delete")
        table, _ = self._ingest(
            db,
            dataset,
            filename="short-guide.md",
            content=b"# Short guide\n\nOne complete document.",
            template_code="document_standard",
        )
        records = current_table_records(db, table)
        self.assertEqual(len(records), 1)
        result = delete_table_records(
            db,
            table=table,
            identifiers=[records[0]["id"]],
            expected_current_run_id=table.current_run_id,
            reason="删除短文档",
            actor="tester",
            confirm=True,
        )
        self.assertEqual(result["deleted_count"], 1)
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        self.assertEqual(table.record_count, 0)
        self.assertEqual(table.current_version_number, 2)
        db.close()

    def test_ocr_multi_page_delete_requires_all_pages(self) -> None:
        db, dataset = self._dataset("OCR group delete")
        table, _ = self._ingest_ocr_pages(
            db,
            dataset,
            filename="two-pages.png",
            color=(10, 20, 30),
            texts=["First page", "Second page"],
        )
        records = current_table_records(db, table)
        self.assertEqual(len(records), 2)
        self.assertEqual(
            len({item["payload"]["documentId"] for item in records}),
            1,
        )

        with self.assertRaisesRegex(ValueError, "请删除整份识别文档"):
            delete_table_records(
                db,
                table=table,
                identifiers=[records[0]["id"]],
                expected_current_run_id=table.current_run_id,
                reason="尝试只删除 OCR 单页",
                actor="tester",
                confirm=True,
            )
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        self.assertEqual(table.current_version_number, 1)
        self.assertEqual(len(current_table_records(db, table)), 2)

        result = delete_table_records(
            db,
            table=table,
            identifiers=[item["id"] for item in records],
            expected_current_run_id=table.current_run_id,
            reason="删除整份 OCR 文档",
            actor="tester",
            confirm=True,
        )
        self.assertEqual(result["deleted_count"], 2)
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        self.assertEqual(table.record_count, 0)
        self.assertEqual(table.current_version_number, 2)
        db.close()

    def test_logical_table_and_dataset_delete_are_restorable(self) -> None:
        db, dataset = self._dataset("Logical delete")
        table, _ = self._ingest(
            db,
            dataset,
            filename="orders.csv",
            content=b"id,name\n1,alpha\n",
            template_code="tabular_standard",
        )
        logical_delete_dataset_table(
            db,
            table=table,
            expected_current_run_id=table.current_run_id,
            reason="删除表但保留历史",
            actor="tester",
            confirm=True,
        )
        self.assertEqual(
            tables_for_dataset(db, dataset.id, create_default=False),
            [],
        )
        deleted = next(
            item
            for item in tables_for_dataset(
                db,
                dataset.id,
                create_default=False,
                include_deleted=True,
            )
            if item.id == table.id
        )
        restore_deleted_dataset_table(
            db,
            table=deleted,
            reason="恢复误删表",
            actor="tester",
            confirm=True,
        )
        self.assertEqual(
            [item.id for item in tables_for_dataset(db, dataset.id)],
            [table.id],
        )
        mark_dataset_deleted(
            db,
            dataset=db.get(Dataset, dataset.id),
            reason="逻辑删除数据集",
            actor="tester",
            deleted=True,
        )
        self.assertEqual(
            db.get(Dataset, dataset.id).lifecycle_status,
            "deleted",
        )
        mark_dataset_deleted(
            db,
            dataset=db.get(Dataset, dataset.id),
            reason="恢复数据集",
            actor="tester",
            deleted=False,
        )
        self.assertEqual(
            db.get(Dataset, dataset.id).lifecycle_status,
            "active",
        )
        db.close()

    def test_replace_media_record_file_keeps_stable_id_and_old_snapshot(
        self,
    ) -> None:
        db, dataset = self._dataset("Replace media")
        first_content = _image_bytes((255, 0, 0))
        table, first_run = self._ingest(
            db,
            dataset,
            filename="red.png",
            content=first_content,
            template_code="media_standard",
        )
        before = current_table_records(db, table)[0]
        before_stable = str(
            next(
                item["stable_record_id"]
                for item in __import__(
                    "app.dataset_table_api",
                    fromlist=["_page_table_records"],
                )._page_table_records(
                    db,
                    dataset_id=dataset.id,
                    table=table,
                    page=1,
                    page_size=20,
                    q="",
                    run_id="",
                )["items"]
            )
        )
        replacement = _image_bytes((0, 0, 255))
        with self.assertNoLogs("app.pipeline", level="ERROR"):
            with (
                patch("app.auth.AUTH_ENABLED", False),
                TestClient(app) as client,
            ):
                preview = client.post(
                    (
                        f"/api/datasets/{dataset.id}/tables/{table.id}/records/"
                        f"{before['id']}/replace-file/preview"
                    ),
                    files={"file": ("blue.png", replacement, "image/png")},
                    headers={"x-data-ingestion-space": "default"},
                )
                self.assertEqual(preview.status_code, 200, preview.text)
                self.assertEqual(preview.json()["passed_records"], 1)
                response = client.post(
                    (
                        f"/api/datasets/{dataset.id}/tables/{table.id}/records/"
                        f"{before['id']}/replace-file"
                    ),
                    data={
                        "reason": "替换错传图片",
                        "expected_current_run_id": table.current_run_id,
                        "confirm": "true",
                    },
                    files={"file": ("blue.png", replacement, "image/png")},
                    headers={"x-data-ingestion-space": "default"},
                )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["stable_record_id"], before_stable)
        db.expire_all()
        refreshed = db.get(DatasetTable, table.id)
        current = current_table_records(db, refreshed)
        self.assertEqual(len(current), 1)
        self.assertEqual(
            current[0]["payload"]["fileSha256"],
            __import__("hashlib").sha256(replacement).hexdigest(),
        )
        original = load_version_snapshot(db, refreshed, first_run.id)
        self.assertEqual(
            original[0]["payload"]["fileSha256"],
            __import__("hashlib").sha256(first_content).hexdigest(),
        )
        db.close()

    def test_upload_replace_whole_table_keeps_table_and_old_version(self) -> None:
        db, dataset = self._dataset("Replace whole table")
        table, first_run = self._ingest(
            db,
            dataset,
            filename="orders.csv",
            content=b"id,name\n1,alpha\n2,beta\n",
            template_code="tabular_standard",
        )
        replacement = b"id,name\n1,alpha-new\n3,gamma\n"
        with (
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            response = client.post(
                f"/api/datasets/{dataset.id}/tables/{table.id}/replace-file",
                data={
                    "reason": "整表覆盖",
                    "expected_current_run_id": table.current_run_id,
                    "confirm": "true",
                },
                files={"file": ("replacement.csv", replacement, "text/csv")},
                headers={"x-data-ingestion-space": "default"},
            )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["deleted_count"], 2)
        db.expire_all()
        refreshed = db.get(DatasetTable, table.id)
        current = current_table_records(db, refreshed)
        self.assertEqual(
            {item["payload"]["id"] for item in current},
            {"1", "3"},
        )
        self.assertEqual(refreshed.current_version_number, 2)
        self.assertEqual(
            {
                item["payload"]["id"]
                for item in load_version_snapshot(
                    db,
                    refreshed,
                    first_run.id,
                )
            },
            {"1", "2"},
        )
        db.close()

    def test_document_chunks_and_structured_pipeline_versions(self) -> None:
        db, document_dataset = self._dataset("Document chunks")
        first_document = (
            "# 第一部分\n\n"
            + ("A" * 4200)
            + "\n\n# 第二部分\n\n短正文"
        ).encode("utf-8")
        document_table, first_run = self._ingest(
            db,
            document_dataset,
            filename="guide.md",
            content=first_document,
            template_code="document_standard",
        )
        document_table_id = document_table.id
        records = current_table_records(db, document_table)
        self.assertGreaterEqual(len(records), 2)
        self.assertTrue(all(item["payload"].get("documentId") for item in records))
        self.assertTrue(
            all(
                len(item["payload"].get("text_preview") or "")
                <= TEXT_PREVIEW_MAX_CHARS
                for item in records
            )
        )
        self.assertEqual(
            [item["payload"].get("chunkIndex") for item in records],
            list(range(len(records))),
        )
        second_document = b"# Another\n\n" + b"B" * 100
        document_table, second_run = self._ingest(
            db,
            document_dataset,
            filename="other.md",
            content=second_document,
            template_code="document_standard",
        )
        self.assertEqual(document_table.id, document_table_id)
        self.assertEqual(document_table.current_version_number, 2)
        self.assertEqual(
            db.get(Dataset, document_dataset.id).current_version_number,
            2,
        )
        self.assertNotEqual(first_run.id, second_run.id)

        _, structured_dataset = self._dataset("Structured append")
        structured_table, first_json = self._ingest(
            db,
            structured_dataset,
            filename="one.json",
            content=b'[{"id":1,"name":"alpha"}]',
            template_code="structured_standard",
        )
        structured_table, second_json = self._ingest(
            db,
            structured_dataset,
            filename="two.json",
            content=b'[{"id":2,"name":"beta"}]',
            template_code="structured_standard",
        )
        self.assertEqual(structured_table.current_version_number, 2)
        self.assertEqual(structured_table.record_count, 2)
        self.assertEqual(first_json.version_number, 1)
        self.assertEqual(second_json.version_number, 2)
        db.close()

    def test_short_document_with_sections_and_table_stays_one_record(self) -> None:
        db, document_dataset = self._dataset("Short document")
        short_document = (
            "# 履约操作手册\n\n"
            "本手册适用于仓库出库和承运商交接。\n\n"
            "## 一、适用范围\n\n"
            "适用于正常订单和异常订单。\n\n"
            "## 二、质量检查\n\n"
            "| 检查项 | 合格标准 |\n"
            "| --- | --- |\n"
            "| 数量 | 与拣货单一致 |\n"
        ).encode("utf-8")
        document_table, _ = self._ingest(
            db,
            document_dataset,
            filename="short-guide.md",
            content=short_document,
            template_code="document_standard",
        )
        records = current_table_records(db, document_table)

        self.assertEqual(len(records), 1)
        payload = records[0]["payload"]
        self.assertEqual(payload["chunkIndex"], 0)
        self.assertEqual(payload["context"]["chunkCount"], 1)
        self.assertIn("一、适用范围", payload["content"])
        self.assertIn("质量检查", payload["content"])
        self.assertIn("与拣货单一致", payload["content"])
        db.close()

    def test_replace_document_record_replaces_entire_chunk_group(self) -> None:
        db, document_dataset = self._dataset("Replace document")
        long_document = (
            "# Long guide\n\n" + ("A" * 4200) + "\n\n# End\n\nLast section"
        ).encode("utf-8")
        document_table, _ = self._ingest(
            db,
            document_dataset,
            filename="long-guide.md",
            content=long_document,
            template_code="document_standard",
        )
        before_records = current_table_records(db, document_table)
        self.assertGreaterEqual(len(before_records), 2)
        expected_record = sorted(
            before_records,
            key=lambda item: int(
                (item.get("payload") or {}).get("chunkIndex") or 0
            ),
        )[0]
        expected_stable_id = stable_record_id_for_table(
            dataset_id=document_dataset.id,
            table=document_table,
            fingerprint=str(expected_record.get("fingerprint") or ""),
            record_key=str(expected_record.get("record_key") or ""),
        )

        replacement = b"# Replacement\n\nThis is the corrected short document."
        with (
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            preview = client.post(
                (
                    f"/api/datasets/{document_dataset.id}/tables/"
                    f"{document_table.id}/records/{before_records[0]['id']}/replace-file/preview"
                ),
                files={"file": ("long-guide.md", replacement, "text/markdown")},
                headers={"x-data-ingestion-space": "default"},
            )
            self.assertEqual(preview.status_code, 200, preview.text)
            self.assertGreaterEqual(preview.json()["passed_records"], 1)
            response = client.post(
                (
                    f"/api/datasets/{document_dataset.id}/tables/"
                    f"{document_table.id}/records/{before_records[0]['id']}/replace-file"
                ),
                data={
                    "reason": "替换整份文档",
                    "expected_current_run_id": document_table.current_run_id,
                    "confirm": "true",
                },
                files={"file": ("long-guide.md", replacement, "text/markdown")},
                headers={"x-data-ingestion-space": "default"},
            )

        self.assertEqual(response.status_code, 200, response.text)
        db.expire_all()
        refreshed = db.get(DatasetTable, document_table.id)
        current = current_table_records(db, refreshed)
        self.assertEqual(len(current), 1)
        current_stable_id = stable_record_id_for_table(
            dataset_id=document_dataset.id,
            table=refreshed,
            fingerprint=str(current[0].get("fingerprint") or ""),
            record_key=str(current[0].get("record_key") or ""),
        )
        self.assertEqual(
            current_stable_id,
            expected_stable_id,
        )
        self.assertIn("corrected short document", current[0]["payload"]["content"])
        self.assertEqual(refreshed.current_version_number, 2)

        second_replacement = b"# Replacement v3\n\nSecond atomic replacement."
        with (
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            second_response = client.post(
                (
                    f"/api/datasets/{document_dataset.id}/tables/"
                    f"{document_table.id}/records/current-after-first"
                    "/replace-file"
                ).replace("current-after-first", str(current[0]["id"])),
                data={
                    "reason": "",
                    "expected_current_run_id": refreshed.current_run_id,
                    "confirm": "true",
                },
                files={
                    "file": (
                        "long-guide.md",
                        second_replacement,
                        "text/markdown",
                    )
                },
                headers={"x-data-ingestion-space": "default"},
            )
        self.assertEqual(second_response.status_code, 200, second_response.text)
        second_run = db.get(
            IngestionRun,
            second_response.json()["run_id"],
        )
        self.assertEqual(
            second_run.change_reason,
            "上传覆盖：long-guide.md",
        )
        db.expire_all()
        refreshed_again = db.get(DatasetTable, document_table.id)
        current_again = current_table_records(db, refreshed_again)
        self.assertEqual(len(current_again), 1)
        self.assertIn(
            "Second atomic replacement",
            current_again[0]["payload"]["content"],
        )
        self.assertEqual(
            stable_record_id_for_table(
                dataset_id=document_dataset.id,
                table=refreshed_again,
                fingerprint=str(current_again[0].get("fingerprint") or ""),
                record_key=str(current_again[0].get("record_key") or ""),
            ),
            expected_stable_id,
        )
        self.assertEqual(refreshed_again.current_version_number, 3)
        db.close()

    def test_shared_operation_batch_groups_versions_across_pipelines(self) -> None:
        db, dataset = self._dataset("Shared operation batch")
        table, first_run = self._ingest(
            db,
            dataset,
            filename="customers.csv",
            content=b"customer_id,name\nC1,Alpha\n",
            template_code="tabular_standard",
        )
        batch_id = str(first_run.batch_id or "")
        self.assertTrue(batch_id)
        tables = [table]
        tables.append(
            self._ingest(
                db,
                dataset,
                filename="orders.csv",
                content=b"order_id,amount\nO1,10\n",
                template_code="tabular_standard",
                batch_id=batch_id,
            )[0]
        )
        document_table = None
        for index in range(3):
            document_table, _ = self._ingest(
                db,
                dataset,
                filename=f"guide-{index}.md",
                content=f"# Guide {index}\n\nShort document {index}.".encode("utf-8"),
                template_code="document_standard",
                batch_id=batch_id,
            )
        assert document_table is not None
        tables.append(document_table)
        structured_table = None
        for index in range(2):
            structured_table, _ = self._ingest(
                db,
                dataset,
                filename=f"items-{index}.json",
                content=(
                    f'[{{"id": "I{index}", "title": "Item {index}"}}]'
                ).encode("utf-8"),
                template_code="structured_standard",
                batch_id=batch_id,
            )
        assert structured_table is not None
        tables.append(structured_table)
        media_table = None
        for index, color in enumerate(((255, 0, 0), (0, 0, 255))):
            media_table, _ = self._ingest(
                db,
                dataset,
                filename=f"image-{index}.png",
                content=_image_bytes(color),
                template_code="media_standard",
                batch_id=batch_id,
            )
        assert media_table is not None
        tables.append(media_table)

        db.expire_all()
        refreshed_dataset = db.get(Dataset, dataset.id)
        self.assertEqual(refreshed_dataset.current_version_number, 1)
        for table in tables:
            refreshed_table = db.get(DatasetTable, table.id)
            self.assertEqual(refreshed_table.current_version_number, 1)

        with (
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            document_versions = client.get(
                (
                    f"/api/datasets/{dataset.id}/tables/"
                    f"{document_table.id}/versions"
                ),
                headers={"x-data-ingestion-space": "default"},
            )
            document_items = document_versions.json().get("items", [])
            all_versions = client.get(
                "/api/versions",
                params={"dataset_id": dataset.id, "page_size": 50},
                headers={"x-data-ingestion-space": "default"},
            )
            document_version_records = (
                client.get(
                    (
                        f"/api/datasets/{dataset.id}/tables/"
                        f"{document_table.id}/versions/"
                        f"{document_items[0]['run_id']}/records"
                    ),
                    headers={"x-data-ingestion-space": "default"},
                )
                if document_items
                else None
            )

        self.assertEqual(document_versions.status_code, 200, document_versions.text)
        self.assertEqual(len(document_items), 1)
        self.assertEqual(document_items[0]["version_number"], 1)
        self.assertTrue(document_items[0]["is_current"])
        self.assertEqual(document_items[0]["file_count"], 3)
        self.assertEqual(document_items[0]["inserted_count"], 3)
        self.assertEqual(
            set(document_items[0]["file_names"]),
            {"guide-0.md", "guide-1.md", "guide-2.md"},
        )
        self.assertIsNotNone(document_version_records)
        assert document_version_records is not None
        self.assertEqual(
            document_version_records.status_code,
            200,
            document_version_records.text,
        )
        self.assertEqual(document_version_records.json()["total"], 3)
        self.assertEqual(
            document_version_records.json()["source"],
            "snapshot",
        )
        self.assertEqual(all_versions.status_code, 200, all_versions.text)
        all_items = all_versions.json()["items"]
        self.assertEqual(len(all_items), 5)
        self.assertTrue(all(item["version_number"] == 1 for item in all_items))
        self.assertEqual(all_versions.json()["total"], 5)
        db.close()

    def test_excel_dedupes_same_sheet_content_across_names(self) -> None:
        db, dataset = self._dataset("Excel cross-name dedupe")
        first_content = _workbook_bytes(
            "Sheet A",
            [["id", "name"], [1, "alpha"], [2, "beta"]],
        )
        second_content = _workbook_bytes(
            "Sheet B",
            [["id", "name"], [1, "alpha"], [2, "beta"]],
        )
        plans = prepare_excel_sheet_runs(
            db,
            base_dataset=dataset,
            filename="orders-a.xlsx",
            content=first_content,
            template_code="tabular_standard",
            source_id=None,
            space_id="default",
        )
        self.assertFalse(plans[0].duplicate)
        run_pipeline(plans[0].run.id, "default")
        db.expire_all()
        repeated = prepare_excel_sheet_runs(
            db,
            base_dataset=db.get(Dataset, dataset.id),
            filename="orders-b.xlsx",
            content=second_content,
            template_code="tabular_standard",
            source_id=None,
            space_id="default",
        )
        self.assertTrue(repeated[0].duplicate)
        self.assertEqual(repeated[0].table.id, plans[0].table.id)
        self.assertEqual(
            db.get(Dataset, dataset.id).current_version_number,
            1,
        )
        db.close()

    def test_document_ocr_media_use_one_table_per_pipeline(self) -> None:
        db, document_dataset = self._dataset("Unified document")
        document_one, _, _ = match_or_create_dataset_table(
            db,
            dataset=document_dataset,
            inspection=inspect_file(
                "a.txt",
                b"first document",
            ),
            filename="a.txt",
            template_code="document_standard",
            source_object="a.txt",
        )
        document_two, _, _ = match_or_create_dataset_table(
            db,
            dataset=document_dataset,
            inspection=inspect_file(
                "b.md",
                b"# second document\n\ncontent",
            ),
            filename="b.md",
            template_code="document_standard",
            source_object="b.md",
        )
        self.assertEqual(document_one.id, document_two.id)

        db2, ocr_dataset = self._dataset("Unified OCR")
        image_inspection = {
            "file_type": "image",
            "columns": [],
            "rows": [],
            "metadata": {},
        }
        pdf_inspection = {
            "file_type": "pdf",
            "columns": [],
            "rows": [],
            "metadata": {},
        }
        ocr_one, _, _ = match_or_create_dataset_table(
            db2,
            dataset=ocr_dataset,
            inspection=image_inspection,
            filename="scan.png",
            template_code="ocr_standard",
            source_object="scan.png",
        )
        ocr_two, _, _ = match_or_create_dataset_table(
            db2,
            dataset=ocr_dataset,
            inspection=pdf_inspection,
            filename="scan.pdf",
            template_code="ocr_standard",
            source_object="scan.pdf",
        )
        self.assertEqual(ocr_one.id, ocr_two.id)

        db3, media_dataset = self._dataset("Unified media")
        media_one, _, _ = match_or_create_dataset_table(
            db3,
            dataset=media_dataset,
            inspection={**image_inspection, "media_type": "image/png"},
            filename="a.png",
            template_code="media_standard",
            source_object="a.png",
        )
        media_two, _, _ = match_or_create_dataset_table(
            db3,
            dataset=media_dataset,
            inspection={
                "file_type": "video",
                "columns": [],
                "rows": [],
                "metadata": {},
                "media_type": "video/mp4",
            },
            filename="b.mp4",
            template_code="media_standard",
            source_object="b.mp4",
        )
        self.assertEqual(media_one.id, media_two.id)
        db.close()
        db2.close()
        db3.close()

    def test_same_batch_media_runs_share_display_current_version(self) -> None:
        db, dataset = self._dataset("Same batch media display")
        first_content = _image_bytes((210, 30, 30))
        first_table, first_run = self._ingest(
            db,
            dataset,
            filename="photo-a.png",
            content=first_content,
            template_code="media_standard",
        )
        batch_id = str(first_run.batch_id)
        second_table, second_run = self._ingest(
            db,
            dataset,
            filename="photo-b.png",
            content=_image_bytes((30, 210, 30)),
            template_code="media_standard",
            batch_id=batch_id,
        )
        self.assertEqual(first_table.id, second_table.id)
        self.assertEqual(first_run.version_number, 1)
        self.assertEqual(second_run.version_number, 1)
        self.assertFalse(first_run.is_current)
        self.assertTrue(second_run.is_current)

        with (
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            page = client.get(
                "/api/runs/page",
                params={"dataset_id": dataset.id, "page_size": 100},
                headers={"x-data-ingestion-space": "default"},
            )
            self.assertEqual(page.status_code, 200, page.text)
            page_items = {
                item["id"]: item
                for item in page.json()["items"]
            }
            self.assertTrue(page_items[first_run.id]["is_current"])
            self.assertTrue(page_items[second_run.id]["is_current"])
            detail = client.get(
                f"/api/runs/{first_run.id}",
                headers={"x-data-ingestion-space": "default"},
            )
            self.assertEqual(detail.status_code, 200, detail.text)
            self.assertTrue(detail.json()["is_current"])
            listed = client.get(
                "/api/runs",
                params={"dataset_id": dataset.id, "limit": 100},
                headers={"x-data-ingestion-space": "default"},
            )
            self.assertEqual(listed.status_code, 200, listed.text)
            listed_flags = {
                item["id"]: item["is_current"]
                for item in listed.json()
            }
            self.assertTrue(listed_flags[first_run.id])
            self.assertTrue(listed_flags[second_run.id])
            overview = client.get(
                "/api/overview",
                headers={"x-data-ingestion-space": "default"},
            )
            self.assertEqual(overview.status_code, 200, overview.text)
            overview_flags = {
                item["id"]: item["is_current"]
                for item in overview.json()["recent_runs"]
            }
            self.assertTrue(overview_flags[first_run.id])
            self.assertTrue(overview_flags[second_run.id])
            exported_rows = list(
                iter_table_export_rows(
                    db,
                    dataset=dataset,
                    table=first_table,
                    include_history=True,
                    filters={},
                )
            )
            self.assertEqual(len(exported_rows), 2)
            self.assertEqual(
                {row["run_id"] for row in exported_rows},
                {first_run.id, second_run.id},
            )
            self.assertTrue(
                all(row["is_current"] for row in exported_rows)
            )
            records = client.get(
                (
                    f"/api/datasets/{dataset.id}/tables/"
                    f"{first_table.id}/records"
                ),
                params={"page_size": 100},
                headers={"x-data-ingestion-space": "default"},
            )
            self.assertEqual(records.status_code, 200, records.text)
            first_record = next(
                item
                for item in records.json()["items"]
                if item["run_id"] == first_run.id
            )
            record_detail = client.get(
                (
                    f"/api/datasets/{dataset.id}/tables/"
                    f"{first_table.id}/records/{first_record['id']}"
                ),
                headers={"x-data-ingestion-space": "default"},
            )
            self.assertEqual(
                record_detail.status_code,
                200,
                record_detail.text,
            )
            self.assertTrue(record_detail.json()["run"]["is_current"])
            table_versions = client.get(
                (
                    f"/api/datasets/{dataset.id}/tables/"
                    f"{first_table.id}/versions"
                ),
                headers={"x-data-ingestion-space": "default"},
            )
            self.assertEqual(
                table_versions.status_code,
                200,
                table_versions.text,
            )
            table_version_items = table_versions.json()["items"]
            self.assertEqual(len(table_version_items), 1)
            self.assertTrue(table_version_items[0]["is_current"])
            version_detail = client.get(
                (
                    f"/api/datasets/{dataset.id}/tables/"
                    f"{first_table.id}/versions/{first_run.id}"
                ),
                headers={"x-data-ingestion-space": "default"},
            )
            self.assertEqual(
                version_detail.status_code,
                200,
                version_detail.text,
            )
            self.assertTrue(version_detail.json()["is_current"])
            dataset_versions = client.get(
                f"/api/datasets/{dataset.id}/versions",
                headers={"x-data-ingestion-space": "default"},
            )
            self.assertEqual(
                dataset_versions.status_code,
                200,
                dataset_versions.text,
            )
            dataset_version_items = dataset_versions.json()["items"]
            self.assertEqual(len(dataset_version_items), 2)
            self.assertTrue(
                all(item["is_current"] for item in dataset_version_items)
            )
            duplicate_response = client.post(
                "/api/runs",
                data={
                    "dataset_id": dataset.id,
                    "template_code": "media_standard",
                    "batch_id": batch_id,
                },
                files={
                    "file": (
                        "photo-a-copy.png",
                        first_content,
                        "image/png",
                    )
                },
                headers={"x-data-ingestion-space": "default"},
            )
            self.assertEqual(
                duplicate_response.status_code,
                200,
                duplicate_response.text,
            )
            duplicate_payload = duplicate_response.json()
            self.assertTrue(duplicate_payload["duplicate"])
            self.assertEqual(duplicate_payload["id"], first_run.id)
            self.assertTrue(duplicate_payload["is_current"])

        _, third_run = self._ingest(
            db,
            dataset,
            filename="photo-c.png",
            content=_image_bytes((30, 30, 210)),
            template_code="media_standard",
        )
        self.assertEqual(third_run.version_number, 2)
        self.assertTrue(third_run.is_current)
        with (
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            page = client.get(
                "/api/runs/page",
                params={"dataset_id": dataset.id, "page_size": 100},
                headers={"x-data-ingestion-space": "default"},
            )
            page_items = {
                item["id"]: item
                for item in page.json()["items"]
            }
            self.assertFalse(page_items[first_run.id]["is_current"])
            self.assertFalse(page_items[second_run.id]["is_current"])
            self.assertTrue(page_items[third_run.id]["is_current"])
        db.expire_all()
        self.assertFalse(db.get(IngestionRun, first_run.id).is_current)
        db.close()

    def test_table_contract_quality_only_checks_pipeline_business_fields(
        self,
    ) -> None:
        cases: list[tuple[str, str, str, int]] = []

        db, tabular_dataset = self._dataset("Quality tabular")
        tabular_table, _ = self._ingest(
            db,
            tabular_dataset,
            filename="quality-orders.csv",
            content=b"id,name\n1,alpha\n2,beta\n",
            template_code="tabular_standard",
        )
        cases.append(
            (
                tabular_dataset.id,
                tabular_dataset.name,
                tabular_table.id,
                2,
            )
        )
        db.close()

        db, structured_dataset = self._dataset("Quality structured")
        structured_table, _ = self._ingest(
            db,
            structured_dataset,
            filename="quality-events.json",
            content=b'[{"id":"1","name":"alpha"}]',
            template_code="structured_standard",
        )
        cases.append(
            (
                structured_dataset.id,
                structured_dataset.name,
                structured_table.id,
                2,
            )
        )
        db.close()

        db, document_dataset = self._dataset("Quality document")
        document_table, _ = self._ingest(
            db,
            document_dataset,
            filename="quality-guide.md",
            content=b"# Guide\n\nComplete document content.",
            template_code="document_standard",
        )
        cases.append(
            (
                document_dataset.id,
                document_dataset.name,
                document_table.id,
                1,
            )
        )
        db.close()

        db, ocr_dataset = self._dataset("Quality OCR")
        ocr_table, _ = self._ingest_ocr_pages(
            db,
            ocr_dataset,
            filename="quality-scan.png",
            color=(20, 30, 40),
            texts=["Recognized OCR text"],
        )
        cases.append(
            (
                ocr_dataset.id,
                ocr_dataset.name,
                ocr_table.id,
                1,
            )
        )
        db.close()

        db, media_dataset = self._dataset("Quality media")
        media_table, _ = self._ingest(
            db,
            media_dataset,
            filename="quality-photo.png",
            content=_image_bytes((50, 60, 70)),
            template_code="media_standard",
        )
        cases.append(
            (
                media_dataset.id,
                media_dataset.name,
                media_table.id,
                0,
            )
        )
        db.close()

        with (
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            for dataset_id, dataset_name, table_id, expected_fields in cases:
                response = client.get(
                    (
                        f"/api/datasets/{dataset_id}/tables/"
                        f"{table_id}/contract"
                    ),
                    headers={"x-data-ingestion-space": "default"},
                )
                self.assertEqual(response.status_code, 200, response.text)
                quality = response.json()["quality"]
                self.assertEqual(
                    quality["field_count"],
                    expected_fields,
                    (dataset_name, quality),
                )
                self.assertEqual(
                    quality["completeness"],
                    1.0,
                    (dataset_name, quality),
                )
                self.assertEqual(
                    quality["issues"],
                    [],
                    (dataset_name, quality),
                )

    def test_auto_scan_does_not_silently_overwrite_manual_edit(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source_path = root / "orders.csv"
            source_path.write_text(
                "id,name\n1,alpha\n",
                encoding="utf-8",
            )
            db, dataset = self._dataset("Auto scan manual conflict")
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
            table = tables_for_dataset(db, dataset.id)[0]
            current = current_table_records(db, table)[0]
            update_table_records(
                db,
                table=table,
                updates=[
                    {
                        "record_id": current["id"],
                        "payload": {"name": "manual-value"},
                    }
                ],
                expected_current_run_id=table.current_run_id,
                reason="人工修正",
                actor="tester",
                confirm=True,
            )
            db.expire_all()
            table = db.get(DatasetTable, table.id)
            manual_run = db.get(IngestionRun, table.current_run_id)
            self.assertIsNotNone(manual_run)
            self.assertEqual(manual_run.operation_type, "edit")
            scan_source_object = (
                manual_run.source_object or str(source_path)
            )
            with self.assertRaisesRegex(ValueError, "人工修改"):
                scheduler._ingest(
                    db,
                    job,
                    filename="orders.csv",
                    content=b"id,name\n1,source-value\n",
                    space_id="default",
                    dataset_id=dataset.id,
                    template_code="tabular_standard",
                    source_object=scan_source_object,
                    source_context={"kind": "file"},
                    replace_source_object=True,
                    dedupe_existing_file=False,
                )
            db.expire_all()
            table = db.get(DatasetTable, table.id)
            self.assertEqual(
                current_table_records(db, table)[0]["payload"]["name"],
                "manual-value",
            )
            db.close()

    def test_auto_scan_groups_files_from_one_scan_run_into_one_version(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for index in range(3):
                (root / f"orders-{index}.csv").write_text(
                    f"order_id,name\nO{index},Item {index}\n",
                    encoding="utf-8",
                )
            db, dataset = self._dataset("Auto scan shared batch")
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
                template_code="tabular_standard",
                scan_type="local",
                path=str(root),
                file_pattern="*.csv",
                enabled=True,
            )
            db.add(job)
            db.flush()
            scan_run = AutoScanRun(
                job_id=job.id,
                source_id=source.id,
                scope="full",
                status="running",
                started_at=utc_now(),
            )
            db.add(scan_run)
            db.commit()
            scheduler = AutoScanScheduler()
            with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
                scheduler._scan_local(
                    db,
                    job,
                    source,
                    "default",
                    scan_run=scan_run,
                )
            db.expire_all()
            runs = list(
                db.scalars(
                    select(IngestionRun).where(
                        IngestionRun.dataset_id == dataset.id,
                        IngestionRun.status == "success",
                    )
                ).all()
            )
            self.assertEqual(len(runs), 3)
            table_ids = {run.table_id for run in runs}
            self.assertEqual(len(table_ids), 1)
            auto_table = db.get(DatasetTable, next(iter(table_ids)))
            self.assertEqual(auto_table.record_count, 3)
            self.assertEqual({run.batch_id for run in runs}, {runs[0].batch_id})
            self.assertTrue(all(run.version_number == 1 for run in runs))
            self.assertTrue(
                all(
                    db.get(DatasetTable, table_id).current_version_number == 1
                    for table_id in table_ids
                )
            )
            refreshed_dataset = db.get(Dataset, dataset.id)
            self.assertEqual(refreshed_dataset.current_version_number, 1)
            db.close()

    def test_dataset_and_table_delete_restore_api_flow(self) -> None:
        db, dataset = self._dataset("Delete restore API")
        table, _ = self._ingest(
            db,
            dataset,
            filename="orders.csv",
            content=b"id,name\n1,alpha\n",
            template_code="tabular_standard",
        )
        headers = {"x-data-ingestion-space": "default"}
        with (
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            dataset_versions = client.get(
                f"/api/datasets/{dataset.id}/versions",
                headers=headers,
            )
            self.assertEqual(
                dataset_versions.status_code,
                200,
                dataset_versions.text,
            )
            rejected_permanent_delete = client.delete(
                f"/api/datasets/{dataset.id}/tables/{table.id}",
                headers=headers,
                params={
                    "reason": "未确认的彻底删除",
                    "confirm": "false",
                    "permanent": "true",
                },
            )
            self.assertEqual(
                rejected_permanent_delete.status_code,
                400,
                rejected_permanent_delete.text,
            )
            db.expire_all()
            self.assertIsNotNone(db.get(DatasetTable, table.id))
            delete_table = client.delete(
                f"/api/datasets/{dataset.id}/tables/{table.id}",
                headers=headers,
                params={
                    "reason": "删除当前表",
                    "confirm": "true",
                    "permanent": "false",
                },
            )
            self.assertEqual(delete_table.status_code, 204, delete_table.text)
            restore_table = client.post(
                f"/api/datasets/{dataset.id}/tables/{table.id}/restore",
                headers=headers,
                json={"reason": "恢复当前表", "confirm": True},
            )
            self.assertEqual(restore_table.status_code, 200, restore_table.text)
            delete_dataset = client.delete(
                f"/api/datasets/{dataset.id}",
                headers=headers,
                params={
                    "reason": "删除数据集",
                    "confirm": "true",
                    "permanent": "false",
                },
            )
            self.assertEqual(
                delete_dataset.status_code,
                204,
                delete_dataset.text,
            )
            db.expire_all()
            self.assertEqual(
                db.get(Dataset, dataset.id).lifecycle_status,
                "deleted",
            )
            restore_dataset = client.post(
                f"/api/datasets/{dataset.id}/restore",
                headers=headers,
                json={"reason": "恢复数据集", "confirm": True},
            )
            self.assertEqual(
                restore_dataset.status_code,
                200,
                restore_dataset.text,
            )
        db.expire_all()
        self.assertEqual(
            db.get(Dataset, dataset.id).lifecycle_status,
            "active",
        )
        db.close()

    def test_backfill_does_not_promote_noop_runs_to_versions(self) -> None:
        db, dataset = self._dataset("Noop backfill")
        table, first_run = self._ingest(
            db,
            dataset,
            filename="orders.csv",
            content=b"id,name\n1,alpha\n",
            template_code="tabular_standard",
        )
        noop = create_ingestion_run(
            db,
            filename="orders-copy.csv",
            content=b"id,name\n1,alpha\n",
            dataset_id=dataset.id,
            table_id=table.id,
            template_code="tabular_standard",
            source_object="orders-copy.csv",
            source_context={"kind": "file"},
        )
        run_pipeline(noop.id, "default")
        db.expire_all()
        noop = db.get(IngestionRun, noop.id)
        self.assertEqual(noop.status, "success")
        self.assertEqual(noop.version_number, 0)
        _backfill_versions_for_table(db, db.get(DatasetTable, table.id))
        backfill_dataset_versions(db)
        db.expire_all()
        self.assertEqual(db.get(IngestionRun, noop.id).version_number, 0)
        self.assertEqual(
            db.get(DatasetTable, table.id).current_version_number,
            1,
        )
        self.assertEqual(
            db.get(Dataset, dataset.id).current_version_number,
            1,
        )
        self.assertEqual(
            db.get(IngestionRun, first_run.id).version_number,
            1,
        )
        db.close()

    def test_logically_deleted_table_does_not_block_reupload_dedupe(self) -> None:
        db, dataset = self._dataset("Reupload after delete")
        content = b"id,name\n1,alpha\n"
        table, _ = self._ingest(
            db,
            dataset,
            filename="orders.csv",
            content=content,
            template_code="tabular_standard",
        )
        logical_delete_dataset_table(
            db,
            table=table,
            expected_current_run_id=table.current_run_id,
            reason="删除表",
            actor="tester",
            confirm=True,
        )
        duplicate = find_duplicate_ingestion_run(
            db,
            dataset_id=dataset.id,
            fingerprint=__import__("hashlib").sha256(content).hexdigest(),
            template_code="tabular_standard",
            dedupe_fingerprint=ingestion_dedupe_fingerprint(content),
        )
        self.assertIsNone(duplicate)
        db.close()

    def test_backfill_preserves_existing_versions_when_timestamps_tie(self) -> None:
        db, dataset = self._dataset("Backfill stable versions")
        table, _ = self._ingest(
            db,
            dataset,
            filename="orders.csv",
            content=b"id,name\n1,alpha\n2,beta\n",
            template_code="tabular_standard",
        )
        fixed = datetime(2026, 12, 21, 12, 0, 0, tzinfo=UTC)
        with patch("app.version_service.utc_now", return_value=fixed):
            for value in ("alpha-2", "alpha-3"):
                table = db.get(DatasetTable, table.id)
                target = next(
                    item
                    for item in current_table_records(db, table)
                    if item["payload"]["id"] == "1"
                )
                update_table_records(
                    db,
                    table=table,
                    updates=[
                        {
                            "record_id": target["id"],
                            "payload": {"name": value},
                        }
                    ],
                    expected_current_run_id=table.current_run_id,
                    reason=f"修正为 {value}",
                    actor="tester",
                    confirm=True,
                )
                db.expire_all()
        marker_batch = IngestionBatch(
            dataset_id=dataset.id,
            original_name="dataset-marker",
            file_sha256="dataset-marker",
            status="success",
        )
        db.add(marker_batch)
        db.flush()
        marker = IngestionRun(
            dataset_id=dataset.id,
            table_id=None,
            batch_id=marker_batch.id,
            template_code="dataset",
            status="success",
            original_name="dataset-marker",
            fingerprint="dataset-marker",
            inserted_count=1,
            dataset_version_number=4,
            operation_type="dataset_marker",
            finished_at=fixed,
            created_at=fixed,
        )
        db.add(marker)
        db.commit()
        db.expire_all()
        expected = {
            "alpha-2": (2, 2),
            "alpha-3": (3, 3),
        }
        before = {
            item["payload"].get("name"): (
                db.get(IngestionRun, item["run_id"]).version_number,
                db.get(IngestionRun, item["run_id"]).dataset_version_number,
            )
            for item in current_table_records(
                db,
                db.get(DatasetTable, table.id),
            )
        }
        self.assertEqual(before["alpha-3"], expected["alpha-3"])
        _backfill_versions_for_table(
            db,
            db.get(DatasetTable, table.id),
        )
        backfill_dataset_versions(db)
        db.expire_all()
        self.assertEqual(
            db.get(Dataset, dataset.id).current_version_number,
            4,
        )
        self.assertEqual(
            db.get(Dataset, dataset.id).current_run_id,
            marker.id,
        )
        self.assertEqual(
            db.get(DatasetTable, table.id).current_version_number,
            3,
        )
        versions = sorted(
            (
                run.version_number,
                run.dataset_version_number,
                run.operation_type,
            )
            for run in db.scalars(
                select(IngestionRun).where(
                    IngestionRun.table_id == table.id
                )
            )
        )
        self.assertEqual(
            versions,
            [
                (1, 1, "ingest"),
                (2, 2, "edit"),
                (3, 3, "edit"),
            ],
        )
        db.close()

    def test_manual_edit_enforces_types_and_readonly_identifiers(self) -> None:
        db, dataset = self._dataset("Typed edit")
        table, _ = self._ingest(
            db,
            dataset,
            filename="typed.csv",
            content=(
                b"id,amount,active,created_at\n"
                b"1,12.5,true,2026-12-18T10:30:00\n"
            ),
            template_code="tabular_standard",
        )
        target = current_table_records(db, table)[0]
        stable_id = stable_record_id_for_table(
            dataset_id=dataset.id,
            table=table,
            fingerprint=str(target.get("fingerprint") or ""),
            record_key=str(target.get("record_key") or ""),
        )
        with self.assertRaises(RecordValidationError) as invalid_date:
            update_table_records(
                db,
                table=table,
                updates=[
                    {
                        "record_id": target["id"],
                        "stable_record_id": stable_id,
                        "payload": {"created_at": "张三"},
                    }
                ],
                expected_current_run_id=table.current_run_id,
                reason="尝试把日期改为姓名",
                actor="tester",
                confirm=True,
            )
        self.assertTrue(
            any(
                item["field"] == "created_at"
                and item["expected_type"] == "datetime"
                for item in invalid_date.exception.errors
            ),
            invalid_date.exception.errors,
        )
        db.rollback()

        table = db.get(DatasetTable, table.id)
        target = current_table_records(db, table)[0]
        with self.assertRaises(RecordValidationError) as tampered_id:
            update_table_records(
                db,
                table=table,
                updates=[
                    {
                        "record_id": target["id"],
                        "stable_record_id": "tampered-stable-id",
                        "payload": {"amount": 13},
                    }
                ],
                expected_current_run_id=table.current_run_id,
                reason="尝试篡改只读 ID",
                actor="tester",
                confirm=True,
            )
        self.assertTrue(
            any(
                item["field"] == "stable_record_id"
                and item["code"] == "system_field_readonly"
                for item in tampered_id.exception.errors
            ),
            tampered_id.exception.errors,
        )
        db.rollback()
        db.close()

    def test_field_contract_change_is_explicit_and_validates_all_records(self) -> None:
        db, dataset = self._dataset("Field contract")
        table, _ = self._ingest(
            db,
            dataset,
            filename="contract.csv",
            content=b"id,created_at,name\n1,2026-12-18T10:30:00,alpha\n2,2026-12-19T10:30:00,beta\n",
            template_code="tabular_standard",
        )
        target = current_table_records(db, table)[0]
        with self.assertRaises(RecordValidationError):
            update_table_records(
                db,
                table=table,
                updates=[
                    {
                        "record_id": target["id"],
                        "payload": {
                            "id": "1",
                            "created_at": "2026-12-18T10:30:00",
                            "title": "alpha",
                        },
                    }
                ],
                expected_current_run_id=table.current_run_id,
                reason="未声明契约直接改列名",
                actor="tester",
                confirm=True,
                replace_editable_payload=True,
            )
        db.rollback()

        table = db.get(DatasetTable, table.id)
        current = current_table_records(db, table)
        updates = []
        for item in current:
            payload = dict(item["payload"])
            payload["title"] = payload.pop("name")
            updates.append(
                {
                    "record_id": item["id"],
                    "payload": payload,
                }
            )
        result = update_table_records(
            db,
            table=table,
            updates=updates,
            expected_current_run_id=table.current_run_id,
            reason="显式将 name 改名为 title",
            actor="tester",
            confirm=True,
            replace_editable_payload=True,
            field_schema=[
                {
                    "name": "id",
                    "data_type": "integer",
                    "nullable": False,
                    "primary_key": False,
                    "position": 1,
                },
                {
                    "name": "created_at",
                    "data_type": "datetime",
                    "nullable": False,
                    "primary_key": False,
                    "position": 2,
                },
                {
                    "name": "title",
                    "data_type": "string",
                    "nullable": True,
                    "primary_key": False,
                    "position": 3,
                },
            ],
            field_mappings={"name": "title"},
        )
        self.assertTrue(result["contract_changed"])
        db.expire_all()
        refreshed = db.get(DatasetTable, table.id)
        self.assertEqual(
            [item["name"] for item in refreshed.field_schema],
            ["id", "created_at", "title"],
        )
        self.assertTrue(
            all("title" in item["payload"] for item in current_table_records(db, refreshed))
        )
        db.close()

    def test_replace_preview_and_same_content_still_create_version(self) -> None:
        db, dataset = self._dataset("Replace preview")
        content = b"id,created_at,amount\n1,2026-12-18T10:30:00,12.5\n"
        table, first_run = self._ingest(
            db,
            dataset,
            filename="orders.csv",
            content=content,
            template_code="tabular_standard",
        )
        headers = {"x-data-ingestion-space": "default"}
        with (
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            preview = client.post(
                f"/api/datasets/{dataset.id}/tables/{table.id}/replace-file/preview",
                headers=headers,
                files={"file": ("orders.csv", content, "text/csv")},
            )
            self.assertEqual(preview.status_code, 200, preview.text)
            preview_body = preview.json()
            self.assertEqual(preview_body["total_records"], 1)
            self.assertEqual(preview_body["passed_records"], 1)
            self.assertEqual(preview_body["rejected_count"], 0)

            invalid_preview = client.post(
                f"/api/datasets/{dataset.id}/tables/{table.id}/replace-file/preview",
                headers=headers,
                files={
                    "file": (
                        "orders.csv",
                        "id,created_at,amount\n2,张三,not-a-number\n".encode("utf-8"),
                        "text/csv",
                    )
                },
            )
            self.assertEqual(invalid_preview.status_code, 200, invalid_preview.text)
            self.assertGreaterEqual(invalid_preview.json()["rejected_count"], 1)

            replaced = client.post(
                f"/api/datasets/{dataset.id}/tables/{table.id}/replace-file",
                headers=headers,
                files={"file": ("orders.csv", content, "text/csv")},
                data={
                    "reason": "",
                    "expected_current_run_id": first_run.id,
                    "confirm": "true",
                },
            )
            self.assertEqual(replaced.status_code, 200, replaced.text)
            body = replaced.json()
            self.assertFalse(body["no_change"])
            self.assertEqual(body["version_number"], 2)

        db.expire_all()
        refreshed = db.get(DatasetTable, table.id)
        self.assertEqual(refreshed.current_version_number, 2)
        latest = db.get(IngestionRun, refreshed.current_run_id)
        self.assertEqual(latest.operation_type, "replace")
        self.assertEqual(latest.version_number, 2)
        self.assertEqual(
            latest.change_reason,
            "上传覆盖整表：orders.csv",
        )
        db.close()

    def test_replace_updates_schema_and_preview_counts_duplicate_rows(self) -> None:
        db, dataset = self._dataset("Replace schema update")
        content = b"id,created_at,amount\n1,2026-12-18T10:30:00,12.5\n"
        table, first_run = self._ingest(
            db,
            dataset,
            filename="orders.csv",
            content=content,
            template_code="tabular_standard",
        )
        replacement = (
            b"id,created_at,total_amount\n"
            b"1,2026-12-18T10:30:00,15.5\n"
            b"1,2026-12-18T10:30:00,15.5\n"
        )
        with (
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            preview = client.post(
                f"/api/datasets/{dataset.id}/tables/{table.id}/replace-file/preview",
                headers={"x-data-ingestion-space": "default"},
                files={
                    "file": (
                        "orders-v2.csv",
                        replacement,
                        "text/csv",
                    )
                },
            )
            self.assertEqual(preview.status_code, 200, preview.text)
            preview_body = preview.json()
            self.assertEqual(preview_body["total_records"], 2)
            self.assertEqual(preview_body["passed_records"], 1)
            self.assertEqual(preview_body["duplicate_rows"], 1)
            self.assertEqual(preview_body["rejected_count"], 0)
            self.assertIn(
                "total_amount",
                preview_body["field_diff"]["added"],
            )
            self.assertIn(
                "amount",
                preview_body["field_diff"]["removed"],
            )

            replaced = client.post(
                f"/api/datasets/{dataset.id}/tables/{table.id}/replace-file",
                headers={"x-data-ingestion-space": "default"},
                files={
                    "file": (
                        "orders-v2.csv",
                        replacement,
                        "text/csv",
                    )
                },
                data={
                    "reason": "覆盖并更新字段契约",
                    "expected_current_run_id": first_run.id,
                    "confirm": "true",
                },
            )
            self.assertEqual(replaced.status_code, 200, replaced.text)
            self.assertEqual(replaced.json()["version_number"], 2)

        db.expire_all()
        refreshed = db.get(DatasetTable, table.id)
        self.assertEqual(
            [item["name"] for item in refreshed.field_schema],
            ["id", "created_at", "total_amount"],
        )
        current = current_table_records(db, refreshed)
        self.assertEqual(len(current), 1)
        self.assertIn("total_amount", current[0]["payload"])
        self.assertNotIn("amount", current[0]["payload"])
        db.close()

    def test_batch_update_counts_only_records_with_changed_payload(self) -> None:
        db, dataset = self._dataset("Batch update count")
        content = (
            b"id,created_at,amount\n"
            b"A1,2026-12-18T10:30:00,12.5\n"
            b"A2,2026-12-18T11:30:00,20.5\n"
        )
        table, _ = self._ingest(
            db,
            dataset,
            filename="multi.csv",
            content=content,
            template_code="tabular_standard",
        )
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        records = current_table_records(db, table)
        first = records[0]
        second = records[1]
        first_payload = dict(first["payload"])
        first_payload["amount"] = 13.5

        result = update_table_records(
            db,
            table=table,
            updates=[
                {
                    "record_id": first["id"],
                    "payload": first_payload,
                },
                {
                    "record_id": second["id"],
                    "payload": dict(second["payload"]),
                },
            ],
            expected_current_run_id=table.current_run_id,
            reason="只修改一条记录",
            actor="tester",
            confirm=True,
            replace_editable_payload=True,
        )
        self.assertFalse(result["no_change"])
        self.assertEqual(result["updated_count"], 1)

        db.expire_all()
        table = db.get(DatasetTable, table.id)
        current = {
            item["id"]: item for item in current_table_records(db, table)
        }
        self.assertEqual(current[first["id"]]["payload"]["amount"], 13.5)
        self.assertEqual(
            current[second["id"]]["fingerprint"],
            second["fingerprint"],
        )

        no_change = update_table_records(
            db,
            table=table,
            updates=[
                {
                    "record_id": first["id"],
                    "payload": dict(current[first["id"]]["payload"]),
                }
            ],
            expected_current_run_id=table.current_run_id,
            reason="未修改内容",
            actor="tester",
            confirm=True,
            replace_editable_payload=True,
        )
        self.assertTrue(no_change["no_change"])
        db.close()

    def test_auto_generated_reasons_for_edit_delete_and_restore(self) -> None:
        db, dataset = self._dataset("Automatic version reasons")
        table, first_run = self._ingest(
            db,
            dataset,
            filename="items.csv",
            content=b"id,name\nA1,alpha\nA2,beta\n",
            template_code="tabular_standard",
        )
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        first = current_table_records(db, table)[0]
        payload = dict(first["payload"])
        payload["name"] = "alpha2"
        edited = update_table_records(
            db,
            table=table,
            updates=[{"record_id": first["id"], "payload": payload}],
            expected_current_run_id=table.current_run_id,
            reason="",
            actor="tester",
            confirm=True,
            replace_editable_payload=True,
        )
        edit_run = db.get(IngestionRun, edited["run_id"])
        self.assertEqual(
            edit_run.change_reason,
            "人工编辑：修改 1 条记录，字段 name",
        )

        db.expire_all()
        table = db.get(DatasetTable, table.id)
        current = current_table_records(db, table)
        deleted = delete_table_records(
            db,
            table=table,
            identifiers=[current[1]["id"]],
            expected_current_run_id=table.current_run_id,
            reason="",
            actor="tester",
            confirm=True,
        )
        delete_run = db.get(IngestionRun, deleted["run_id"])
        self.assertEqual(
            delete_run.change_reason,
            "人工删除数据：删除 1 条记录",
        )

        db.expire_all()
        table = db.get(DatasetTable, table.id)
        restored = restore_table_version(
            db,
            table=table,
            target_run=first_run,
            expected_current_run_id=deleted["run_id"],
            reason="",
            confirm=True,
            actor="tester",
        )
        restore_run = db.get(IngestionRun, restored["run_id"])
        self.assertEqual(
            restore_run.change_reason,
            "恢复版本：恢复至 v1",
        )
        db.close()

    def test_auto_generated_reason_for_field_contract_change(self) -> None:
        db, dataset = self._dataset("Automatic contract reason")
        table, _ = self._ingest(
            db,
            dataset,
            filename="names.csv",
            content=b"id,name\nA1,alpha\n",
            template_code="tabular_standard",
        )
        db.expire_all()
        table = db.get(DatasetTable, table.id)
        record = current_table_records(db, table)[0]
        result = update_table_records(
            db,
            table=table,
            updates=[
                {
                    "record_id": record["id"],
                    "payload": {"id": "A1", "title": "alpha"},
                }
            ],
            expected_current_run_id=table.current_run_id,
            reason="",
            actor="tester",
            confirm=True,
            replace_editable_payload=True,
            field_schema=[
                {
                    "name": "id",
                    "data_type": "string",
                    "nullable": False,
                    "primary_key": False,
                    "position": 1,
                },
                {
                    "name": "title",
                    "data_type": "string",
                    "nullable": False,
                    "primary_key": False,
                    "position": 2,
                },
            ],
            field_mappings={"name": "title"},
        )
        run = db.get(IngestionRun, result["run_id"])
        self.assertEqual(
            run.change_reason,
            "人工调整字段契约：字段改名 name→title；同步修改 1 条记录",
        )
        db.close()

    def test_versions_endpoint_merges_graph_collection_history(self) -> None:
        db = SessionLocal()
        graph_id = f"g{uuid4().hex[:8]}"
        other_space_graph_id = f"g{uuid4().hex[:8]}"
        collection = ReportGraphCollection(
            id=graph_id,
            space_id="default",
            name=f"图谱版本测试 {graph_id}",
            description="",
            status="active",
            lifecycle_status="active",
            current_version_number=3,
            is_default=False,
            created_by="tester",
        )
        other_space_collection = ReportGraphCollection(
            id=other_space_graph_id,
            space_id="other-space",
            name=f"其他空间图谱 {other_space_graph_id}",
            description="",
            status="active",
            lifecycle_status="active",
            current_version_number=1,
            is_default=False,
            created_by="tester",
        )
        db.add_all([collection, other_space_collection])
        db.flush()
        db.add_all(
            [
                ReportGraphCollectionVersion(
                    space_id="default",
                    graph_id=graph_id,
                    version_number=1,
                    operation_type="create_collection",
                    lifecycle_status="active",
                    reason="创建",
                    actor="tester",
                    snapshot_json={},
                ),
                ReportGraphCollectionVersion(
                    space_id="default",
                    graph_id=graph_id,
                    version_number=2,
                    operation_type="manual_entity_update",
                    lifecycle_status="active",
                    reason="人工修订节点",
                    actor="tester",
                    snapshot_json={},
                ),
                ReportGraphCollectionVersion(
                    space_id="default",
                    graph_id=graph_id,
                    version_number=3,
                    operation_type="manual_entity_create",
                    lifecycle_status="active",
                    reason="人工新增节点",
                    actor="tester",
                    snapshot_json={},
                ),
                ReportGraphCollectionVersion(
                    space_id="other-space",
                    graph_id=other_space_graph_id,
                    version_number=1,
                    operation_type="create_collection",
                    lifecycle_status="active",
                    reason="其他空间",
                    actor="tester",
                    snapshot_json={},
                ),
            ]
        )
        db.commit()

        with (
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            response = client.get(
                "/api/versions",
                params={"source_type": "report_graph", "page_size": 50},
                headers={"x-data-ingestion-space": "default"},
            )

        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        items = [
            item
            for item in body["items"]
            if item.get("graph_id") == graph_id
        ]
        self.assertEqual(len(items), 2)
        self.assertEqual(
            [item["operation_type"] for item in items],
            ["manual_entity_create", "manual_entity_update"],
        )
        self.assertEqual(items[0]["asset_type"], "report_graph_collection")
        self.assertTrue(items[0]["is_current"])
        self.assertEqual(items[0]["dataset_name"], collection.name)
        self.assertNotIn(
            other_space_graph_id,
            {item.get("graph_id") for item in body["items"]},
        )
        self.assertEqual(items[0]["snapshot"], {})

        with (
            patch("app.auth.AUTH_ENABLED", False),
            TestClient(app) as client,
        ):
            filtered_response = client.get(
                "/api/versions",
                params={
                    "asset_type": "report_graph",
                    "graph_id": graph_id,
                    "operation_type": "manual_entity_update",
                    "page_size": 50,
                },
                headers={"x-data-ingestion-space": "default"},
            )
            paged_response = client.get(
                "/api/versions",
                params={
                    "asset_type": "report_graph",
                    "graph_id": graph_id,
                    "page": 1,
                    "page_size": 1,
                },
                headers={"x-data-ingestion-space": "default"},
            )
            dataset_response = client.get(
                "/api/versions",
                params={"asset_type": "dataset", "page_size": 50},
                headers={"x-data-ingestion-space": "default"},
            )

        self.assertEqual(filtered_response.status_code, 200, filtered_response.text)
        filtered = filtered_response.json()
        self.assertEqual(filtered["total"], 1)
        self.assertEqual(
            filtered["items"][0]["operation_type"],
            "manual_entity_update",
        )
        self.assertEqual(paged_response.status_code, 200, paged_response.text)
        paged = paged_response.json()
        self.assertEqual(paged["total"], 2)
        self.assertEqual(len(paged["items"]), 1)
        self.assertEqual(
            paged["items"][0]["operation_type"],
            "manual_entity_create",
        )
        self.assertEqual(
            paged["stats"],
            {
                "datasets_with_versions": 1,
                "graph_libraries_with_versions": 1,
                "graph_versions": 2,
                "current_versions": 1,
                "history_versions": 1,
                "duplicate_skips": 0,
                "latest_updated_at": paged["stats"]["latest_updated_at"],
            },
        )
        self.assertIsNotNone(paged["stats"]["latest_updated_at"])
        self.assertEqual(dataset_response.status_code, 200, dataset_response.text)
        self.assertFalse(
            any(
                item.get("asset_type") == "report_graph_collection"
                for item in dataset_response.json()["items"]
            )
        )

        db.query(ReportGraphCollectionVersion).filter(
            ReportGraphCollectionVersion.graph_id.in_(
                [graph_id, other_space_graph_id]
            )
        ).delete(synchronize_session=False)
        db.query(ReportGraphCollection).filter(
            ReportGraphCollection.id.in_([graph_id, other_space_graph_id])
        ).delete(synchronize_session=False)
        db.commit()
        db.close()


if __name__ == "__main__":
    unittest.main()
