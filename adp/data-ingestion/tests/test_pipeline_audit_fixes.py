# Copyright openbkn.ai
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt.

from __future__ import annotations

import asyncio
import io
import unittest
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

from fastapi.testclient import TestClient
from PIL import Image
from sqlalchemy import select

from app.catalog_sync import CatalogSyncError
from app.database import SessionLocal, init_database
from app.dataset_service import create_dataset_record, prepare_excel_sheet_runs
from app.ingestion_service import (
    IngestionValidationError,
    create_ingestion_run,
    validate_dataset_file_type,
    validate_pipeline_dataset_type,
)
from app.main import (
    app,
    datasets,
    overview,
    sync_catalog_serialized,
)
from app.models import (
    DataAsset,
    Dataset,
    DatasetPublication,
    IngestionRun,
    PipelineTemplate,
)
from app.pipeline import run_pipeline
from app.pipeline_compatibility import pipeline_target_dataset_types
from app.record_storage import (
    drop_dedicated_table,
    insert_dedicated_records,
)
from app.schemas import TemplateOut
from app.seed import seed_database
from app.storage import storage


class PipelineAuditFixTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()
        storage.ensure_ready()
        db = SessionLocal()
        try:
            seed_database(db)
        finally:
            db.close()

    def test_dataset_type_rejects_cross_family_ingestion(self) -> None:
        db = SessionLocal()
        dataset = None
        try:
            dataset = create_dataset_record(
                db,
                name=f"Type test media {uuid4().hex[:8]}",
                description="",
                data_type="media",
            )
            with self.assertRaises(IngestionValidationError) as raised:
                create_ingestion_run(
                    db,
                    filename="rows.csv",
                    content=b"id,value\n1,a\n",
                    dataset_id=dataset.id,
                    template_code="tabular_standard",
                )
            self.assertEqual(raised.exception.status_code, 400)
            mixed = create_dataset_record(
                db,
                name=f"Type test mixed {uuid4().hex[:8]}",
                description="",
                data_type="mixed",
            )
            validate_dataset_file_type(mixed, "csv")
            drop_dedicated_table(db.get_bind(), mixed.physical_table)
            db.delete(mixed)
            db.commit()
        finally:
            if dataset is not None:
                refreshed = db.get(Dataset, dataset.id)
                if refreshed is not None:
                    db.rollback()
                    drop_dedicated_table(db.get_bind(), refreshed.physical_table)
                    db.delete(refreshed)
                    db.commit()
            db.close()

    def test_ocr_dataset_only_accepts_ocr_images_and_scanned_pdfs(self) -> None:
        db = SessionLocal()
        dataset = None
        try:
            dataset = create_dataset_record(
                db,
                name=f"Type test OCR {uuid4().hex[:8]}",
                description="",
                data_type="ocr",
            )
            validate_dataset_file_type(
                dataset,
                "image",
                "ocr_standard",
            )
            validate_dataset_file_type(
                dataset,
                "pdf",
                "ocr_standard",
            )
            with self.assertRaises(IngestionValidationError):
                validate_dataset_file_type(
                    dataset,
                    "csv",
                    "ocr_standard",
                )
            with self.assertRaises(IngestionValidationError):
                validate_dataset_file_type(
                    dataset,
                    "image",
                    "media_standard",
                )
        finally:
            if dataset is not None:
                refreshed = db.get(Dataset, dataset.id)
                if refreshed is not None:
                    db.rollback()
                    drop_dedicated_table(
                        db.get_bind(),
                        refreshed.physical_table,
                    )
                    db.delete(refreshed)
                    db.commit()
            db.close()

    def test_create_run_api_rejects_incompatible_dataset_before_dedupe(self) -> None:
        db = SessionLocal()
        dataset = None
        try:
            dataset = create_dataset_record(
                db,
                name=f"API type guard {uuid4().hex[:8]}",
                description="",
                data_type="media",
            )
            run_count_before = (
                db.query(IngestionRun)
                .filter(IngestionRun.dataset_id == dataset.id)
                .count()
            )
            db.rollback()
            with patch("app.auth.AUTH_ENABLED", False):
                with TestClient(app) as client:
                    response = client.post(
                        "/api/runs",
                        headers={"x-data-ingestion-space": "default"},
                        data={
                            "dataset_id": dataset.id,
                            "template_code": "tabular_standard",
                        },
                        files={"file": ("rows.csv", b"id,value\n1,a\n", "text/csv")},
                    )
            self.assertEqual(response.status_code, 409, response.text)
            self.assertIn("媒体资产", response.json()["detail"])
            db.expire_all()
            self.assertEqual(
                db.query(IngestionRun)
                .filter(IngestionRun.dataset_id == dataset.id)
                .count(),
                run_count_before,
            )
        finally:
            if dataset is not None:
                current = db.get(Dataset, dataset.id)
                if current is not None:
                    db.rollback()
                    drop_dedicated_table(db.get_bind(), current.physical_table)
                    db.delete(current)
                    db.commit()
            db.close()

    def test_template_api_exposes_pipeline_dataset_capabilities(self) -> None:
        db = SessionLocal()
        try:
            templates = {
                item.code: TemplateOut.model_validate(item).model_dump()
                for item in db.scalars(select(PipelineTemplate)).all()
            }
        finally:
            db.close()
        self.assertEqual(templates["tabular_standard"]["target_dataset_types"], ["tabular"])
        self.assertEqual(templates["media_standard"]["target_dataset_types"], ["media"])
        self.assertEqual(
            templates["ocr_standard"]["target_dataset_types"],
            ["ocr", "document", "media"],
        )
        self.assertEqual(
            pipeline_target_dataset_types("report_graph_standard"),
            ["document"],
        )

    def test_pipeline_dataset_mismatch_is_a_recoverable_validation_error(self) -> None:
        db = SessionLocal()
        dataset = None
        try:
            dataset = create_dataset_record(
                db,
                name=f"API pipeline guard {uuid4().hex[:8]}",
                description="",
                data_type="tabular",
            )
            with self.assertRaises(IngestionValidationError) as raised:
                validate_pipeline_dataset_type(
                    dataset,
                    "media_standard",
                    "影像资产入库",
                )
            self.assertEqual(raised.exception.status_code, 409)
            self.assertIn("影像资产入库", str(raised.exception))
            self.assertIn("结构化数据", str(raised.exception))
        finally:
            if dataset is not None:
                current = db.get(Dataset, dataset.id)
                if current is not None:
                    db.rollback()
                    drop_dedicated_table(db.get_bind(), current.physical_table)
                    db.delete(current)
                    db.commit()
            db.close()

    def test_overview_counts_dedicated_records_and_hides_orphan_sheets(self) -> None:
        db = SessionLocal()
        parent = None
        orphan = None
        try:
            suffix = uuid4().hex[:8]
            parent = create_dataset_record(
                db,
                name=f"Overview parent {suffix}",
                description="",
                data_type="tabular",
            )
            orphan = create_dataset_record(
                db,
                name=f"Overview orphan {suffix}",
                description="",
                data_type="tabular",
                source_metadata={
                    "kind": "excel_sheet",
                    "base_dataset_id": f"missing-{suffix}",
                },
            )
            before = overview(db)["records"]
            now = datetime.now(UTC)
            for dataset in (parent, orphan):
                insert_dedicated_records(
                    db.get_bind(),
                    dataset.physical_table,
                    [
                        {
                            "id": uuid4().hex,
                            "run_id": f"run-{uuid4().hex[:12]}",
                            "fingerprint": uuid4().hex,
                            "record_key": "",
                            "data_type": "row",
                            "asset_path": "",
                            "source_id": None,
                            "source_object": "fixture.csv",
                            "source_locator": {},
                            "row_index": 0,
                            "payload": {"value": 1},
                            "created_at": now,
                        }
                    ],
                )
            parent.record_count += 1
            db.commit()
            self.assertEqual(overview(db)["records"], before + 1)
            visible = datasets(q=suffix, db=db)
            self.assertEqual([dataset.id for dataset in visible], [parent.id])
        finally:
            for dataset in (parent, orphan):
                if dataset is None:
                    continue
                current = db.get(Dataset, dataset.id)
                if current is not None:
                    db.rollback()
                    drop_dedicated_table(db.get_bind(), current.physical_table)
                    db.delete(current)
            db.commit()
            db.close()

    def test_sheet_creation_rechecks_missing_parent(self) -> None:
        db = SessionLocal()
        try:
            missing = Dataset(
                id=f"missing-{uuid4().hex[:12]}",
                name="Missing parent",
                slug=f"missing-{uuid4().hex[:8]}",
                data_type="tabular",
            )
            with self.assertRaises(IngestionValidationError) as raised:
                prepare_excel_sheet_runs(
                    db,
                    base_dataset=missing,
                    filename="book.xlsx",
                    content=b"not-used",
                    template_code="tabular_standard",
                    source_id=None,
                    space_id="default",
                )
            self.assertEqual(raised.exception.status_code, 404)
        finally:
            db.close()

    def test_parent_delete_removes_descendant_asset_paths(self) -> None:
        db = SessionLocal()
        parent = None
        child = None
        calls = []
        try:
            suffix = uuid4().hex[:8]
            parent = create_dataset_record(
                db,
                name=f"Delete parent {suffix}",
                description="",
                data_type="tabular",
            )
            child = create_dataset_record(
                db,
                name=f"Delete parent {suffix} / Sheet",
                description="",
                data_type="tabular",
                source_metadata={
                    "kind": "excel_sheet",
                    "base_dataset_id": parent.id,
                },
            )
            run = IngestionRun(
                dataset_id=child.id,
                template_code="tabular_standard",
                status="success",
                original_name="book.xlsx",
                file_type="excel",
                media_type=(
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                ),
                file_size=10,
                fingerprint=uuid4().hex,
                source_path="s3://bucket/source.xlsx",
                artifact_path="s3://bucket/extracted.txt",
            )
            db.add(run)
            db.flush()
            db.add(
                DataAsset(
                    run_id=run.id,
                    original_name="book.xlsx",
                    stored_path="s3://bucket/asset.xlsx",
                    media_type=run.media_type,
                    size=10,
                    sha256=uuid4().hex,
                    thumbnail_path="s3://bucket/cover.jpg",
                    preview_path="s3://bucket/preview.mp4",
                )
            )
            db.add(DatasetPublication(dataset_id=child.id, status="failed"))
            db.commit()
            parent_id = parent.id
            child_id = child.id

            with (
                patch("app.auth.AUTH_ENABLED", False),
                patch(
                    "app.main.storage.delete",
                    side_effect=lambda path: calls.append(path),
                ),
            ):
                with TestClient(app) as client:
                    response = client.delete(
                        f"/api/datasets/{parent_id}",
                        headers={"x-data-ingestion-space": "default"},
                        params={
                            "permanent": True,
                            "reason": "测试彻底删除",
                            "confirm": True,
                        },
                    )
            self.assertEqual(response.status_code, 204, response.text)
            db.expire_all()
            self.assertIsNone(db.get(Dataset, parent_id))
            self.assertIsNone(db.get(Dataset, child_id))
            self.assertEqual(
                set(calls),
                {
                    "s3://bucket/source.xlsx",
                    "s3://bucket/extracted.txt",
                    "s3://bucket/asset.xlsx",
                    "s3://bucket/cover.jpg",
                    "s3://bucket/preview.mp4",
                },
            )
            parent = None
            child = None
        finally:
            for dataset in (parent, child):
                if dataset is None:
                    continue
                current = db.get(Dataset, dataset.id)
                if current is not None:
                    db.rollback()
                    drop_dedicated_table(db.get_bind(), current.physical_table)
                    db.delete(current)
            db.commit()
            db.close()

    def test_media_stage_counts_are_traceable(self) -> None:
        db = SessionLocal()
        dataset = None
        run_id = ""
        try:
            dataset = create_dataset_record(
                db,
                name=f"Media stages {uuid4().hex[:8]}",
                description="",
                data_type="media",
            )
            encoded = io.BytesIO()
            Image.new("RGB", (32, 24), "navy").save(encoded, format="PNG")
            run = create_ingestion_run(
                db,
                filename="image.png",
                content=encoded.getvalue(),
                dataset_id=dataset.id,
                template_code="media_standard",
            )
            run_id = run.id
            run_pipeline(run.id, "default")
            db.expire_all()
            run = db.get(IngestionRun, run_id)
            self.assertEqual(run.status, "success")
            by_key = {stage.stage_key: stage for stage in run.stages}
            for key in ("validate", "extract", "normalize", "persist", "verify"):
                self.assertEqual(by_key[key].input_count, 1, key)
                self.assertEqual(by_key[key].output_count, 1, key)
            asset = db.scalar(select(DataAsset).where(DataAsset.run_id == run.id))
            self.assertTrue(asset.thumbnail_path)
            self.assertTrue(asset.preview_path)
        finally:
            if run_id:
                run = db.get(IngestionRun, run_id)
                if run is not None:
                    for path in (run.source_path, run.artifact_path):
                        if path:
                            storage.delete(path)
                    asset = db.scalar(
                        select(DataAsset).where(DataAsset.run_id == run_id)
                    )
                    if asset is not None:
                        for path in (
                            asset.stored_path,
                            asset.thumbnail_path,
                            asset.preview_path,
                        ):
                            if path:
                                storage.delete(path)
                    db.query(DataAsset).filter(DataAsset.run_id == run_id).delete(
                        synchronize_session=False
                    )
                    db.delete(run)
                    db.commit()
            if dataset is not None:
                current = db.get(Dataset, dataset.id)
                if current is not None:
                    db.rollback()
                    drop_dedicated_table(db.get_bind(), current.physical_table)
                    db.delete(current)
            db.commit()
            db.close()


class PublicationSerializationTest(unittest.IsolatedAsyncioTestCase):
    async def test_publication_for_one_space_is_serialized(self) -> None:
        active = 0
        maximum = 0

        async def fake_sync(*_args, **_kwargs):
            nonlocal active, maximum
            active += 1
            maximum = max(maximum, active)
            await asyncio.sleep(0.02)
            active -= 1
            return {"catalog_id": "catalog", "resource_id": "resource"}

        space = SimpleNamespace(id="space-serialized")
        with patch("app.main.sync_space_catalog", side_effect=fake_sync):
            results = await asyncio.gather(
                *[
                    sync_catalog_serialized(
                        space,
                        access_token="token",
                        resource_name=f"table-{index}",
                    )
                    for index in range(4)
                ]
            )
        self.assertEqual(len(results), 4)
        self.assertEqual(maximum, 1)

    async def test_catalog_conflict_is_retried(self) -> None:
        calls = 0

        async def fake_sync(*_args, **_kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise CatalogSyncError("目录配置在读取后已被更新")
            return {"catalog_id": "catalog", "resource_id": "resource"}

        with patch("app.main.sync_space_catalog", side_effect=fake_sync):
            result = await sync_catalog_serialized(
                SimpleNamespace(id="space-retry"),
                access_token="token",
                resource_name="table",
            )
        self.assertEqual(result["resource_id"], "resource")
        self.assertEqual(calls, 2)


if __name__ == "__main__":
    unittest.main()
