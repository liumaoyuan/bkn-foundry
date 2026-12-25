# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4
from pathlib import Path

from fastapi.testclient import TestClient
from sqlalchemy import text

from app.database import SessionLocal, init_database
from app.main import app
from app.models import DataAsset, Dataset, IngestionRun
from app.schemas import RunListItem, RunOut


class RunResponseCompatibilityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()

    def test_existing_media_asset_with_null_derivative_paths_serializes(self) -> None:
        suffix = uuid4().hex[:10]
        db = SessionLocal()
        dataset = Dataset(
            name=f"Legacy media {suffix}",
            slug=f"legacy-media-{suffix}",
            data_type="video",
            target_table="legacy_media",
        )
        db.add(dataset)
        db.commit()
        db.refresh(dataset)
        run = IngestionRun(
            dataset_id=dataset.id,
            template_code="media_standard",
            status="success",
            original_name="legacy.mp4",
            file_type="video",
            media_type="video/mp4",
            source_object="legacy.mp4",
            source_path="raw/legacy.mp4",
        )
        db.add(run)
        db.commit()
        db.refresh(run)
        asset = DataAsset(
            run_id=run.id,
            original_name="legacy.mp4",
            stored_path="raw/legacy.mp4",
            media_type="video/mp4",
            size=10,
            sha256="a" * 64,
            kind="source",
            thumbnail_path=None,
            preview_path=None,
        )
        db.add(asset)
        db.commit()
        db.execute(
            text(
                "UPDATE data_assets SET thumbnail_path = NULL, "
                "preview_path = NULL WHERE id = :id"
            ),
            {"id": asset.id},
        )
        db.commit()
        db.expire_all()
        try:
            with patch("app.auth.AUTH_ENABLED", False), TestClient(app) as client:
                response = client.get(
                    f"/api/runs/{run.id}",
                    headers={"x-data-ingestion-space": "default"},
                )

            self.assertEqual(response.status_code, 200, response.text)
            assets = response.json()["assets"]
            self.assertEqual(len(assets), 1)
            self.assertIsNone(assets[0]["thumbnail_path"])
            self.assertIsNone(assets[0]["preview_path"])
        finally:
            db.delete(asset)
            db.delete(run)
            db.delete(dataset)
            db.commit()
            db.close()

    def test_legacy_null_run_fields_serialize_in_overview_and_detail(self) -> None:
        now = datetime.now(UTC)
        stage = SimpleNamespace(
            id="legacy-stage",
            sequence=1,
            stage_key="receive",
            name="Receive",
            status="success",
            input_count=1,
            output_count=1,
            changed_count=0,
            warning_count=0,
            rejected_count=0,
            duration_ms=1,
            rule_version=None,
            summary=None,
            logs=None,
            error_message=None,
            started_at=None,
            finished_at=None,
        )
        legacy = SimpleNamespace(
            id="legacy-run",
            dataset_id="legacy-dataset",
            table_id=None,
            batch_id=None,
            source_id=None,
            template_code="tabular_standard",
            structured_profile_id=None,
            schema_snapshot=None,
            status="success",
            original_name="legacy.csv",
            file_type=None,
            media_type=None,
            source_object=None,
            source_context=None,
            file_size=10,
            fingerprint="f" * 64,
            pipeline_signature=None,
            resource_key=None,
            member_key=None,
            version_number=0,
            is_current=False,
            activated_at=None,
            fetched_count=0,
            inserted_count=0,
            updated_count=0,
            duplicate_count=0,
            error_count=0,
            operation_type=None,
            change_reason=None,
            extraction_status=None,
            quality_metadata=None,
            incremental_cursor_before=None,
            incremental_cursor_after=None,
            raw_snapshot_path=None,
            raw_snapshot_sha256=None,
            raw_row_count=0,
            raw_snapshot_status=None,
            restored_from_run_id=None,
            restore_mode=None,
            cancel_requested=False,
            error_message=None,
            started_at=None,
            finished_at=None,
            created_at=now,
            stages=[stage],
            assets=[],
        )
        list_item = RunListItem.model_validate(legacy)
        detail = RunOut.model_validate(legacy)
        self.assertEqual(list_item.file_type, "")
        self.assertEqual(list_item.structured_profile_id, "")
        self.assertEqual(list_item.schema_snapshot, {})
        self.assertEqual(list_item.source_object, "")
        self.assertEqual(list_item.raw_snapshot_path, "")
        self.assertEqual(list_item.error_message, "")
        self.assertEqual(detail.media_type, "")
        self.assertEqual(detail.operation_type, "ingest")
        self.assertEqual(detail.change_reason, "")
        self.assertEqual(detail.schema_snapshot, {})
        self.assertEqual(detail.raw_snapshot_path, "")
        self.assertEqual(detail.error_message, "")
        self.assertEqual(detail.stages[0].rule_version, "")
        self.assertEqual(detail.stages[0].summary, {})
        self.assertEqual(detail.stages[0].logs, [])
        self.assertEqual(detail.stages[0].error_message, "")

    def test_reliability_migration_contract_contains_required_fields(self) -> None:
        sql = (
            Path(__file__).resolve().parents[1]
            / "migrations"
            / "mariadb"
            / "20261206_ingestion_media_reliability.sql"
        ).read_text(encoding="utf-8")

        for field in (
            "dedupe_fingerprint",
            "cancel_requested",
            "thumbnail_path",
            "preview_path",
            "scan_state",
        ):
            self.assertIn(field, sql)
        self.assertIn("ALTER TABLE auto_scan_jobs", sql)


if __name__ == "__main__":
    unittest.main()
