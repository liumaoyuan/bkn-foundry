# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from unittest.mock import patch
from uuid import uuid4
from pathlib import Path

from fastapi.testclient import TestClient
from sqlalchemy import text

from app.database import SessionLocal, init_database
from app.main import app
from app.models import DataAsset, Dataset, IngestionRun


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
