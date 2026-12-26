# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import timedelta
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import httpx
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app import bulk_worker
from app.bulk_batch_api import _next_upload_item_position
from app.bulk_batch_service import (
    append_bulk_items,
    cancel_bulk_batch,
    claim_ready_item,
    complete_bulk_item,
    create_bulk_batch,
    fail_bulk_item,
    pause_bulk_batch,
    recover_expired_claims,
    refresh_batch_state,
    resume_bulk_batch,
    retry_bulk_items,
    seal_bulk_batch,
    wait_item_for_expansion,
)
from app.dataset_export_service import _profile_flat_row, _profile_row
from app.models import Base, BulkBatchItem, Dataset, IngestionRun, utc_now
from app.runtime_metrics import METRICS


class BulkBatchStateTest(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite://",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(
            bind=self.engine,
            class_=Session,
            autoflush=False,
            expire_on_commit=False,
        )
        self.db = self.factory()
        self.batch = create_bulk_batch(
            self.db,
            batch_type="file_ingestion",
            space_id="space-1",
        )
        append_bulk_items(
            self.db,
            self.batch,
            [
                {
                    "kind": "file_ingestion",
                    "idempotency_key": "file-1",
                    "filename": "one.csv",
                    "file_path": "/tmp/one.csv",
                    "status": "queued",
                    "upload_complete": True,
                }
            ],
        )
        self.db.commit()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def test_append_is_idempotent(self) -> None:
        append_bulk_items(
            self.db,
            self.batch,
            [
                {
                    "kind": "file_ingestion",
                    "idempotency_key": "file-1",
                    "filename": "one.csv",
                    "status": "queued",
                    "upload_complete": True,
                }
            ],
        )
        self.db.commit()
        items = list(
            self.db.scalars(
                select(BulkBatchItem).where(
                    BulkBatchItem.batch_id == self.batch.id
                )
            )
        )
        self.assertEqual(len(items), 1)

    def test_upload_append_positions_stay_contiguous(self) -> None:
        batch = create_bulk_batch(
            self.db,
            batch_type="file_ingestion",
            space_id="space-1",
        )
        positions = []
        for index in range(3):
            item = append_bulk_items(
                self.db,
                batch,
                [
                    {
                        "kind": "file_ingestion",
                        "idempotency_key": f"position-{index}",
                        "filename": f"position-{index}.csv",
                        "file_path": f"/tmp/position-{index}.csv",
                        "position": _next_upload_item_position(batch),
                        "status": "queued",
                        "upload_complete": True,
                    }
                ],
            )[0]
            positions.append(item.position)
        self.assertEqual(positions, [1, 2, 3])

    def test_wrapped_transient_database_errors_are_retryable(self) -> None:
        self.assertTrue(
            bulk_worker._retryable_error(
                RuntimeError(
                    "OperationalError: (pymysql.err.OperationalError) "
                    "(2003, \"Can't connect to MySQL server on "
                    "'host.docker.internal' (timed out)\")"
                )
            )
        )
        self.assertTrue(
            bulk_worker._retryable_error(
                RuntimeError("OperationalError: (1213, 'Deadlock found')")
            )
        )
        self.assertFalse(bulk_worker._retryable_error(ValueError("bad schema")))

    def test_open_append_batch_does_not_starve_a_later_sealed_batch(self) -> None:
        self.batch.config = {"append_open": True}
        append_bulk_items(
            self.db,
            self.batch,
            [
                {
                    "kind": "file_ingestion",
                    "idempotency_key": f"open-{index}",
                    "filename": f"open-{index}.csv",
                    "file_path": f"/tmp/open-{index}.csv",
                    "status": "queued",
                    "upload_complete": True,
                }
                for index in range(250)
            ],
        )
        sealed_batch = create_bulk_batch(
            self.db,
            batch_type="file_ingestion",
            space_id="space-1",
        )
        sealed_item = append_bulk_items(
            self.db,
            sealed_batch,
            [
                {
                    "kind": "file_ingestion",
                    "idempotency_key": "sealed-1",
                    "filename": "sealed.csv",
                    "file_path": "/tmp/sealed.csv",
                    "status": "queued",
                    "upload_complete": True,
                }
            ],
        )[0]
        self.db.commit()

        claimed = claim_ready_item(
            self.db,
            space_id="space-1",
            worker_id="worker-1",
        )

        self.assertIsNotNone(claimed)
        assert claimed is not None
        self.assertEqual(claimed.batch_id, sealed_batch.id)
        self.assertEqual(claimed.id, sealed_item.id)

    def test_large_running_batch_does_not_starve_later_batch(self) -> None:
        large_batch = create_bulk_batch(
            self.db,
            batch_type="file_ingestion",
            space_id="space-starve",
        )
        append_bulk_items(
            self.db,
            large_batch,
            [
                {
                    "kind": "file_ingestion",
                    "idempotency_key": f"large-{index}",
                    "filename": f"large-{index}.csv",
                    "file_path": f"/tmp/large-{index}.csv",
                    "status": "queued",
                    "upload_complete": True,
                }
                for index in range(210)
            ],
        )
        self.db.commit()
        with (
            patch("app.bulk_batch_service.pressure_active", return_value=False),
            patch("app.bulk_batch_service.BULK_BATCH_MAX_RUNNING_GLOBAL", 8),
            patch("app.bulk_batch_service.BULK_BATCH_MAX_RUNNING_PER_SPACE", 6),
            patch("app.bulk_batch_service.BULK_BATCH_MAX_RUNNING_PER_BATCH", 4),
        ):
            running = []
            for index in range(4):
                claimed = claim_ready_item(
                    self.db,
                    space_id="space-starve",
                    worker_id=f"worker-large-{index}",
                )
                self.assertIsNotNone(claimed)
                assert claimed is not None
                self.assertEqual(claimed.batch_id, large_batch.id)
                running.append(claimed)
                self.db.commit()

            later_batch = create_bulk_batch(
                self.db,
                batch_type="report_extraction",
                space_id="space-starve",
                target_type="report_graph",
                target_id="graph-1",
            )
            later_item = append_bulk_items(
                self.db,
                later_batch,
                [
                    {
                        "kind": "report_extraction",
                        "idempotency_key": "later-1",
                        "filename": "later.txt",
                        "file_path": "/tmp/later.txt",
                        "target_graph_id": "graph-1",
                        "status": "queued",
                        "upload_complete": True,
                    }
                ],
            )[0]
            later_batch.created_at = utc_now() + timedelta(seconds=1)
            self.db.commit()

            claimed_later = claim_ready_item(
                self.db,
                space_id="space-starve",
                worker_id="worker-later",
            )
            self.assertIsNotNone(claimed_later)
            assert claimed_later is not None
            self.assertEqual(claimed_later.batch_id, later_batch.id)
            self.assertEqual(claimed_later.id, later_item.id)
            self.db.commit()

    def test_claim_lease_recovery_and_fencing(self) -> None:
        claimed = claim_ready_item(
            self.db,
            space_id="space-1",
            worker_id="worker-1",
        )
        self.assertIsNotNone(claimed)
        assert claimed is not None
        first_token = claimed.claim_token
        self.db.commit()

        claimed.lease_expires_at = utc_now() - timedelta(seconds=1)
        self.db.commit()
        self.assertEqual(
            recover_expired_claims(self.db, space_id="space-1"),
            1,
        )
        self.db.commit()
        reclaimed = claim_ready_item(
            self.db,
            space_id="space-1",
            worker_id="worker-2",
        )
        self.assertIsNotNone(reclaimed)
        assert reclaimed is not None
        self.assertNotEqual(first_token, reclaimed.claim_token)
        self.db.commit()

        self.assertFalse(
            complete_bulk_item(
                self.db,
                item_id=claimed.id,
                claim_token=first_token,
            )
        )
        self.assertTrue(
            complete_bulk_item(
                self.db,
                item_id=reclaimed.id,
                claim_token=reclaimed.claim_token,
            )
        )
        self.db.commit()
        self.db.refresh(reclaimed)
        self.assertEqual(reclaimed.status, "succeeded")

    def test_completion_with_parent_hint_refreshes_batch_state(self) -> None:
        claimed = claim_ready_item(
            self.db,
            space_id="space-1",
            worker_id="worker-parent-hint",
        )
        self.assertIsNotNone(claimed)
        assert claimed is not None
        self.assertTrue(
            complete_bulk_item(
                self.db,
                item_id=claimed.id,
                claim_token=claimed.claim_token,
                batch_id=claimed.batch_id,
            )
        )
        self.db.commit()
        self.db.refresh(self.batch)
        self.assertEqual(self.batch.status, "completed")
        self.assertEqual(self.batch.succeeded_count, 1)
        self.assertEqual(self.batch.running_count, 0)

    def test_pause_resume_and_cancel_are_durable(self) -> None:
        pause_bulk_batch(self.db, self.batch)
        self.db.commit()
        self.assertIsNone(
            claim_ready_item(
                self.db,
                space_id="space-1",
                worker_id="worker-1",
            )
        )
        resume_bulk_batch(self.db, self.batch)
        self.db.commit()
        claimed = claim_ready_item(
            self.db,
            space_id="space-1",
            worker_id="worker-1",
        )
        self.assertIsNotNone(claimed)
        self.db.commit()
        cancel_bulk_batch(self.db, self.batch, reason="stop")
        self.db.commit()
        self.db.refresh(claimed)
        self.assertEqual(self.batch.status, "running")
        self.assertTrue(
            (claimed.checkpoint or {}).get("cancel_requested")
        )

    def test_dynamic_parent_finishes_only_after_children(self) -> None:
        parent = claim_ready_item(
            self.db,
            space_id="space-1",
            worker_id="worker-parent",
        )
        self.assertIsNotNone(parent)
        assert parent is not None
        self.db.commit()
        children = append_bulk_items(
            self.db,
            self.batch,
            [
                {
                    "kind": "file_ingestion",
                    "idempotency_key": "sheet-1",
                    "parent_item_id": parent.id,
                    "filename": "book.xlsx",
                    "status": "queued",
                    "upload_complete": True,
                },
                {
                    "kind": "file_ingestion",
                    "idempotency_key": "sheet-2",
                    "parent_item_id": parent.id,
                    "filename": "book.xlsx",
                    "status": "queued",
                    "upload_complete": True,
                },
            ],
        )
        self.assertTrue(
            wait_item_for_expansion(
                self.db,
                item_id=parent.id,
                claim_token=parent.claim_token,
                checkpoint={"sheet_count": 2},
                message="expanded",
            )
        )
        self.db.commit()

        for child in children:
            claimed = claim_ready_item(
                self.db,
                space_id="space-1",
                worker_id="worker-child",
            )
            self.assertIsNotNone(claimed)
            assert claimed is not None
            self.db.commit()
            self.assertTrue(
                complete_bulk_item(
                    self.db,
                    item_id=claimed.id,
                    claim_token=claimed.claim_token,
                )
            )
            self.db.commit()

        self.db.refresh(parent)
        self.assertEqual(parent.status, "succeeded")
        self.db.refresh(self.batch)
        self.assertEqual(self.batch.status, "completed")
        self.assertEqual(self.batch.succeeded_count, 3)

    def test_sealed_empty_batch_completes_instead_of_staying_queued(self) -> None:
        batch = create_bulk_batch(
            self.db,
            batch_type="file_ingestion",
            space_id="space-empty",
            config={"append_open": True},
        )
        seal_bulk_batch(self.db, batch)
        self.db.commit()
        self.assertEqual(batch.status, "completed")

    def test_external_runner_item_is_not_lease_recovered(self) -> None:
        batch = create_bulk_batch(
            self.db,
            batch_type="agent_file_ingestion",
            space_id="space-agent",
        )
        item = append_bulk_items(
            self.db,
            batch,
            [
                {
                    "kind": "agent_file_ingestion",
                    "idempotency_key": "agent-no-lease",
                    "status": "running",
                    "upload_complete": True,
                    "approval_state": "approved",
                }
            ],
        )[0]
        self.db.commit()
        self.assertEqual(
            recover_expired_claims(self.db, space_id="space-agent"),
            0,
        )
        self.db.refresh(item)
        self.assertEqual(item.status, "running")

    def test_retry_of_expanded_child_reopens_parent_wait(self) -> None:
        parent = claim_ready_item(
            self.db,
            space_id="space-1",
            worker_id="worker-parent",
        )
        self.assertIsNotNone(parent)
        assert parent is not None
        self.db.commit()
        children = append_bulk_items(
            self.db,
            self.batch,
            [
                {
                    "kind": "file_ingestion",
                    "idempotency_key": "retry-child-1",
                    "parent_item_id": parent.id,
                    "status": "queued",
                    "upload_complete": True,
                },
                {
                    "kind": "file_ingestion",
                    "idempotency_key": "retry-child-2",
                    "parent_item_id": parent.id,
                    "status": "queued",
                    "upload_complete": True,
                },
            ],
        )
        self.assertTrue(
            wait_item_for_expansion(
                self.db,
                item_id=parent.id,
                claim_token=parent.claim_token,
                checkpoint={"sheet_count": 2},
                message="expanded",
            )
        )
        self.db.commit()
        first = claim_ready_item(
            self.db,
            space_id="space-1",
            worker_id="worker-child",
        )
        assert first is not None
        self.db.commit()
        self.assertTrue(
            fail_bulk_item(
                self.db,
                item_id=first.id,
                claim_token=first.claim_token,
                error="bad row",
                error_type="permanent",
                retryable=False,
            )
        )
        self.db.commit()
        second = claim_ready_item(
            self.db,
            space_id="space-1",
            worker_id="worker-child",
        )
        assert second is not None
        self.db.commit()
        self.assertTrue(
            complete_bulk_item(
                self.db,
                item_id=second.id,
                claim_token=second.claim_token,
            )
        )
        self.db.commit()
        self.db.refresh(parent)
        self.assertEqual(parent.status, "failed")

        retried = retry_bulk_items(
            self.db,
            self.batch,
            item_ids=[first.id],
        )
        self.db.commit()
        self.assertEqual(
            {item.id for item in retried},
            {parent.id, first.id},
        )
        self.db.refresh(parent)
        self.assertEqual(parent.status, "waiting_capacity")
        retry = claim_ready_item(
            self.db,
            space_id="space-1",
            worker_id="worker-retry",
        )
        assert retry is not None
        self.assertEqual(retry.id, first.id)
        self.db.commit()
        self.assertTrue(
            complete_bulk_item(
                self.db,
                item_id=retry.id,
                claim_token=retry.claim_token,
            )
        )
        self.db.commit()
        self.db.refresh(parent)
        self.db.refresh(self.batch)
        self.assertEqual(parent.status, "succeeded")
        self.assertEqual(self.batch.status, "completed")

    def test_cancelled_batch_keeps_staging_file_for_manual_retry(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bulk-staging" / "cancelled.csv"
            path.parent.mkdir(parents=True)
            path.write_text("id,value\n1,a\n", encoding="utf-8")
            batch = create_bulk_batch(
                self.db,
                batch_type="file_ingestion",
                space_id="space-cancel",
            )
            append_bulk_items(
                self.db,
                batch,
                [
                    {
                        "kind": "file_ingestion",
                        "idempotency_key": "cancel-staging",
                        "file_path": str(path),
                        "staging_path": str(path),
                        "status": "queued",
                        "upload_complete": True,
                    }
                ],
            )
            self.db.commit()
            cancel_bulk_batch(self.db, batch, reason="test cancel")
            self.db.commit()
            self.assertEqual(batch.status, "cancelled")
            self.assertTrue(path.exists())

    def test_seal_removes_interrupted_pending_upload_items(self) -> None:
        batch = create_bulk_batch(
            self.db,
            batch_type="file_ingestion",
            space_id="space-interrupted",
            config={"append_open": True},
        )
        append_bulk_items(
            self.db,
            batch,
            [
                {
                    "kind": "file_ingestion",
                    "idempotency_key": "interrupted-upload",
                    "status": "pending_upload",
                    "upload_complete": False,
                }
            ],
        )
        self.db.commit()
        seal_bulk_batch(self.db, batch)
        self.db.commit()
        self.assertIsNone(
            self.db.scalar(
                select(BulkBatchItem).where(
                    BulkBatchItem.batch_id == batch.id
                )
            )
        )
        self.assertEqual(batch.status, "completed")
        self.assertEqual(batch.total_items, 0)

    def test_dataset_capacity_is_pre_reserved(self) -> None:
        batch = create_bulk_batch(
            self.db,
            batch_type="file_ingestion",
            space_id="space-capacity",
            target_id="dataset-1",
        )
        append_bulk_items(
            self.db,
            batch,
            [
                {
                    "kind": "file_ingestion",
                    "idempotency_key": f"capacity-{index}",
                    "target_dataset_id": "dataset-1",
                    "status": "queued",
                    "upload_complete": True,
                }
                for index in range(3)
            ],
        )
        self.db.commit()
        with patch(
            "app.bulk_batch_service.BULK_BATCH_MAX_RUNNING_PER_DATASET",
            2,
        ):
            first = claim_ready_item(
                self.db,
                space_id="space-capacity",
                worker_id="worker-1",
            )
            second = claim_ready_item(
                self.db,
                space_id="space-capacity",
                worker_id="worker-2",
            )
            third = claim_ready_item(
                self.db,
                space_id="space-capacity",
                worker_id="worker-3",
            )
            self.assertIsNotNone(first)
            self.assertIsNotNone(second)
            self.assertIsNone(third)
        self.db.commit()
        waiting = self.db.scalar(
            select(BulkBatchItem).where(
                BulkBatchItem.batch_id == batch.id,
                BulkBatchItem.idempotency_key == "capacity-2",
            )
        )
        self.assertEqual(waiting.status, "waiting_capacity")
        self.assertEqual(
            waiting.checkpoint.get("capacity_reason"),
            "dataset_concurrency",
        )


class BulkUploadAndExportProfileTest(unittest.TestCase):
    def test_api_pagination_returns_resumable_checkpoint(self) -> None:
        from app.source_connectors import iter_api_source_pages

        requested_pages: list[int] = []

        def response(method, url, *, timeout, response_metadata=None, **kwargs):
            del timeout, response_metadata
            page = int(kwargs["params"]["page"])
            requested_pages.append(page)
            return httpx.Response(
                200,
                headers={"content-type": "application/json", "etag": '"v1"'},
                json={
                    "items": [
                        {"id": page * 10 + 1},
                        {"id": page * 10 + 2},
                    ]
                },
                request=httpx.Request(method, url),
            )

        config = {
            "url": "https://api.test/items",
            "pagination_type": "page",
            "page_size": 2,
            "max_pages": 1,
        }
        with patch(
            "app.source_connectors._limited_api_response_with_retry",
            side_effect=response,
        ):
            first = list(iter_api_source_pages(config, source_name="items"))
            self.assertEqual(len(first), 1)
            self.assertEqual(first[0]["row_count"], 2)
            self.assertTrue(first[0]["has_more"])
            self.assertFalse(first[0]["completed"])
            self.assertEqual(first[0]["continuation_page"], 2)

            resumed = list(
                iter_api_source_pages(
                    {
                        **config,
                        "continuation_page": first[0]["continuation_page"],
                        "continuation_url": first[0]["continuation_url"],
                    },
                    source_name="items",
                )
            )
        self.assertEqual(requested_pages, [1, 2])
        self.assertEqual(resumed[0]["page_number"], 2)
        self.assertEqual(
            [row["id"] for row in resumed[0]["records"]],
            [21, 22],
        )

    def test_streaming_upload_hashes_without_joining_chunks(self) -> None:
        from app.bulk_upload_service import stage_upload

        class Upload:
            def __init__(self, chunks: list[bytes]) -> None:
                self.chunks = list(chunks)

            async def read(self, _size: int) -> bytes:
                return self.chunks.pop(0) if self.chunks else b""

        upload = Upload([b"a" * 1024, b"b" * 1024, b"c" * 512])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (
                patch(
                    "app.bulk_upload_service.STAGING_ROOT",
                    root / "bulk-staging",
                ),
                patch(
                    "app.bulk_upload_service.BULK_BATCH_STAGING_MAX_BYTES",
                    10 * 1024 * 1024,
                ),
                patch(
                    "app.bulk_upload_service.BULK_BATCH_STAGING_GLOBAL_BYTES",
                    20 * 1024 * 1024,
                ),
            ):
                import asyncio

                path, size, digest = asyncio.run(
                    stage_upload(
                        upload,
                        space_id="space-1",
                        batch_id="batch-1",
                        item_id="item-1",
                        filename="sample.csv",
                    )
                )
                self.assertEqual(size, 2560)
                self.assertEqual(
                    digest,
                    hashlib.sha256(
                        b"a" * 1024 + b"b" * 1024 + b"c" * 512
                    ).hexdigest(),
                )
                self.assertTrue(Path(path).is_file())
                self.assertFalse(list(root.rglob("*.uploading")))

    def test_existing_run_accepts_object_storage_source_uri(self) -> None:
        engine = create_engine(
            "sqlite+pysqlite://",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(engine)
        factory = sessionmaker(
            bind=engine,
            class_=Session,
            autoflush=False,
            expire_on_commit=False,
        )
        db = factory()
        batch = create_bulk_batch(
            db,
            batch_type="file_ingestion",
            space_id="space-s3",
        )
        append_bulk_items(
            db,
            batch,
            [
                {
                    "kind": "file_ingestion",
                    "idempotency_key": "file-s3",
                    "filename": "one.csv",
                    "status": "queued",
                    "upload_complete": True,
                }
            ],
        )
        dataset = Dataset(
            id="dataset-s3-source",
            name="对象存储来源",
            slug="object-storage-source",
            data_type="tabular",
        )
        run = IngestionRun(
            id="run-s3-source",
            dataset_id=dataset.id,
            template_code="tabular_standard",
            status="queued",
            original_name="one.csv",
            source_path="s3://bucket/prefix/one.csv",
        )
        item = db.scalar(
            select(BulkBatchItem).where(
                BulkBatchItem.batch_id == batch.id
            )
        )
        assert item is not None
        item.ingestion_run_id = run.id
        item.file_path = run.source_path
        item.staging_path = run.source_path
        item.status = "running"
        item.claim_token = "claim-s3"
        db.add_all([dataset, run])
        db.commit()
        claimed = bulk_worker._ClaimedItem.from_model(item, "claim-s3")

        def finish_run(run_id: str, _space_id: str, **_kwargs) -> None:
            verify = factory()
            try:
                stored = verify.get(IngestionRun, run_id)
                assert stored is not None
                stored.status = "success"
                stored.inserted_count = 1
                stored.finished_at = utc_now()
                verify.commit()
            finally:
                verify.close()

        with (
            patch(
                "app.bulk_worker.session_for_space",
                return_value=factory(),
            ),
            patch(
                "app.bulk_worker.storage.exists",
                return_value=True,
            ) as exists,
            patch("app.pipeline.run_pipeline", side_effect=finish_run),
        ):
            result = bulk_worker._run_existing_ingestion(claimed)

        exists.assert_called_once_with("s3://bucket/prefix/one.csv")
        self.assertEqual(result["status"], "success")
        self.assertEqual(result["inserted_count"], 1)
        db.close()
        engine.dispose()

    def test_existing_run_keeps_retryable_pipeline_failure(self) -> None:
        engine = create_engine(
            "sqlite+pysqlite://",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(engine)
        factory = sessionmaker(
            bind=engine,
            class_=Session,
            autoflush=False,
            expire_on_commit=False,
        )
        db = factory()
        batch = create_bulk_batch(
            db,
            batch_type="file_ingestion",
            space_id="space-retry",
        )
        append_bulk_items(
            db,
            batch,
            [
                {
                    "kind": "file_ingestion",
                    "idempotency_key": "retryable-failure",
                    "filename": "one.csv",
                    "status": "queued",
                    "upload_complete": True,
                }
            ],
        )
        dataset = Dataset(
            id="dataset-retry",
            name="重试数据集",
            slug="retry-dataset",
            data_type="tabular",
        )
        run = IngestionRun(
            id="run-retry",
            dataset_id=dataset.id,
            template_code="tabular_standard",
            status="queued",
            original_name="one.csv",
            source_path="s3://bucket/prefix/one.csv",
        )
        item = db.scalar(
            select(BulkBatchItem).where(
                BulkBatchItem.batch_id == batch.id
            )
        )
        assert item is not None
        item.ingestion_run_id = run.id
        item.file_path = run.source_path
        item.staging_path = run.source_path
        item.status = "running"
        item.claim_token = "claim-retry"
        db.add_all([dataset, run])
        db.commit()
        claimed = bulk_worker._ClaimedItem.from_model(item, "claim-retry")

        failure = (
            "OperationalError: (1205, 'Lock wait timeout exceeded; "
            "try restarting transaction')"
        )

        def fail_run(run_id: str, _space_id: str, **_kwargs) -> None:
            verify = factory()
            try:
                stored = verify.get(IngestionRun, run_id)
                assert stored is not None
                stored.status = "failed"
                stored.error_message = failure
                stored.finished_at = utc_now()
                verify.commit()
            finally:
                verify.close()

        with (
            patch(
                "app.bulk_worker.session_for_space",
                return_value=factory(),
            ),
            patch(
                "app.bulk_worker.storage.exists",
                return_value=True,
            ),
            patch("app.pipeline.run_pipeline", side_effect=fail_run),
        ):
            with self.assertRaises(TimeoutError) as raised:
                bulk_worker._run_existing_ingestion(claimed)

        self.assertIn("Lock wait timeout exceeded", str(raised.exception))
        db.expire_all()
        stored = db.get(IngestionRun, run.id)
        self.assertIsNotNone(stored)
        self.assertEqual(stored.status, "queued")
        self.assertEqual(stored.error_message, "")
        db.close()
        engine.dispose()

    def test_clean_export_removes_outer_fields_but_keeps_payload_collisions(self) -> None:
        row = {
            "dataset_id": "dataset-1",
            "record_id": "outer-record",
            "version_number": 7,
            "updated_at": "2026-12-25T00:00:00Z",
            "payload": {
                "record_id": "business-record-id",
                "version": "v2",
                "time": "2026-12-25",
                "value": 3,
            },
        }
        cleaned = _profile_row(row, profile="clean")
        self.assertEqual(
            cleaned,
            {
                "record_id": "business-record-id",
                "version": "v2",
                "time": "2026-12-25",
                "value": 3,
            },
        )
        self.assertNotIn("dataset_id", cleaned)
        flat = _profile_flat_row(row, profile="clean")
        self.assertEqual(list(flat), ["record_id", "version", "time", "value"])

    def test_database_pressure_clear_does_not_clear_other_reasons(self) -> None:
        self.addCleanup(METRICS.reset)
        METRICS.reset()
        METRICS.mark_pressure("database_load:test", 30)
        METRICS.clear_pressure("upload_wait")
        self.assertTrue(METRICS.pressure_active())
        METRICS.clear_pressure("database_load:")
        self.assertFalse(METRICS.pressure_active())


if __name__ == "__main__":
    unittest.main()
