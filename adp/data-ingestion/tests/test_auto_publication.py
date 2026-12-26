from __future__ import annotations

import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from starlette.requests import Request

from app.auth import CallerIdentity
from app.auto_publish import auto_publish_completed_run
from app.database import SessionLocal, init_database
from app.dataset_service import create_dataset_record
from app.dataset_table_service import ensure_default_dataset_table
from app.models import (
    DatasetTable,
    DatasetTablePublication,
    IngestionRun,
)
from app.publication_context import (
    PublicationContext,
    clear_publication_contexts,
    publication_context_from_request,
    remember_publication_context,
    remembered_publication_context,
)
from app.pipeline import run_pipeline
from app.seed import seed_database


def _request(access_token: str = "") -> Request:
    return Request(
        {
            "type": "http",
            "method": "POST",
            "path": "/api/runs",
            "headers": [],
            "query_string": b"",
            "scheme": "http",
            "server": ("testserver", 80),
            "client": ("testclient", 50000),
            "state": {
                "caller": CallerIdentity(
                    subject="user-1",
                    client_id="data-ingestion",
                    account_type="user",
                    trace_id="trace-1",
                    access_token=access_token,
                )
            },
        }
    )


class PublicationContextTest(unittest.TestCase):
    def setUp(self) -> None:
        clear_publication_contexts()

    def tearDown(self) -> None:
        clear_publication_contexts()

    def test_extracts_and_remembers_caller_token_without_repr_leak(self) -> None:
        context = publication_context_from_request(_request("secret-token"))
        self.assertIsNotNone(context)
        self.assertEqual(context.access_token, "secret-token")
        self.assertNotIn("secret-token", repr(context))

        remember_publication_context("space-1", context)
        self.assertEqual(
            remembered_publication_context("space-1"),
            context,
        )

    def test_pipeline_dispatches_automatic_publication_after_work(self) -> None:
        context = PublicationContext(access_token="secret-token")
        with (
            patch(
                "app.pipeline._run_pipeline",
                return_value={"fingerprint"},
            ),
            patch(
                "app.auto_publish.auto_publish_completed_run",
                return_value="ready",
            ) as auto_publish,
        ):
            result = run_pipeline(
                "run-1",
                "space-1",
                publish_context=context,
            )

        self.assertEqual(result, {"fingerprint"})
        auto_publish.assert_called_once_with(
            "run-1",
            "space-1",
            publish_context=context,
        )


class AutoPublicationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()
        db = SessionLocal()
        try:
            seed_database(db)
        finally:
            db.close()

    def setUp(self) -> None:
        clear_publication_contexts()
        self.db = SessionLocal()
        dataset = create_dataset_record(
            self.db,
            name=f"auto-publish-{uuid4().hex[:8]}",
            description="",
            data_type="mixed",
            upsert_keys=[],
        )
        table = ensure_default_dataset_table(self.db, dataset)
        run = IngestionRun(
            dataset_id=dataset.id,
            table_id=table.id,
            template_code="tabular_standard",
            status="success",
            original_name="sample.csv",
        )
        self.db.add(run)
        self.db.commit()
        self.dataset_id = dataset.id
        self.table_id = table.id
        self.run_id = run.id

    def tearDown(self) -> None:
        self.db.close()
        clear_publication_contexts()

    def test_successful_run_dispatches_existing_table_publish_endpoint(self) -> None:
        response = Mock(status_code=200, text='{"status":"ready"}')
        response.json.return_value = {"status": "ready"}
        context = PublicationContext(access_token="user-token")

        with patch(
            "app.auto_publish.httpx.post",
            return_value=response,
        ) as post:
            status = auto_publish_completed_run(
                self.run_id,
                "default",
                publish_context=context,
            )

        self.assertEqual(status, "ready")
        post.assert_called_once()
        call = post.call_args
        self.assertIn(
            f"/api/datasets/{self.dataset_id}/tables/{self.table_id}/publish",
            call.args[0],
        )
        self.assertEqual(
            call.kwargs["headers"]["Authorization"],
            "Bearer user-token",
        )
        self.assertEqual(
            call.kwargs["headers"]["X-Data-Ingestion-Space"],
            "default",
        )
        self.db.expire_all()
        table = self.db.get(DatasetTable, self.table_id)
        publication = self.db.get(DatasetTablePublication, self.table_id)
        self.assertEqual(table.publication_status, "pending")
        self.assertIsNotNone(publication)
        self.assertEqual(publication.status, "pending")

    def test_deferred_snapshot_run_waits_for_batch_final_publication(self) -> None:
        run = self.db.get(IngestionRun, self.run_id)
        run.source_context = {"defer_version_snapshot": True}
        self.db.commit()
        context = PublicationContext(access_token="user-token")

        with patch("app.auto_publish.httpx.post") as post:
            status = auto_publish_completed_run(
                self.run_id,
                "default",
                publish_context=context,
            )

        self.assertEqual(status, "")
        post.assert_not_called()

    def test_retries_transient_publish_failure(self) -> None:
        failed = Mock(status_code=503, text="temporarily unavailable")
        succeeded = Mock(status_code=200, text='{"status":"discovering"}')
        succeeded.json.return_value = {"status": "discovering"}
        context = PublicationContext(access_token="user-token")

        with (
            patch(
                "app.auto_publish.httpx.post",
                side_effect=[failed, succeeded],
            ) as post,
            patch("app.auto_publish.time.sleep"),
        ):
            status = auto_publish_completed_run(
                self.run_id,
                "default",
                publish_context=context,
            )

        self.assertEqual(status, "discovering")
        self.assertEqual(post.call_count, 2)

    def test_401_retries_with_refreshed_remembered_token(self) -> None:
        old_context = PublicationContext(
            access_token="expired-token",
            subject="user-1",
        )
        fresh_context = PublicationContext(
            access_token="fresh-token",
            subject="user-1",
        )
        failed = Mock(status_code=401, text="token expired")
        succeeded = Mock(status_code=200, text='{"status":"ready"}')
        succeeded.json.return_value = {"status": "ready"}

        def post_side_effect(*_args, **kwargs):
            if kwargs["headers"]["Authorization"] == "Bearer expired-token":
                remember_publication_context("default", fresh_context)
                return failed
            return succeeded

        with (
            patch(
                "app.auto_publish.httpx.post",
                side_effect=post_side_effect,
            ) as post,
            patch("app.auto_publish.time.sleep"),
        ):
            status = auto_publish_completed_run(
                self.run_id,
                "default",
                publish_context=old_context,
            )

        self.assertEqual(status, "ready")
        self.assertEqual(post.call_count, 2)
        self.assertEqual(
            post.call_args.kwargs["headers"]["Authorization"],
            "Bearer fresh-token",
        )

    def test_expired_auth_keeps_table_pending_for_automatic_retry(self) -> None:
        failed = Mock(status_code=401, text="token expired")
        context = PublicationContext(
            access_token="expired-token",
            subject="user-1",
        )

        with (
            patch(
                "app.auto_publish.httpx.post",
                return_value=failed,
            ) as post,
            patch("app.auto_publish.time.sleep"),
        ):
            status = auto_publish_completed_run(
                self.run_id,
                "default",
                publish_context=context,
            )

        self.assertEqual(status, "")
        self.assertEqual(post.call_count, 8)
        self.db.expire_all()
        table = self.db.get(DatasetTable, self.table_id)
        publication = self.db.get(DatasetTablePublication, self.table_id)
        self.assertEqual(table.publication_status, "pending")
        self.assertEqual(publication.status, "pending")
        self.assertIn("等待登录令牌刷新", publication.last_error)


if __name__ == "__main__":
    unittest.main()
