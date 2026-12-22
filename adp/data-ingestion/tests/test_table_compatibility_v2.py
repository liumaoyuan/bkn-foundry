# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import asyncio
import hashlib
import unittest
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from fastapi import BackgroundTasks, HTTPException
from sqlalchemy import select
from starlette.requests import Request

from app import mcp_server
from app.database import SessionLocal, init_database
from app.dataset_table_service import (
    create_dataset_table_record,
    stable_record_id_for_table,
)
from app.instance_mount_service import (
    create_instance_mount,
    list_instance_mounts_by_record,
    mark_table_mounts_stale,
)
from app.main import (
    _refresh_dataset_publication_aggregate,
    create_table_quality_check,
    publish_dataset,
    publish_dataset_table,
)
from app.models import (
    DataQualityCheck,
    Dataset,
    DatasetAuditLog,
    DatasetPublication,
    DatasetTable,
    DatasetTablePublication,
    InstanceMount,
    InstanceMountSource,
)
from app.record_storage import drop_dedicated_table
from app.schemas import DatasetOut, InstanceMountCreate


def request_for_space(space_id: str = "default") -> Request:
    request = Request(
        {
            "type": "http",
            "method": "POST",
            "path": "/api/datasets",
            "headers": [],
        }
    )
    request.state.data_space_id = space_id
    request.state.caller = SimpleNamespace(subject="tester")
    return request


class TableCompatibilityV2Test(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()

    def setUp(self) -> None:
        self.suffix = uuid4().hex[:10]
        self.db = SessionLocal()
        self.dataset = Dataset(
            id=f"compat-{self.suffix}",
            name=f"Compatibility {self.suffix}",
            slug=f"compatibility-{self.suffix}",
            description="",
            data_type="tabular",
            target_table=f"compatibility_{self.suffix}",
        )
        self.db.add(self.dataset)
        self.db.commit()
        self.orders = create_dataset_table_record(
            self.db,
            dataset=self.dataset,
            display_name="Orders",
            table_type="tabular",
            field_schema=[{"name": "order_id", "data_type": "integer"}],
            upsert_keys=["order_id"],
        )
        self.items = create_dataset_table_record(
            self.db,
            dataset=self.dataset,
            display_name="Items",
            table_type="tabular",
            field_schema=[{"name": "item_id", "data_type": "integer"}],
            upsert_keys=["item_id"],
        )
        self.db.commit()
        self.dataset_id = self.dataset.id
        self.orders_id = self.orders.id
        self.items_id = self.items.id
        self.physical_tables = [
            self.orders.physical_table,
            self.items.physical_table,
        ]

    def tearDown(self) -> None:
        self.db.rollback()
        for table in (
            self.db.get(DatasetTable, self.orders_id),
            self.db.get(DatasetTable, self.items_id),
        ):
            if table is not None:
                for physical in {table.physical_table}:
                    if physical:
                        drop_dedicated_table(self.db.get_bind(), physical)
        self.db.query(DatasetAuditLog).filter(
            DatasetAuditLog.dataset_id == self.dataset_id
        ).delete(synchronize_session=False)
        self.db.query(DatasetTablePublication).filter(
            DatasetTablePublication.dataset_id == self.dataset_id
        ).delete(synchronize_session=False)
        self.db.query(DatasetPublication).filter(
            DatasetPublication.dataset_id == self.dataset_id
        ).delete(synchronize_session=False)
        self.db.query(DatasetTable).filter(
            DatasetTable.dataset_id == self.dataset_id
        ).delete(synchronize_session=False)
        self.db.query(Dataset).filter(Dataset.id == self.dataset_id).delete(
            synchronize_session=False
        )
        self.db.commit()
        self.db.close()

    def test_stable_record_id_preserves_default_scope_and_separates_new_tables(
        self,
    ) -> None:
        identity = "order_id=42"
        expected_legacy = hashlib.sha256(
            f"{self.dataset.id}:{identity}".encode("utf-8")
        ).hexdigest()[:32]
        default = SimpleNamespace(is_default=True, legacy_dataset_id=None)
        orders = stable_record_id_for_table(
            dataset_id=self.dataset.id,
            table=self.orders,
            fingerprint="same-fingerprint",
            record_key=identity,
        )
        items = stable_record_id_for_table(
            dataset_id=self.dataset.id,
            table=self.items,
            fingerprint="same-fingerprint",
            record_key=identity,
        )
        legacy = stable_record_id_for_table(
            dataset_id=self.dataset.id,
            table=default,
            fingerprint="same-fingerprint",
            record_key=identity,
        )
        self.assertEqual(legacy, expected_legacy)
        self.assertNotEqual(orders, items)
        self.assertNotEqual(orders, legacy)

    def test_table_publish_isolates_failure_and_aggregates_dataset_status(
        self,
    ) -> None:
        request = request_for_space()

        async def sync(space, *, access_token, resource_name):
            if resource_name == self.items.physical_table:
                raise RuntimeError("simulated table failure")
            return {
                "catalog_id": "catalog-1",
                "discovery_started": True,
                "resource_id": "resource-1",
            }

        with (
            patch("app.main.resolve_data_space", return_value=SimpleNamespace(id="default")),
            patch("app.main.sync_catalog_serialized", new=AsyncMock(side_effect=sync)),
        ):
            success = asyncio.run(
                publish_dataset_table(
                    self.dataset.id,
                    self.orders.id,
                    request,
                    self.db,
                )
            )
            self.assertEqual(success["status"], "ready")
            with self.assertRaises(HTTPException) as context:
                asyncio.run(
                    publish_dataset_table(
                        self.dataset.id,
                        self.items.id,
                        request,
                        self.db,
                    )
                )
            self.assertEqual(context.exception.status_code, 502)

        self.db.expire_all()
        orders = self.db.get(DatasetTable, self.orders.id)
        items = self.db.get(DatasetTable, self.items.id)
        self.assertEqual(orders.publication_status, "ready")
        self.assertEqual(items.publication_status, "failed")
        aggregate_status = _refresh_dataset_publication_aggregate(
            self.db,
            self.dataset.id,
        )
        self.db.commit()
        self.assertEqual(aggregate_status, "failed")
        publication = self.db.get(DatasetPublication, self.dataset.id)
        self.assertEqual(publication.status, "failed")
        self.assertIn("simulated table failure", publication.last_error)
        audit_actions = {
            item.action
            for item in self.db.scalars(
                select(DatasetAuditLog).where(
                    DatasetAuditLog.dataset_id == self.dataset.id
                )
            )
        }
        self.assertIn("table_publish", audit_actions)
        self.assertIn("table_publish_failed", audit_actions)

    def test_concurrent_table_publish_serializes_dataset_aggregation(self) -> None:
        request = request_for_space()
        active_calls = 0
        peak_calls = 0

        async def sync(space, *, access_token, resource_name):
            nonlocal active_calls, peak_calls
            active_calls += 1
            peak_calls = max(peak_calls, active_calls)
            try:
                await asyncio.sleep(0.05)
                return {
                    "catalog_id": "catalog-1",
                    "discovery_started": True,
                    "resource_id": f"resource-{resource_name}",
                }
            finally:
                active_calls -= 1

        async def publish_both() -> None:
            first_db = SessionLocal()
            second_db = SessionLocal()
            try:
                await asyncio.gather(
                    publish_dataset_table(
                        self.dataset.id,
                        self.orders.id,
                        request,
                        first_db,
                    ),
                    publish_dataset_table(
                        self.dataset.id,
                        self.items.id,
                        request,
                        second_db,
                    ),
                )
            finally:
                first_db.close()
                second_db.close()

        with (
            patch(
                "app.main.resolve_data_space",
                return_value=SimpleNamespace(id="default"),
            ),
            patch(
                "app.main.sync_catalog_serialized",
                new=AsyncMock(side_effect=sync),
            ),
        ):
            asyncio.run(publish_both())

        self.assertEqual(peak_calls, 1)
        self.db.expire_all()
        dataset_publication = self.db.get(DatasetPublication, self.dataset.id)
        self.assertIsNotNone(dataset_publication)
        self.assertEqual(dataset_publication.status, "ready")
        self.assertEqual(dataset_publication.last_error, "")
        for table_id in (self.orders.id, self.items.id):
            publication = self.db.get(DatasetTablePublication, table_id)
            self.assertIsNotNone(publication)
            self.assertEqual(publication.status, "ready")

    def test_table_publish_aborts_cleanly_when_target_is_deleted_during_sync(
        self,
    ) -> None:
        request = request_for_space()

        async def delete_during_sync(
            space,
            *,
            access_token,
            resource_name,
        ):
            cleanup = SessionLocal()
            try:
                cleanup.query(DatasetTablePublication).filter(
                    DatasetTablePublication.dataset_id == self.dataset_id
                ).delete(synchronize_session=False)
                cleanup.query(DatasetPublication).filter(
                    DatasetPublication.dataset_id == self.dataset_id
                ).delete(synchronize_session=False)
                cleanup.query(DatasetTable).filter(
                    DatasetTable.dataset_id == self.dataset_id
                ).delete(synchronize_session=False)
                cleanup.query(Dataset).filter(
                    Dataset.id == self.dataset_id
                ).delete(synchronize_session=False)
                cleanup.commit()
            finally:
                cleanup.close()
            return {
                "catalog_id": "catalog-deleted",
                "discovery_started": False,
                "resource_id": "resource-deleted",
            }

        with (
            patch(
                "app.main.resolve_data_space",
                return_value=SimpleNamespace(id="default"),
            ),
            patch(
                "app.main.sync_catalog_serialized",
                new=AsyncMock(side_effect=delete_during_sync),
            ),
        ):
            with self.assertRaises(HTTPException) as context:
                asyncio.run(
                    publish_dataset_table(
                        self.dataset_id,
                        self.orders_id,
                        request,
                        self.db,
                    )
                )

        self.assertEqual(context.exception.status_code, 404)
        self.db.expire_all()
        self.assertIsNone(
            self.db.get(DatasetTable, self.orders_id),
        )
        self.assertIsNone(
            self.db.get(DatasetTablePublication, self.orders_id),
        )
        self.assertIsNone(
            self.db.get(DatasetPublication, self.dataset_id),
        )

    def test_dataset_publish_publishes_all_tables_for_compatibility(self) -> None:
        request = request_for_space()

        async def sync(space, *, access_token, resource_name):
            return {
                "catalog_id": "catalog-1",
                "discovery_started": True,
                "resource_id": f"resource-{resource_name}",
            }

        with (
            patch(
                "app.main.resolve_data_space",
                return_value=SimpleNamespace(id="default"),
            ),
            patch(
                "app.main.sync_catalog_serialized",
                new=AsyncMock(side_effect=sync),
            ),
        ):
            result = asyncio.run(
                publish_dataset(
                    self.dataset.id,
                    request,
                    self.db,
                )
            )

        self.db.expire_all()
        self.assertEqual(result["status"], "ready")
        self.assertTrue(result["resource_id"])
        for table_id in (self.orders.id, self.items.id):
            publication = self.db.get(DatasetTablePublication, table_id)
            table = self.db.get(DatasetTable, table_id)
            self.assertIsNotNone(publication)
            self.assertEqual(publication.status, "ready")
            self.assertEqual(table.publication_status, "ready")
        dataset_publication = self.db.get(DatasetPublication, self.dataset.id)
        self.assertIsNotNone(dataset_publication)
        self.assertEqual(dataset_publication.status, "ready")

    def test_dataset_out_exposes_catalog_summary_fields(self) -> None:
        ingested_at = datetime(2026, 12, 20, 10, 30, tzinfo=UTC)
        publication = DatasetPublication(
            dataset_id=self.dataset.id,
            status="ready",
        )
        self.db.add(publication)
        self.dataset.last_ingested_at = ingested_at
        self.db.commit()
        self.db.refresh(self.dataset)

        payload = DatasetOut.model_validate(self.dataset).model_dump(mode="json")

        self.assertEqual(payload["publication_status"], "ready")
        self.assertEqual(payload["last_ingested_at"], "2026-12-20T10:30:00Z")
        self.assertTrue(payload["created_at"])

    def test_quality_check_api_carries_table_context(self) -> None:
        request = request_for_space()
        background = BackgroundTasks()
        check = create_table_quality_check(
            self.dataset.id,
            self.orders.id,
            request,
            background,
            self.db,
        )
        self.assertEqual(check["dataset_id"], self.dataset.id)
        self.assertEqual(check["table_id"], self.orders.id)
        self.assertEqual(check["status"], "queued")
        audit = self.db.scalar(
            select(DatasetAuditLog).where(
                DatasetAuditLog.dataset_id == self.dataset.id,
                DatasetAuditLog.table_id == self.orders.id,
                DatasetAuditLog.action == "table_quality_check",
            )
        )
        self.assertIsNotNone(audit)
        self.db.query(DatasetAuditLog).filter(
            DatasetAuditLog.id == audit.id
        ).delete(synchronize_session=False)
        check_row = self.db.get(DataQualityCheck, check["id"])
        if check_row is not None:
            self.db.delete(check_row)
        self.db.commit()

    def test_mount_queries_and_stale_cleanup_isolate_tables(self) -> None:
        control = SessionLocal()
        try:
            for table, record_id, stable_id in (
                (self.orders, f"orders-{self.suffix}", f"stable-orders-{self.suffix}"),
                (self.items, f"items-{self.suffix}", f"stable-items-{self.suffix}"),
            ):
                create_instance_mount(
                    control,
                    InstanceMountCreate(
                        source_space_id="default",
                        source_space_name="默认数据空间",
                        dataset_id=self.dataset.id,
                        dataset_name=self.dataset.name,
                        table_id=table.id,
                        table_name=table.display_name,
                        record_id=record_id,
                        stable_record_id=stable_id,
                        run_id=f"run-{table.id}",
                        source_kind="tabular",
                        source_title="orders.xlsx",
                        source_object="orders.xlsx",
                        target_kn_id="equipment-network",
                        target_object_type_id="device",
                        target_instance_key={"device_code": table.id},
                        mount_kind="supporting_data",
                        origin="manual",
                    ),
                    created_by="tester",
                )
            orders_mounts = list_instance_mounts_by_record(
                control,
                source_space_id="default",
                dataset_id=self.dataset.id,
                record_id=f"orders-{self.suffix}",
                table_id=self.orders.id,
            )
            self.assertEqual(
                orders_mounts[0].sources[0].table_id,
                self.orders.id,
            )
            self.assertEqual(
                list_instance_mounts_by_record(
                    control,
                    source_space_id="default",
                    dataset_id=self.dataset.id,
                    record_id=f"orders-{self.suffix}",
                    table_id=self.items.id,
                ),
                [],
            )
            self.assertEqual(
                mark_table_mounts_stale(
                    control,
                    source_space_id="default",
                    dataset_id=self.dataset.id,
                    table_id=self.orders.id,
                    actor="table-deleted",
                ),
                1,
            )
            control.commit()
            control.expire_all()
            remaining = list_instance_mounts_by_record(
                control,
                source_space_id="default",
                dataset_id=self.dataset.id,
                record_id=f"items-{self.suffix}",
                table_id=self.items.id,
            )
            self.assertEqual(len(remaining), 1)
            self.assertEqual(
                remaining[0].sources[0].table_id,
                self.items.id,
            )
        finally:
            mount_ids = list(
                control.scalars(
                    select(InstanceMount.id).where(
                        InstanceMount.dataset_id == self.dataset.id
                    )
                )
            )
            if mount_ids:
                control.query(InstanceMountSource).filter(
                    InstanceMountSource.mount_id.in_(mount_ids)
                ).delete(synchronize_session=False)
            control.query(InstanceMount).filter(
                InstanceMount.dataset_id == self.dataset.id
            ).delete(synchronize_session=False)
            control.commit()
            control.close()

    def test_mcp_table_tools_require_explicit_selection_for_multiple_tables(
        self,
    ) -> None:
        calls: list[tuple[str, str]] = []
        table_rows = [
            {"id": self.orders.id, "display_name": "Orders"},
            {"id": self.items.id, "display_name": "Items"},
        ]

        def request(method: str, path: str, **_kwargs):
            calls.append((method, path))
            if method == "GET" and path == f"/api/datasets/{self.dataset.id}/tables":
                return table_rows
            if path.endswith(f"/tables/{self.orders.id}/schema"):
                return {"fields": [{"name": "order_id"}]}
            return {}

        with patch.object(mcp_server, "_request", side_effect=request):
            schema = mcp_server.get_dataset_schema(self.dataset.id)
            records = mcp_server.query_dataset_records(self.dataset.id)
            selected = mcp_server.get_table_schema(
                self.dataset.id,
                self.orders.id,
            )
        self.assertTrue(schema["requires_table_selection"])
        self.assertEqual(len(schema["tables"]), 2)
        self.assertTrue(records["requires_table_selection"])
        self.assertEqual(selected, {"fields": [{"name": "order_id"}]})
        self.assertIn(
            ("GET", f"/api/datasets/{self.dataset.id}/tables/{self.orders.id}/schema"),
            calls,
        )


if __name__ == "__main__":
    unittest.main()
