# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch
from uuid import uuid4

import httpx
from fastapi.testclient import TestClient
from starlette.requests import Request

from app.database import SessionLocal, init_database, session_for_space
from app.instance_mount_api import delete_object_instances
from app.instance_mount_service import (
    create_instance_mount,
    instance_identity_uk,
    list_instance_mounts_by_instance,
    list_instance_mounts_by_object_type,
    list_instance_mounts_by_record,
    mark_dataset_mounts_stale,
    mark_run_mounts_stale,
    page_instance_mounts_by_record,
    page_instance_mounts_by_target,
    remove_instance_mount,
    update_instance_mount_status,
)
from app.instance_mount_validation import (
    load_source_record_snapshot,
    source_record_matches,
)
from app.models import Dataset, DatasetRecord, IngestionRun, InstanceMount
from app.instance_mount_target import TargetCheck
from app.main import app
from app.schemas import InstanceMountCreate
from app.schemas import InstanceDeleteRequest


class InstanceMountTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()

    def test_mount_is_idempotent_and_can_be_read_from_both_sides(self) -> None:
        suffix = uuid4().hex[:10]
        space_db = session_for_space("default")
        control_db = SessionLocal()
        dataset = Dataset(
            name=f"Mount test {suffix}",
            slug=f"mount-test-{suffix}",
            description="",
            data_type="document",
            target_table="mount_test",
        )
        space_db.add(dataset)
        space_db.commit()
        space_db.refresh(dataset)
        try:
            payload = InstanceMountCreate(
                source_space_id="default",
                source_space_name="默认数据空间",
                dataset_id=dataset.id,
                dataset_name=dataset.name,
                record_id=f"record-{suffix}",
                stable_record_id=f"stable-{suffix}",
                run_id=f"run-{suffix}",
                source_kind="document",
                source_title="验收报告.pdf",
                source_object="验收报告.pdf",
                asset_path=f"artifacts/{suffix}.pdf",
                media_type="application/pdf",
                file_size=1024,
                content_preview="设备编号 EQ-1001",
                target_kn_id="equipment-network",
                target_kn_name="设备知识网络",
                target_object_type_id="device",
                target_object_type_name="设备",
                target_instance_key={"device_code": "EQ-1001"},
                target_instance_display="一号设备",
                mount_kind="evidence",
                origin="manual",
                confidence=1,
            )

            first = create_instance_mount(
                control_db,
                payload,
                created_by="tester",
            )
            second = create_instance_mount(
                control_db,
                payload.model_copy(update={"source_title": "验收报告-更新.pdf"}),
                created_by="reviewer",
            )

            self.assertEqual(first.id, second.id)
            self.assertEqual(second.source_title, "验收报告-更新.pdf")
            self.assertEqual(second.created_by, "tester")
            self.assertEqual(second.verified_by, "reviewer")

            by_record = list_instance_mounts_by_record(
                control_db,
                source_space_id="default",
                dataset_id=dataset.id,
                record_id=payload.record_id,
            )
            by_instance = list_instance_mounts_by_instance(
                control_db,
                target_kn_id=payload.target_kn_id,
                target_object_type_id=payload.target_object_type_id,
                target_instance_key=payload.target_instance_key,
            )
            self.assertEqual([item.id for item in by_record], [first.id])
            self.assertEqual([item.id for item in by_instance], [first.id])
            page_total, page_items = page_instance_mounts_by_record(
                control_db,
                source_space_id="default",
                dataset_id=dataset.id,
                record_id=payload.record_id,
                page=1,
                page_size=1,
            )
            self.assertEqual(page_total, 1)
            self.assertEqual([item.id for item in page_items], [first.id])
            target_total, target_items = page_instance_mounts_by_target(
                control_db,
                target_kn_id=payload.target_kn_id,
                target_object_type_id=payload.target_object_type_id,
                target_instance_key=payload.target_instance_key,
                page=1,
                page_size=1,
            )
            self.assertEqual(target_total, 1)
            self.assertEqual([item.id for item in target_items], [first.id])

            update_instance_mount_status(
                control_db,
                first,
                status="stale",
                actor="reconciler",
            )
            control_db.commit()
            self.assertEqual(
                list_instance_mounts_by_instance(
                    control_db,
                    target_kn_id=payload.target_kn_id,
                    target_object_type_id=payload.target_object_type_id,
                    target_instance_key=payload.target_instance_key,
                ),
                [],
            )
            self.assertEqual(
                [
                    item.id
                    for item in list_instance_mounts_by_instance(
                        control_db,
                        target_kn_id=payload.target_kn_id,
                        target_object_type_id=payload.target_object_type_id,
                        target_instance_key=payload.target_instance_key,
                        include_unhealthy=True,
                    )
                ],
                [first.id],
            )
            update_instance_mount_status(
                control_db,
                first,
                status="active",
                actor="reconciler",
            )
            control_db.commit()

            remove_instance_mount(control_db, first, actor="reviewer")
            self.assertEqual(
                list_instance_mounts_by_instance(
                    control_db,
                    target_kn_id=payload.target_kn_id,
                    target_object_type_id=payload.target_object_type_id,
                    target_instance_key=payload.target_instance_key,
                ),
                [],
            )

            object_type_mount = create_instance_mount(
                control_db,
                payload.model_copy(
                    update={
                        "record_id": f"object-type-record-{suffix}",
                        "stable_record_id": f"object-type-stable-{suffix}",
                        "target_scope": "object_type",
                        "target_instance_key": {},
                        "target_instance_display": "设备",
                    }
                ),
                created_by="tester",
            )
            self.assertEqual(
                [
                    item.id
                    for item in list_instance_mounts_by_object_type(
                        control_db,
                        target_kn_id=payload.target_kn_id,
                        target_object_type_id=payload.target_object_type_id,
                    )
                ],
                [object_type_mount.id],
            )
            self.assertEqual(
                mark_run_mounts_stale(
                    control_db,
                    source_space_id="default",
                    run_id=payload.run_id,
                    actor="source-deleted",
                ),
                1,
            )
            control_db.commit()
            self.assertEqual(
                list_instance_mounts_by_object_type(
                    control_db,
                    target_kn_id=payload.target_kn_id,
                    target_object_type_id=payload.target_object_type_id,
                ),
                [],
            )
            self.assertEqual(
                mark_dataset_mounts_stale(
                    control_db,
                    source_space_id="default",
                    dataset_id=dataset.id,
                    actor="dataset-deleted",
                ),
                1,
            )
            control_db.commit()

            reference_mount = create_instance_mount(
                control_db,
                payload.model_copy(
                    update={
                        "mount_kind": "reference",
                        "reason": "维修记录参考材料",
                    }
                ),
                created_by="tester",
            )
            self.assertNotEqual(reference_mount.id, first.id)
            self.assertEqual(reference_mount.mount_kind, "reference")
            self.assertEqual(reference_mount.reason, "维修记录参考材料")
            self.assertEqual(
                [
                    item.mount_kind
                    for item in list_instance_mounts_by_record(
                        control_db,
                        source_space_id="default",
                        dataset_id=dataset.id,
                        record_id=payload.record_id,
                    )
                ],
                ["reference"],
            )
        finally:
            control_db.query(InstanceMount).filter(
                InstanceMount.dataset_id == dataset.id
            ).delete(synchronize_session=False)
            control_db.commit()
            control_db.close()
            space_db.delete(dataset)
            space_db.commit()
            space_db.close()

    def test_source_record_must_belong_to_dataset_and_keep_identity(self) -> None:
        suffix = uuid4().hex[:10]
        db = session_for_space("default")
        dataset = Dataset(
            name=f"Mount source test {suffix}",
            slug=f"mount-source-test-{suffix}",
            description="",
            data_type="tabular",
            target_table="mount_source_test",
        )
        db.add(dataset)
        db.flush()
        run = IngestionRun(
            dataset_id=dataset.id,
            template_code="tabular_standard",
            status="success",
            original_name="source.csv",
        )
        db.add(run)
        db.flush()
        record = DatasetRecord(
            dataset_id=dataset.id,
            run_id=run.id,
            fingerprint=f"fingerprint-{suffix}",
            record_key=f"key-{suffix}",
            data_type="tabular",
            payload={"device_code": "EQ-001"},
            created_at=datetime.now(UTC),
        )
        db.add(record)
        db.commit()
        try:
            snapshot = load_source_record_snapshot(
                db,
                dataset,
                record_id=record.id,
                stable_record_id_value=record.stable_record_id,
            )
            self.assertIsNotNone(snapshot)
            self.assertEqual(snapshot.payload["device_code"], "EQ-001")
            self.assertTrue(
                source_record_matches(
                    db,
                    dataset,
                    record_id=record.id,
                    stable_record_id_value=record.stable_record_id,
                )
            )
            self.assertFalse(
                source_record_matches(
                    db,
                    dataset,
                    record_id=record.id,
                    stable_record_id_value="wrong-stable-id",
                )
            )
            self.assertFalse(
                source_record_matches(
                    db,
                    dataset,
                    record_id=f"missing-{suffix}",
                    stable_record_id_value=record.stable_record_id,
                )
            )
        finally:
            db.delete(record)
            db.delete(run)
            db.delete(dataset)
            db.commit()
            db.close()

    def test_batch_api_mounts_multiple_source_records(self) -> None:
        suffix = uuid4().hex[:10]
        space_db = session_for_space("default")
        control_db = SessionLocal()
        dataset = Dataset(
            name=f"Batch mount {suffix}",
            slug=f"batch-mount-{suffix}",
            description="",
            data_type="tabular",
            target_table="batch_mount",
        )
        space_db.add(dataset)
        space_db.commit()
        space_db.refresh(dataset)
        run = IngestionRun(
            dataset_id=dataset.id,
            template_code="tabular_standard",
            status="success",
            original_name="batch.csv",
        )
        space_db.add(run)
        space_db.commit()
        records = []
        for index in range(2):
            record = DatasetRecord(
                dataset_id=dataset.id,
                run_id=run.id,
                fingerprint=f"fingerprint-{suffix}-{index}",
                record_key=f"key-{suffix}-{index}",
                data_type="row",
                payload={"device_code": f"EQ-{index:03d}"},
                created_at=datetime.now(UTC),
            )
            space_db.add(record)
            records.append(record)
        space_db.commit()
        try:
            target_checks = {
                str(index): TargetCheck(
                    True,
                    network_name="设备网络",
                    object_type_name="设备",
                    display_key="device_name",
                    primary_keys=("device_code",),
                    instance_display=f"设备 {index}",
                )
                for index in range(2)
            }
            payload = {
                "mounts": [
                    {
                        "source_space_id": "default",
                        "dataset_id": dataset.id,
                        "record_id": record.id,
                        "stable_record_id": record.stable_record_id,
                        "target_kn_id": "equipment-network",
                        "target_object_type_id": "device",
                        "target_scope": "instance",
                        "target_instance_key": {
                            "device_code": f"EQ-{index:03d}"
                        },
                        "mount_kind": "supporting_data",
                        "origin": "auto",
                    }
                    for index, record in enumerate(records)
                ]
            }
            with (
                patch("app.auth.AUTH_ENABLED", False),
                patch(
                    "app.instance_mount_api.verify_mount_targets_same_object_type",
                    return_value=target_checks,
                ),
                patch(
                    "app.instance_mount_api.MEDIA_EVIDENCE_SYNC_ENABLED",
                    False,
                ),
                TestClient(app) as client,
            ):
                response = client.post(
                    "/api/instance-mounts/batch",
                    headers={"x-data-ingestion-space": "default"},
                    json=payload,
                )
            self.assertEqual(response.status_code, 200, response.text)
            body = response.json()
            self.assertEqual(body["succeeded"], 2)
            self.assertEqual(body["failed"], 0)
            self.assertEqual(
                [item["mount"]["origin"] for item in body["items"]],
                ["auto", "auto"],
            )
        finally:
            control_db.query(InstanceMount).filter(
                InstanceMount.dataset_id == dataset.id
            ).delete(synchronize_session=False)
            control_db.commit()
            control_db.close()
            space_db.query(DatasetRecord).filter(
                DatasetRecord.dataset_id == dataset.id
            ).delete(synchronize_session=False)
            space_db.query(IngestionRun).filter(
                IngestionRun.dataset_id == dataset.id
            ).delete(synchronize_session=False)
            space_db.delete(dataset)
            space_db.commit()
            space_db.close()

    def test_reconcile_refreshes_mount_source_snapshot(self) -> None:
        suffix = uuid4().hex[:10]
        space_db = session_for_space("default")
        control_db = SessionLocal()
        dataset = Dataset(
            name=f"Reconcile source {suffix}",
            slug=f"reconcile-source-{suffix}",
            description="",
            data_type="document",
            target_table="reconcile_source",
        )
        space_db.add(dataset)
        space_db.commit()
        space_db.refresh(dataset)
        run = IngestionRun(
            dataset_id=dataset.id,
            template_code="document_standard",
            status="success",
            original_name="old-name.pdf",
        )
        space_db.add(run)
        space_db.commit()
        record = DatasetRecord(
            dataset_id=dataset.id,
            run_id=run.id,
            fingerprint=f"fingerprint-{suffix}",
            record_key=f"key-{suffix}",
            data_type="document",
            payload={"filename": "old-name.pdf", "text_preview": "old"},
            created_at=datetime.now(UTC),
        )
        space_db.add(record)
        space_db.commit()
        try:
            mount = create_instance_mount(
                control_db,
                InstanceMountCreate(
                    source_space_id="default",
                    source_space_name="默认数据空间",
                    dataset_id=dataset.id,
                    dataset_name=dataset.name,
                    record_id=record.id,
                    stable_record_id=record.stable_record_id,
                    run_id=run.id,
                    source_kind="document",
                    source_title="old-name.pdf",
                    content_preview="old",
                    target_kn_id="equipment-network",
                    target_object_type_id="device",
                    target_instance_key={"id": "auto_system-1"},
                ),
                created_by="tester",
            )
            record.payload = {
                "filename": "new-name.pdf",
                "text_preview": "new",
            }
            space_db.commit()
            target = TargetCheck(
                True,
                network_name="设备网络",
                object_type_name="设备",
                instance_display="系统实例",
            )
            with (
                patch("app.auth.AUTH_ENABLED", False),
                patch(
                    "app.instance_mount_api._check_mount_target",
                    return_value=target,
                ),
                TestClient(app) as client,
            ):
                response = client.post(
                    "/api/instance-mounts/reconcile",
                    json={"mount_ids": [mount.id]},
                )
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.json()["active"], 1)
            control_db.refresh(mount)
            self.assertEqual(mount.source_title, "new-name.pdf")
            self.assertEqual(mount.content_preview, "new")
            self.assertEqual(mount.target_instance_display, "系统实例")
        finally:
            control_db.query(InstanceMount).filter(
                InstanceMount.dataset_id == dataset.id
            ).delete(synchronize_session=False)
            control_db.commit()
            control_db.close()
            space_db.delete(record)
            space_db.delete(run)
            space_db.delete(dataset)
            space_db.commit()
            space_db.close()

    def test_instance_identity_ignores_key_order(self) -> None:
        self.assertEqual(
            instance_identity_uk({"device": "A", "region": "north"}),
            instance_identity_uk({"region": "north", "device": "A"}),
        )

    def test_delete_object_instance_removes_mounts(self) -> None:
        suffix = uuid4().hex[:10]
        control_db = SessionLocal()
        payload = InstanceMountCreate(
            source_space_id="default",
            dataset_id=f"dataset-{suffix}",
            record_id=f"record-{suffix}",
            stable_record_id=f"stable-{suffix}",
            target_kn_id="equipment-network",
            target_object_type_id="device",
            target_instance_key={"id": f"auto_{suffix}"},
        )
        mount = create_instance_mount(control_db, payload, created_by="tester")
        response = httpx.Response(
            204,
            request=httpx.Request("POST", "http://gateway.test"),
        )
        client = MagicMock()
        client.__enter__.return_value = client
        client.__exit__.return_value = False
        client.post.return_value = response
        request = Request(
            {
                "type": "http",
                "method": "POST",
                "path": "/api/instance-mounts/instances/delete",
                "headers": [],
            }
        )
        try:
            with patch(
                "app.instance_mount_api.httpx.Client",
                return_value=client,
            ):
                result = delete_object_instances(
                    InstanceDeleteRequest(
                        target_kn_id="equipment-network",
                        target_object_type_id="device",
                        resource_id="resource-1",
                        instance_ids=[f"auto_{suffix}"],
                        target_instance_keys=[{"id": f"auto_{suffix}"}],
                    ),
                    request,
                )
            control_db.refresh(mount)
            self.assertEqual(result.deleted, 1)
            self.assertEqual(result.mounts_removed, 1)
            self.assertEqual(mount.status, "removed")
        finally:
            control_db.query(InstanceMount).filter(
                InstanceMount.dataset_id == payload.dataset_id
            ).delete(synchronize_session=False)
            control_db.commit()
            control_db.close()

    def test_single_mount_allows_disabled_target_validation(self) -> None:
        suffix = uuid4().hex[:10]
        space_db = session_for_space("default")
        control_db = SessionLocal()
        dataset = Dataset(
            name=f"Disabled validation {suffix}",
            slug=f"disabled-validation-{suffix}",
            description="",
            data_type="document",
            target_table="disabled_validation",
        )
        space_db.add(dataset)
        space_db.commit()
        space_db.refresh(dataset)
        run = IngestionRun(
            dataset_id=dataset.id,
            template_code="document_standard",
            status="success",
            original_name="验收报告.pdf",
        )
        space_db.add(run)
        space_db.commit()
        record = DatasetRecord(
            dataset_id=dataset.id,
            run_id=run.id,
            fingerprint=f"fingerprint-{suffix}",
            record_key=f"key-{suffix}",
            data_type="document",
            payload={"filename": "验收报告.pdf"},
            created_at=datetime.now(UTC),
        )
        space_db.add(record)
        space_db.commit()
        try:
            with (
                patch("app.auth.AUTH_ENABLED", False),
                patch(
                    "app.instance_mount_api.INSTANCE_MOUNT_TARGET_VALIDATION_ENABLED",
                    False,
                ),
                patch(
                    "app.instance_mount_api.MEDIA_EVIDENCE_SYNC_ENABLED",
                    False,
                ),
                TestClient(app) as client,
            ):
                response = client.post(
                    "/api/instance-mounts",
                    headers={"x-data-ingestion-space": "default"},
                    json={
                        "source_space_id": "default",
                        "dataset_id": dataset.id,
                        "record_id": record.id,
                        "stable_record_id": record.stable_record_id,
                        "target_kn_id": "equipment-network",
                        "target_object_type_id": "device",
                        "target_scope": "instance",
                        "target_instance_key": {"id": "auto_system-1"},
                        "mount_kind": "evidence",
                        "origin": "manual",
                    },
                )
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.json()["target_instance_key"], {"id": "auto_system-1"})
        finally:
            control_db.query(InstanceMount).filter(
                InstanceMount.dataset_id == dataset.id
            ).delete(synchronize_session=False)
            control_db.commit()
            control_db.close()
            space_db.delete(record)
            space_db.delete(run)
            space_db.delete(dataset)
            space_db.commit()
            space_db.close()


if __name__ == "__main__":
    unittest.main()
