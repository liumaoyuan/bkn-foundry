# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from uuid import uuid4

from app.database import SessionLocal, init_database, session_for_space
from app.instance_mount_service import (
    create_instance_mount,
    instance_identity_uk,
    list_instance_mounts_by_instance,
    list_instance_mounts_by_object_type,
    list_instance_mounts_by_record,
    remove_instance_mount,
)
from app.models import Dataset, InstanceMount
from app.schemas import InstanceMountCreate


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
        finally:
            control_db.query(InstanceMount).filter(
                InstanceMount.dataset_id == dataset.id
            ).delete(synchronize_session=False)
            control_db.commit()
            control_db.close()
            space_db.delete(dataset)
            space_db.commit()
            space_db.close()

    def test_instance_identity_ignores_key_order(self) -> None:
        self.assertEqual(
            instance_identity_uk({"device": "A", "region": "north"}),
            instance_identity_uk({"region": "north", "device": "A"}),
        )


if __name__ == "__main__":
    unittest.main()
