# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from unittest.mock import patch

from fastapi import HTTPException
from starlette.requests import Request

from app.instance_mount_api import _sync_mount_media, unmount_instance
from app.models import InstanceMount


class FakeSession:
    def __init__(self) -> None:
        self.added: list[object] = []
        self.commit_count = 0
        self.closed = False

    def add(self, value: object) -> None:
        self.added.append(value)

    def commit(self) -> None:
        self.commit_count += 1

    def refresh(self, value: object) -> None:
        return None

    def close(self) -> None:
        self.closed = True


class InstanceMountUnmountTest(unittest.TestCase):
    def test_explicit_mount_can_skip_media_evidence_ontology_sync(self) -> None:
        mount = InstanceMount(
            id="mount-1",
            status="active",
            media_sync_status="not_applicable",
        )
        db = FakeSession()
        request = Request(
            {
                "type": "http",
                "method": "POST",
                "path": "/api/instance-mounts",
                "headers": [],
            }
        )

        with (
            patch("app.instance_mount_api.MEDIA_EVIDENCE_SYNC_ENABLED", True),
            patch(
                "app.instance_mount_api.sync_media_evidence",
            ) as sync,
        ):
            updated = _sync_mount_media(
                db,
                mount,
                request,
                sync_to_ontology=False,
            )

        sync.assert_not_called()
        self.assertEqual(updated.media_sync_status, "disabled")
        self.assertEqual(updated.media_instance_id, "")
        self.assertEqual(db.commit_count, 1)

    def test_media_sync_failure_preserves_previous_evidence_identity(self) -> None:
        mount = InstanceMount(
            id="mount-1",
            status="active",
            media_sync_status="synced",
            media_instance_id="media-1",
            media_object_type_id="media_evidence",
            media_relation_type_id="device_has_media_evidence",
            media_synced_at=None,
        )
        db = FakeSession()
        request = Request(
            {
                "type": "http",
                "method": "POST",
                "path": "/api/instance-mounts/mount-1/media-evidence/sync",
                "headers": [],
            }
        )

        with (
            patch("app.instance_mount_api.MEDIA_EVIDENCE_SYNC_ENABLED", True),
            patch(
                "app.instance_mount_api.sync_media_evidence",
                side_effect=RuntimeError("gateway unavailable"),
            ),
        ):
            updated = _sync_mount_media(db, mount, request)

        self.assertEqual(updated.media_sync_status, "failed")
        self.assertEqual(updated.media_instance_id, "media-1")
        self.assertEqual(updated.media_object_type_id, "media_evidence")
        self.assertEqual(updated.media_relation_type_id, "device_has_media_evidence")
        self.assertIn("gateway unavailable", updated.media_sync_error)

    def test_media_cleanup_failure_keeps_the_mount_retryable(self) -> None:
        mount = InstanceMount(
            id="mount-1",
            status="active",
            media_sync_status="synced",
            media_instance_id="media-1",
        )
        db = FakeSession()
        request = Request(
            {
                "type": "http",
                "method": "DELETE",
                "path": "/api/instance-mounts/mount-1",
                "headers": [],
            }
        )

        with (
            patch("app.instance_mount_api.SessionLocal", return_value=db),
            patch("app.instance_mount_api._mount_or_404", return_value=mount),
            patch(
                "app.instance_mount_api.delete_media_evidence",
                side_effect=RuntimeError("gateway unavailable"),
            ),
            patch("app.instance_mount_api.remove_instance_mount") as remove_mount,
        ):
            with self.assertRaises(HTTPException) as raised:
                unmount_instance("mount-1", request)

        self.assertEqual(raised.exception.status_code, 409)
        self.assertEqual(mount.status, "active")
        self.assertEqual(mount.media_sync_status, "delete_failed")
        self.assertIn("gateway unavailable", mount.media_sync_error)
        self.assertEqual(db.commit_count, 1)
        remove_mount.assert_not_called()
        self.assertTrue(db.closed)


if __name__ == "__main__":
    unittest.main()
