# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from unittest.mock import patch

from fastapi import HTTPException
from starlette.requests import Request

from app.instance_mount_api import unmount_instance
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

    def close(self) -> None:
        self.closed = True


class InstanceMountUnmountTest(unittest.TestCase):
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
