# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

import unittest
from datetime import timedelta
from unittest.mock import patch

from fastapi import HTTPException
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from starlette.requests import Request

from app.instance_mount_api import cleanup_deleted_instance
from app.instance_mount_service import instance_identity_uk
from app.models import InstanceMount, InstanceMountSource, utc_now
from app.schemas import InstanceCleanupRequest


class InstanceCleanupTest(unittest.TestCase):
    def setUp(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        InstanceMount.__table__.create(engine)
        InstanceMountSource.__table__.create(engine)
        self.sessions = sessionmaker(bind=engine)
        key = {"serial": 9007199254740993, "site": "A"}
        now = utc_now()
        self.data = InstanceCleanupRequest(
            target_kn_id="kn",
            target_object_type_id="ot",
            target_instance_key=key,
            deleted_at_ms=int(now.timestamp() * 1000),
        )
        self.request = Request({
            "type": "http", "method": "POST", "headers": [
                (b"x-data-ingestion-actor-subject", b"user"),
                (b"x-data-ingestion-actor-type", b"user"),
            ],
        })
        with self.sessions.begin() as db:
            for name in ("old", "new", "other", "object"):
                db.add(InstanceMount(
                    id=name, source_space_id="space", dataset_id="ds", record_id=name, stable_record_id=name,
                    content_fingerprint=name, media_instance_id="media-" + name,
                    target_kn_id="kn" if name != "other" else "kn2",
                    target_object_type_id="ot",
                    target_scope="object_type" if name == "object" else "instance",
                    target_instance_key=key, target_instance_uk=instance_identity_uk(key),
                    updated_at=now + timedelta(seconds=1 if name == "new" else -1),
                ))

    def test_external_request_rejected(self):
        with self.assertRaises(HTTPException) as error:
            cleanup_deleted_instance(self.data, self.request)
        self.assertEqual(error.exception.status_code, 403)

    def test_retry_after_media_failure_and_replay(self):
        self.request.state.internal_service_call = True
        with (
            patch("app.instance_mount_api.SessionLocal", self.sessions),
            patch("app.instance_mount_api.httpx.Client") as factory,
        ):
            request = factory.return_value.__enter__.return_value.request
            request.return_value.status_code = 500
            request.return_value.text = "retry"
            with self.assertRaises(HTTPException):
                cleanup_deleted_instance(self.data, self.request)
            with self.sessions() as db:
                self.assertEqual(db.get(InstanceMount, "old").status, "active")
            request.return_value.status_code = 200
            self.assertEqual(cleanup_deleted_instance(self.data, self.request)["mounts_removed"], 1)
            self.assertEqual(cleanup_deleted_instance(self.data, self.request)["mounts_removed"], 0)
            self.assertEqual(request.call_count, 2)
            self.assertIn("/api/vega-backend/in/v1/", request.call_args.args[1])
            self.assertEqual(request.call_args.kwargs["json"]["filter_condition"]["value"], ["media-old"])
            with self.sessions() as db:
                removed = db.scalars(select(InstanceMount).where(InstanceMount.status == "removed")).all()
                self.assertEqual([m.id for m in removed], ["old"])
