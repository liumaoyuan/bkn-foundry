# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from datetime import UTC, datetime
from typing import Any

import httpx

from app.media_evidence_service import (
    MEDIA_EVIDENCE_CATALOG_ID,
    MEDIA_PROPERTIES,
    media_business_key_property,
    media_kind,
    media_relation_type_id,
    media_resource_id,
    sync_media_evidence,
)
from app.models import InstanceMount, InstanceMountSource


def _mount(*, media_type: str, file_name: str) -> InstanceMount:
    mount = InstanceMount(
        id="mount123",
        source_space_id="default",
        source_space_name="默认数据空间",
        dataset_id="dataset123",
        dataset_name="现场照片",
        record_id="record123",
        stable_record_id="stable123",
        content_fingerprint="content123",
        run_id="run123",
        source_kind="image" if media_type.startswith("image/") else "video",
        source_title=file_name,
        source_object=file_name,
        asset_path=f"artifacts/{file_name}",
        media_type=media_type,
        file_size=128,
        content_preview="现场取证",
        target_kn_id="equipment",
        target_kn_name="设备网络",
        target_object_type_id="device",
        target_object_type_name="设备",
        target_scope="instance",
        target_instance_key={"device_code": "EQ-001"},
        target_instance_uk="target-uk",
        target_instance_display="一号设备",
        mount_kind="evidence",
        origin="manual",
        status="active",
        confidence=1,
        reason="",
        media_instance_id="",
        media_object_type_id="",
        media_relation_type_id="",
        media_sync_status="not_applicable",
        media_sync_error="",
        created_by="tester",
        verified_by="tester",
        created_at=datetime(2026, 12, 1, 8, 0, tzinfo=UTC),
        updated_at=datetime(2026, 12, 1, 8, 0, tzinfo=UTC),
    )
    mount.sources = [
        InstanceMountSource(
            id="source123",
            source_space_id="default",
            source_space_name="默认数据空间",
            dataset_id="dataset123",
            dataset_name="现场照片",
            record_id="record123",
            stable_record_id="stable123",
            content_fingerprint="content123",
            run_id="run123",
            source_kind=mount.source_kind,
            source_title=file_name,
            source_object=file_name,
            asset_path=mount.asset_path,
            media_type=media_type,
            file_size=128,
            content_preview="现场取证",
            status="active",
        )
    ]
    return mount


class FakeGateway:
    def __init__(
        self,
        *,
        fail_relations: bool = False,
        object_type_create_returns_list: bool = False,
    ) -> None:
        self.object_type = {
            "id": "media_evidence",
            "name": "媒体证据",
            "primary_keys": ["evidence_id"],
            "display_key": "title",
            "data_properties": [dict(item) for item in MEDIA_PROPERTIES],
        }
        self.relation_type = None
        self.resource = None
        self.resource_updates: list[dict[str, Any]] = []
        self.documents: dict[str, dict[str, Any]] = {}
        self.calls: list[tuple[str, str]] = []
        self.fail_relations = fail_relations
        self.object_type_create_returns_list = object_type_create_returns_list

    def close(self) -> None:
        return None

    def get(self, path: str) -> httpx.Response:
        return self.request("GET", path)

    def request(
        self,
        method: str,
        path: str,
        *,
        json: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> httpx.Response:
        self.calls.append((method, path))
        override = (headers or {}).get("x-http-method-override", "")
        if "object-types" in path:
            if method == "GET" and path.endswith("/object-types"):
                return self._response(200, {"entries": [self.object_type]})
            if method == "GET":
                return self._response(200, {"entries": [self.object_type]})
            if method == "POST":
                self.object_type = json["entries"][0]
                return self._response(
                    201,
                    [{"id": self.object_type["id"]}]
                    if self.object_type_create_returns_list
                    else {"id": self.object_type["id"]},
                )
            if method == "PUT":
                self.object_type = json
                return self._response(204)
        if "relation-types" in path:
            if self.fail_relations:
                return self._response(403, {"message": "forbidden"})
            if method == "GET":
                entries = [self.relation_type] if self.relation_type else []
                return self._response(200, {"entries": entries})
            if method == "POST":
                self.relation_type = json["entries"][0]
                return self._response(201, {"id": self.relation_type["id"]})
            if method == "PUT":
                self.relation_type = json
                return self._response(204)
        if path == f"/api/vega-backend/v1/catalogs/{MEDIA_EVIDENCE_CATALOG_ID}":
            return self._response(
                200,
                {
                    "entries": [
                        {
                            "id": MEDIA_EVIDENCE_CATALOG_ID,
                            "built_in": False,
                        }
                    ]
                },
            )
        if path == "/api/vega-backend/v1/resources":
            if method == "POST":
                self.resource = {**json, "update_time": 100}
                return self._response(201, {"id": json["id"]})
        if "/api/vega-backend/v1/resources/" in path and path.endswith("/data"):
            if override == "DELETE":
                for document_id in json["filter_condition"]["value"]:
                    self.documents.pop(document_id, None)
                return self._response(204)
            if override == "POST":
                self.documents[json["id"]] = json
                return self._response(201)
        if "/api/vega-backend/v1/resources/" in path:
            if self.resource is None:
                return self._response(404, {"message": "not found"})
            if method == "PUT":
                if json["expected_update_time"] != self.resource["update_time"]:
                    return self._response(
                        409,
                        {"message": "resource update conflict"},
                    )
                expected_update_time = json["expected_update_time"]
                self.resource_updates.append(dict(json))
                self.resource = {
                    key: value
                    for key, value in json.items()
                    if key != "expected_update_time"
                }
                self.resource["update_time"] = expected_update_time + 1
                return self._response(204)
            return self._response(200, {"entries": [self.resource]})
        raise AssertionError(f"unexpected request: {method} {path}")

    @staticmethod
    def _response(status_code: int, json: Any = None) -> httpx.Response:
        request = httpx.Request("GET", "http://gateway.test")
        if status_code == 204:
            return httpx.Response(status_code, request=request)
        return httpx.Response(status_code, json=json or {}, request=request)


class MediaEvidenceServiceTest(unittest.TestCase):
    def test_media_kind_recognizes_images_videos_and_documents(self) -> None:
        self.assertEqual(media_kind("image/jpeg", "photo.jpg"), "image")
        self.assertEqual(media_kind("video/mp4", "clip.mp4"), "video")
        self.assertEqual(media_kind("application/pdf", "report.pdf"), "document")
        self.assertEqual(media_kind("", "unknown.bin"), "other")

    def test_structured_record_without_asset_is_not_applicable(self) -> None:
        mount = _mount(media_type="", file_name="record")
        mount.asset_path = ""
        gateway = FakeGateway()

        result = sync_media_evidence(mount, {}, client=gateway)  # type: ignore[arg-type]

        self.assertEqual(result.status, "not_applicable")
        self.assertEqual(gateway.calls, [])

    def test_image_and_video_mounts_create_media_instances_and_relations(self) -> None:
        for media_type, file_name, expected_kind in (
            ("image/jpeg", "现场照片.jpg", "image"),
            ("video/mp4", "现场视频.mp4", "video"),
        ):
            with self.subTest(media_type=media_type):
                gateway = FakeGateway()
                mount = _mount(media_type=media_type, file_name=file_name)
                mount.reason = "设备验收现场材料"

                result = sync_media_evidence(
                    mount,
                    {"authorization": "Bearer test"},
                    client=gateway,  # type: ignore[arg-type]
                )

                self.assertEqual(result.status, "synced")
                self.assertEqual(result.media_object_type_id, "media_evidence")
                self.assertEqual(
                    result.media_instance_id,
                    "media_mount_mount123",
                )
                self.assertEqual(
                    result.relation_type_id,
                    media_relation_type_id("device", ("device_code",)),
                )
                self.assertIsNotNone(gateway.relation_type)
                self.assertEqual(
                    gateway.relation_type["source_object_type_id"],
                    "device",
                )
                self.assertEqual(
                    gateway.relation_type["target_object_type_id"],
                    "media_evidence",
                )
                document = gateway.documents["media_mount_mount123"]
                self.assertEqual(document["media_kind"], expected_kind)
                self.assertEqual(document["media_type"], media_type)
                self.assertEqual(document["mount_kind"], "evidence")
                self.assertEqual(document["mount_reason"], "设备验收现场材料")
                self.assertEqual(document["source_space_name"], "默认数据空间")
                self.assertEqual(document["dataset_name"], "现场照片")
                self.assertEqual(document["source_count"], 1)
                self.assertEqual(document["source_records"][0]["record_id"], "record123")
                self.assertEqual(document["business_kn_name"], "设备网络")
                self.assertEqual(document["business_object_type_name"], "设备")
                self.assertEqual(document["business_instance_display"], "一号设备")
                self.assertEqual(
                    document[media_business_key_property("device_code")],
                    "EQ-001",
                )
                self.assertEqual(
                    gateway.relation_type["mapping_rules"][0]["target_property"][
                        "name"
                    ],
                    media_business_key_property("device_code"),
                )
                self.assertEqual(
                    gateway.resource["id"],
                    media_resource_id("equipment"),
                )
                self.assertEqual(
                    gateway.object_type["data_source"]["id"],
                    media_resource_id("equipment"),
                )

    def test_sync_is_idempotent_for_the_same_mount(self) -> None:
        gateway = FakeGateway()
        mount = _mount(media_type="image/png", file_name="现场截图.png")

        first = sync_media_evidence(mount, {}, client=gateway)  # type: ignore[arg-type]
        second = sync_media_evidence(mount, {}, client=gateway)  # type: ignore[arg-type]

        self.assertEqual(first.media_instance_id, second.media_instance_id)
        self.assertEqual(len(gateway.documents), 1)

    def test_resource_schema_update_sends_current_update_time(self) -> None:
        gateway = FakeGateway()
        gateway.resource = {
            "id": media_resource_id("equipment"),
            "catalog_id": MEDIA_EVIDENCE_CATALOG_ID,
            "built_in": False,
            "category": "dataset",
            "name": media_resource_id("equipment"),
            "description": "旧媒体证据资源",
            "enabled": True,
            "status": "active",
            "tags": ["data-ingestion", "media-evidence"],
            "schema_definition": [{"name": "id", "type": "string"}],
            "update_time": 123,
        }
        mount = _mount(media_type="image/png", file_name="现场截图.png")

        result = sync_media_evidence(mount, {}, client=gateway)  # type: ignore[arg-type]

        self.assertEqual(result.status, "synced")
        self.assertEqual(len(gateway.resource_updates), 1)
        self.assertEqual(
            gateway.resource_updates[0]["expected_update_time"],
            123,
        )
        self.assertGreater(
            len(gateway.resource_updates[0]["schema_definition"]),
            1,
        )

    def test_relation_failure_keeps_the_created_media_instance(self) -> None:
        gateway = FakeGateway(fail_relations=True)
        mount = _mount(media_type="video/webm", file_name="现场记录.webm")

        result = sync_media_evidence(mount, {}, client=gateway)  # type: ignore[arg-type]

        self.assertEqual(result.status, "partial")
        self.assertEqual(result.media_instance_id, "media_mount_mount123")
        self.assertIn("forbidden", result.error)
        self.assertIn("media_mount_mount123", gateway.documents)

    def test_system_identity_does_not_override_media_document_id(self) -> None:
        gateway = FakeGateway()
        mount = _mount(media_type="image/png", file_name="现场截图.png")
        mount.target_instance_key = {"id": "auto_stable-1"}

        result = sync_media_evidence(mount, {}, client=gateway)  # type: ignore[arg-type]

        self.assertEqual(result.status, "synced")
        document = gateway.documents["media_mount_mount123"]
        self.assertEqual(document["id"], "media_mount_mount123")
        self.assertEqual(document["evidence_id"], "media_mount_mount123")
        self.assertEqual(
            document[media_business_key_property("id")],
            "auto_stable-1",
        )
        self.assertEqual(
            gateway.relation_type["mapping_rules"][0]["target_property"]["name"],
            media_business_key_property("id"),
        )
        self.assertNotEqual(
            gateway.relation_type["mapping_rules"][0]["target_property"]["name"],
            "id",
        )
        self.assertEqual(
            document["business_instance_key"],
            {"id": "auto_stable-1"},
        )

    def test_object_type_creation_accepts_list_response(self) -> None:
        gateway = FakeGateway(object_type_create_returns_list=True)
        mount = _mount(media_type="image/png", file_name="现场截图.png")

        result = sync_media_evidence(mount, {}, client=gateway)  # type: ignore[arg-type]

        self.assertEqual(result.status, "synced")
        self.assertEqual(gateway.object_type["id"], "media_evidence")
        self.assertIn("media_mount_mount123", gateway.documents)

    def test_identity_schemes_use_separate_relation_types(self) -> None:
        self.assertNotEqual(
            media_relation_type_id("device", ("device_code",)),
            media_relation_type_id("device", ("id",)),
        )

    def test_business_key_does_not_shadow_media_display_fields(self) -> None:
        gateway = FakeGateway()
        mount = _mount(media_type="image/png", file_name="现场截图.png")
        mount.target_instance_key = {"title": "业务标题"}

        result = sync_media_evidence(mount, {}, client=gateway)  # type: ignore[arg-type]

        self.assertEqual(result.status, "synced")
        document = gateway.documents["media_mount_mount123"]
        self.assertEqual(document["title"], "现场截图.png")
        self.assertEqual(
            document[media_business_key_property("title")],
            "业务标题",
        )


if __name__ == "__main__":
    unittest.main()
