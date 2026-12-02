from __future__ import annotations

import json
import unittest

import httpx

from app.instance_mount_target import (
    verify_mount_target,
    verify_mount_targets_same_object_type,
)


class InstanceMountTargetTest(unittest.TestCase):
    def _client(self, handler) -> httpx.Client:
        return httpx.Client(
            base_url="http://gateway",
            transport=httpx.MockTransport(handler),
        )

    def _verify(
        self,
        handler,
        *,
        target_scope: str = "instance",
        target_instance_key=None,
    ):
        client = self._client(handler)
        try:
            return verify_mount_target(
                target_kn_id="kn-1",
                target_object_type_id="device",
                target_scope=target_scope,
                target_instance_key=target_instance_key
                or {"device_code": "EQ-001"},
                request_headers={"Authorization": "Bearer test"},
                client=client,
            )
        finally:
            client.close()

    def test_object_type_not_found_is_orphaned(self) -> None:
        result = self._verify(
            lambda request: httpx.Response(404, request=request)
        )
        self.assertFalse(result.exists)
        self.assertIn("对象类型", result.message)

    def test_missing_instance_is_orphaned(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/properties"):
                return httpx.Response(
                    200,
                    content=json.dumps({"datas": []}),
                    request=request,
                )
            if request.url.path.endswith("/knowledge-networks/kn-1"):
                return httpx.Response(
                    200,
                    json={"entry": {"name": "设备网络"}},
                    request=request,
                )
            return httpx.Response(
                200,
                json={
                    "entry": {
                        "name": "设备",
                        "primary_keys": ["device_code"],
                        "display_key": "device_name",
                    }
                },
                request=request,
            )

        result = self._verify(handler)
        self.assertFalse(result.exists)
        self.assertIn("实例", result.message)

    def test_existing_instance_is_active(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/properties"):
                body = json.loads(request.content)
                self.assertEqual(
                    body["_instance_identities"],
                    [{"device_code": "EQ-001"}],
                )
                self.assertEqual(body["properties"], ["device_code"])
                return httpx.Response(
                    200,
                    content=json.dumps(
                        {"datas": [{"device_code": "EQ-001"}]}
                    ),
                    request=request,
                )
            if request.url.path.endswith("/object-types/device"):
                return httpx.Response(
                    200,
                    json={
                        "entry": {
                            "name": "设备",
                            "primary_keys": ["device_code"],
                            "display_key": "device_name",
                        }
                    },
                    request=request,
                )
            return httpx.Response(
                200,
                json={"entry": {"name": "设备网络"}},
                request=request,
            )

        result = self._verify(handler)
        self.assertTrue(result.exists)
        self.assertEqual(result.object_type_name, "设备")
        self.assertEqual(result.instance_display, "device_code=EQ-001")

    def test_permission_failure_is_not_treated_as_orphaned(self) -> None:
        result = self._verify(
            lambda request: httpx.Response(403, request=request)
        )
        self.assertIsNone(result.exists)

    def test_object_type_scope_does_not_query_an_instance(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/properties"):
                self.fail("object-type scope must not query an instance")
            if request.url.path.endswith("/object-types/device"):
                return httpx.Response(
                    200,
                    json={
                        "entry": {
                            "name": "设备",
                            "primary_keys": ["device_code"],
                        }
                    },
                    request=request,
                )
            return httpx.Response(
                200,
                json={"entry": {"name": "设备网络"}},
                request=request,
            )

        result = self._verify(
            handler,
            target_scope="object_type",
            target_instance_key={},
        )
        self.assertTrue(result.exists)

    def test_incomplete_composite_primary_key_is_rejected(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/object-types/device"):
                return httpx.Response(
                    200,
                    json={
                        "entry": {
                            "name": "设备",
                            "primary_keys": ["region", "device_code"],
                        }
                    },
                    request=request,
                )
            return httpx.Response(
                200,
                json={"entry": {"name": "设备网络"}},
                request=request,
            )

        result = self._verify(handler)
        self.assertFalse(result.exists)
        self.assertIn("主键", result.message)

    def test_batch_validation_loads_object_metadata_once(self) -> None:
        calls: dict[str, int] = {}

        def handler(request: httpx.Request) -> httpx.Response:
            calls[request.url.path] = calls.get(request.url.path, 0) + 1
            if request.url.path.endswith("/properties"):
                body = json.loads(request.content)
                return httpx.Response(
                    200,
                    json={
                        "datas": [
                            {"device_code": identity["device_code"]}
                            for identity in body["_instance_identities"]
                        ]
                    },
                    request=request,
                )
            if request.url.path.endswith("/object-types/device"):
                return httpx.Response(
                    200,
                    json={
                        "entry": {
                            "name": "设备",
                            "primary_keys": ["device_code"],
                            "display_key": "device_code",
                        }
                    },
                    request=request,
                )
            return httpx.Response(
                200,
                json={"entry": {"name": "设备网络"}},
                request=request,
            )

        client = self._client(handler)
        try:
            results = verify_mount_targets_same_object_type(
                target_kn_id="kn-1",
                target_object_type_id="device",
                target_scope="instance",
                target_instance_keys={
                    "one": {"device_code": "EQ-001"},
                    "two": {"device_code": "EQ-002"},
                },
                request_headers={"Authorization": "Bearer test"},
                client=client,
            )
        finally:
            client.close()

        self.assertTrue(results["one"].exists)
        self.assertTrue(results["two"].exists)
        self.assertEqual(
            calls[
                "/api/bkn-backend/v1/knowledge-networks/kn-1/"
                "object-types/device"
            ],
            1,
        )
        self.assertEqual(
            calls["/api/bkn-backend/v1/knowledge-networks/kn-1"],
            1,
        )
        self.assertEqual(
            calls[
                "/api/ontology-query/v1/knowledge-networks/kn-1/"
                "object-types/device/properties"
            ],
            1,
        )


if __name__ == "__main__":
    unittest.main()
