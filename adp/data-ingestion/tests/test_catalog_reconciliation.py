# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import json
import unittest

import httpx

from app.catalog_sync import sync_space_catalog
from app.main import internal_tables
from app.models import DataSpace, SPACE_TABLE_NAMES
from app.report_graph.models import REPORT_GRAPH_TABLE_NAMES
from app.secret_store import encrypt_secret


class CatalogReconciliationTest(unittest.IsolatedAsyncioTestCase):
    def test_internal_table_contract_comes_from_backend_model(self) -> None:
        names = internal_tables()["tables"]
        self.assertEqual(names, sorted(SPACE_TABLE_NAMES))
        self.assertIn("datasets", names)
        self.assertIn("auto_scan_runs", names)
        self.assertIn("auto_scan_events", names)
        self.assertTrue(REPORT_GRAPH_TABLE_NAMES)
        self.assertTrue(REPORT_GRAPH_TABLE_NAMES.issubset(names))

    async def test_sync_refreshes_scope_and_disables_internal_and_stale_resources(
        self,
    ) -> None:
        requests: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            path = request.url.path
            if path.endswith("/catalogs") and request.method == "GET":
                return httpx.Response(
                    200,
                    json={"entries": [{"id": "catalog-bkn", "connector_type": "mysql"}]},
                )
            if path.endswith("/catalogs/catalog-bkn") and request.method == "GET":
                return httpx.Response(
                    200,
                    json={
                        "entries": [
                            {
                                "id": "catalog-bkn",
                                "name": "bkn",
                                "description": "managed",
                                "enabled": True,
                                "tags": ["managed"],
                                "connector_type": "mysql",
                                "update_time": 9,
                                "connector_config": {
                                    "database": "bkn",
                                    "host": "db.example.com",
                                    "port": 3306,
                                },
                            }
                        ]
                    },
                )
            if path.endswith("/catalogs/catalog-bkn") and request.method == "PUT":
                return httpx.Response(204)
            if path.endswith("/catalogs/catalog-bkn/discover"):
                return httpx.Response(200, json={"id": "task-1"})
            if path.endswith("/discover-tasks/task-1"):
                return httpx.Response(200, json={"entries": [{"status": "completed"}]})
            if path.endswith("/resources") and request.method == "GET":
                return httpx.Response(
                    200,
                    json={
                        "entries": [
                            {"id": "internal-1", "name": "datasets"},
                            {
                                "id": "internal-2",
                                "name": "report_graph_report",
                            },
                            {"id": "stale-1", "name": "customers", "status": "stale"},
                            {"id": "user-1", "name": "orders", "status": "active"},
                        ]
                    },
                )
            if path.endswith("/resources/internal-1/disable"):
                return httpx.Response(204)
            if path.endswith("/resources/internal-2/disable"):
                return httpx.Response(204)
            if path.endswith("/resources/stale-1/disable"):
                return httpx.Response(204)
            return httpx.Response(404)

        space = DataSpace(
            id="space-1",
            name="Default",
            slug="default",
            database_url_encrypted=encrypt_secret(
                "mysql+pymysql://reader:secret@db.example.com:3306/bkn"
            ),
            database_label="mysql://db.example.com:3306/bkn",
        )
        result = await sync_space_catalog(
            space,
            access_token="token",
            gateway_url="http://gateway.test",
            transport=httpx.MockTransport(handler),
        )

        update = next(
            request
            for request in requests
            if request.method == "PUT"
            and request.url.path.endswith("/catalogs/catalog-bkn")
        )
        update_body = json.loads(update.content)
        self.assertEqual(update_body["connector_config"]["databases"], ["bkn"])
        self.assertEqual(update_body["expected_update_time"], 9)
        self.assertTrue(result["discovery_completed"])
        self.assertEqual(result["disabled_internal"], 2)
        self.assertEqual(result["disabled_stale"], 1)
        disabled_paths = {
            request.url.path
            for request in requests
            if request.url.path.endswith("/disable")
        }
        self.assertEqual(
            disabled_paths,
            {
                "/api/vega-backend/v1/resources/internal-1/disable",
                "/api/vega-backend/v1/resources/internal-2/disable",
                "/api/vega-backend/v1/resources/stale-1/disable",
            },
        )
        self.assertTrue(
            {"datasets", "ingestion_runs", "agent_sessions"}
            <= SPACE_TABLE_NAMES
        )

    async def test_incomplete_discovery_does_not_disable_stale_resources(
        self,
    ) -> None:
        requests: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            path = request.url.path
            if path.endswith("/catalogs") and request.method == "GET":
                return httpx.Response(
                    200,
                    json={
                        "entries": [
                            {
                                "id": "catalog-bkn",
                                "connector_type": "mysql",
                            }
                        ]
                    },
                )
            if path.endswith("/catalogs/catalog-bkn") and request.method == "GET":
                return httpx.Response(
                    200,
                    json={
                        "entries": [
                            {
                                "id": "catalog-bkn",
                                "name": "bkn",
                                "enabled": True,
                                "update_time": 9,
                                "connector_type": "mysql",
                                "connector_config": {
                                    "database": "bkn",
                                    "host": "db.example.com",
                                    "port": 3306,
                                },
                            }
                        ]
                    },
                )
            if path.endswith("/catalogs/catalog-bkn") and request.method == "PUT":
                return httpx.Response(204)
            if path.endswith("/catalogs/catalog-bkn/discover"):
                return httpx.Response(200, json={"id": "task-failed"})
            if path.endswith("/discover-tasks/task-failed"):
                return httpx.Response(200, json={"entries": [{"status": "failed"}]})
            if path.endswith("/resources") and request.method == "GET":
                return httpx.Response(
                    200,
                    json={
                        "entries": [
                            {"id": "internal-1", "name": "datasets"},
                            {"id": "stale-1", "name": "orders", "status": "stale"},
                        ]
                    },
                )
            if path.endswith("/disable"):
                return httpx.Response(204)
            return httpx.Response(404)

        space = DataSpace(
            id="space-1",
            name="Default",
            slug="default",
            database_url_encrypted=encrypt_secret(
                "mysql+pymysql://reader:secret@db.example.com:3306/bkn"
            ),
            database_label="mysql://db.example.com:3306/bkn",
        )
        result = await sync_space_catalog(
            space,
            access_token="token",
            gateway_url="http://gateway.test",
            transport=httpx.MockTransport(handler),
        )

        self.assertTrue(result["discovery_started"])
        self.assertFalse(result["discovery_completed"])
        self.assertEqual(result["disabled_internal"], 1)
        self.assertEqual(result["disabled_stale"], 0)
        disabled_paths = {
            request.url.path
            for request in requests
            if request.url.path.endswith("/disable")
        }
        self.assertEqual(
            disabled_paths,
            {
                "/api/vega-backend/v1/resources/internal-1/disable",
            },
        )


if __name__ == "__main__":
    unittest.main()
