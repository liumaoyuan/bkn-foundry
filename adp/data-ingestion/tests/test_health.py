# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

import asyncio
import inspect
import unittest

from starlette.requests import Request

from app.main import _database_unavailable_response, health


class HealthEndpointTest(unittest.TestCase):
    def test_health_bypasses_the_shared_sync_worker_pool(self) -> None:
        self.assertTrue(inspect.iscoroutinefunction(health))
        response = asyncio.run(health())
        self.assertEqual(response["status"], "ok")
        self.assertEqual(response["service"], "ingestion-api")

    def test_database_overload_returns_a_retryable_503_contract(self) -> None:
        request = Request(
            {
                "type": "http",
                "method": "GET",
                "path": "/api/reports",
                "headers": [(b"x-trace-id", b"trace-db-busy")],
                "query_string": b"",
                "scheme": "http",
                "server": ("testserver", 80),
                "client": ("testclient", 50000),
            }
        )
        response = asyncio.run(
            _database_unavailable_response(request, RuntimeError("pool exhausted"))
        )
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.headers["x-trace-id"], "trace-db-busy")
        self.assertIn(b'"error_code":"DATABASE_UNAVAILABLE"', response.body)
