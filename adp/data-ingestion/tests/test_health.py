# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

import asyncio
import inspect
import unittest

from app.main import health


class HealthEndpointTest(unittest.TestCase):
    def test_health_bypasses_the_shared_sync_worker_pool(self) -> None:
        self.assertTrue(inspect.iscoroutinefunction(health))
        response = asyncio.run(health())
        self.assertEqual(response["status"], "ok")
        self.assertEqual(response["service"], "ingestion-api")
