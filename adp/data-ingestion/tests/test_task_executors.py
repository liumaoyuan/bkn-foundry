# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import asyncio
import threading
import time
import unittest

from app.task_executors import run_upload_parse


class TaskExecutorTests(unittest.IsolatedAsyncioTestCase):
    async def test_upload_parse_runs_off_the_event_loop(self) -> None:
        worker_thread = ""
        ticks: list[str] = []

        def blocking_parse() -> str:
            nonlocal worker_thread
            worker_thread = threading.current_thread().name
            time.sleep(0.15)
            return "parsed"

        task = asyncio.create_task(run_upload_parse(blocking_parse))
        await asyncio.sleep(0.02)
        ticks.append("event-loop-responsive")

        self.assertEqual(await task, "parsed")
        self.assertEqual(ticks, ["event-loop-responsive"])
        self.assertIn("ingestion-upload", worker_thread)
