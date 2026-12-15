# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import threading
from threading import BoundedSemaphore, Lock
import time
import unittest
from unittest.mock import patch

from app import task_executors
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


class TaskExecutorConcurrencyTest(unittest.TestCase):
    def test_db_work_slot_bounds_concurrent_heavy_tasks(self) -> None:
        active = 0
        peak = 0
        guard = Lock()

        def run(_: int) -> None:
            nonlocal active, peak
            with task_executors.db_work_slot():
                with guard:
                    active += 1
                    peak = max(peak, active)
                time.sleep(0.05)
                with guard:
                    active -= 1

        with patch.object(
            task_executors,
            "_DB_WORK_SLOTS",
            BoundedSemaphore(2),
        ):
            with ThreadPoolExecutor(max_workers=6) as executor:
                list(executor.map(run, range(6)))

        self.assertEqual(peak, 2)

    def test_db_work_slot_is_reentrant_within_one_thread(self) -> None:
        def run() -> str:
            with task_executors.db_work_slot():
                with task_executors.db_work_slot():
                    return "ok"

        with patch.object(
            task_executors,
            "_DB_WORK_SLOTS",
            BoundedSemaphore(1),
        ):
            with ThreadPoolExecutor(max_workers=1) as executor:
                self.assertEqual(executor.submit(run).result(timeout=2), "ok")


if __name__ == "__main__":
    unittest.main()
