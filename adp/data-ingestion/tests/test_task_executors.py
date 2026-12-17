# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import threading
from threading import BoundedSemaphore, Event, Lock
import time
import unittest
from unittest.mock import patch

from app import task_executors
from app.report_graph.sync_coordinator import GraphSyncCoordinator
from app.task_executors import KeyedFairScheduler, QueueCapacityError, run_upload_parse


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


class KeyedFairSchedulerTests(unittest.TestCase):
    def _scheduler(
        self,
        executor: ThreadPoolExecutor,
        *,
        max_workers: int = 2,
        max_pending: int = 10,
        max_pending_per_key: int = 5,
        max_running_per_key: int = 1,
    ) -> KeyedFairScheduler:
        return KeyedFairScheduler(
            name=f"test_scheduler_{time.time_ns()}",
            executor=executor,
            max_workers=max_workers,
            max_pending=max_pending,
            max_pending_per_key=max_pending_per_key,
            max_running_per_key=max_running_per_key,
            key_label="测试键",
        )

    def test_waiting_key_does_not_block_another_key(self) -> None:
        gate = Event()
        first_started = Event()

        def work(label: str, blocked: bool = False) -> str:
            if blocked:
                first_started.set()
                gate.wait(timeout=3)
            return label

        with ThreadPoolExecutor(max_workers=2) as executor:
            scheduler = self._scheduler(executor)
            first = scheduler.submit(work, "a-1", True, task_key="a")
            self.assertTrue(first_started.wait(timeout=2))
            second = scheduler.submit(work, "b-1", task_key="b")
            self.assertEqual(second.result(timeout=1), "b-1")
            self.assertFalse(first.done())
            gate.set()
            self.assertEqual(first.result(timeout=2), "a-1")

    def test_same_key_runs_by_priority_then_fifo(self) -> None:
        gate = Event()
        started = Event()
        order: list[str] = []
        order_lock = Lock()

        def work(label: str, blocked: bool = False) -> str:
            if blocked:
                started.set()
                gate.wait(timeout=3)
            with order_lock:
                order.append(label)
            return label

        with ThreadPoolExecutor(max_workers=1) as executor:
            scheduler = self._scheduler(executor, max_workers=1)
            blocker = scheduler.submit(work, "blocker", True, task_key="g")
            self.assertTrue(started.wait(timeout=2))
            low = scheduler.submit(work, "low", priority=10, task_key="g")
            high = scheduler.submit(work, "high", priority=0, task_key="g")
            gate.set()
            self.assertEqual(blocker.result(timeout=2), "blocker")
            self.assertEqual(high.result(timeout=2), "high")
            self.assertEqual(low.result(timeout=2), "low")
            self.assertEqual(order, ["blocker", "high", "low"])

    def test_queue_limits_reject_overflow_explicitly(self) -> None:
        gate = Event()
        started = Event()

        def work(block: bool = False) -> str:
            if block:
                started.set()
                gate.wait(timeout=3)
            return "ok"

        with ThreadPoolExecutor(max_workers=1) as executor:
            scheduler = self._scheduler(
                executor,
                max_workers=1,
                max_pending=2,
                max_pending_per_key=1,
            )
            blocker = scheduler.submit(work, True, task_key="blocker")
            self.assertTrue(started.wait(timeout=2))
            first = scheduler.submit(work, task_key="same")
            with self.assertRaises(QueueCapacityError):
                scheduler.submit(work, task_key="same")
            other = scheduler.submit(work, task_key="other")
            with self.assertRaises(QueueCapacityError):
                scheduler.submit(work, task_key="third")
            gate.set()
            self.assertEqual(blocker.result(timeout=2), "ok")
            self.assertEqual(first.result(timeout=2), "ok")
            self.assertEqual(other.result(timeout=2), "ok")

    def test_pressure_defers_low_priority_tasks_until_release(self) -> None:
        with ThreadPoolExecutor(max_workers=1) as executor:
            scheduler = self._scheduler(executor, max_workers=1)
            with patch.object(task_executors, "pressure_active", return_value=True):
                future = scheduler.submit(lambda: "late", priority=20, task_key="auto")
                self.assertFalse(future.done())
                self.assertEqual(scheduler.snapshot()["pending"], 1)
            scheduler.dispatch_backlog()
            self.assertEqual(future.result(timeout=2), "late")

    def test_cancelled_queued_task_is_never_executed(self) -> None:
        gate = Event()
        started = Event()
        queued_ran = Event()

        def work(label: str, blocked: bool = False) -> str:
            if blocked:
                started.set()
                gate.wait(timeout=3)
            if label == "queued":
                queued_ran.set()
            return label

        with ThreadPoolExecutor(max_workers=1) as executor:
            scheduler = self._scheduler(executor, max_workers=1)
            blocker = scheduler.submit(work, "blocker", True, task_key="blocker")
            self.assertTrue(started.wait(timeout=2))
            queued = scheduler.submit(work, "queued", task_key="same")
            self.assertTrue(queued.cancel())
            gate.set()
            self.assertEqual(blocker.result(timeout=2), "blocker")
            deadline = time.monotonic() + 2
            while scheduler.snapshot()["pending"] and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertFalse(queued_ran.is_set())


class GraphSyncCoordinatorTests(unittest.TestCase):
    def test_coalesces_multiple_runs_and_retries_failed_sync(self) -> None:
        calls: list[tuple[str, str, str, tuple[str, ...]]] = []
        failed_once = False

        def callback(
            space_id: str,
            graph_id: str,
            token: str,
            run_ids: tuple[str, ...],
        ) -> None:
            nonlocal failed_once
            calls.append((space_id, graph_id, token, run_ids))
            if not failed_once:
                failed_once = True
                raise RuntimeError("temporary projection failure")

        coordinator = GraphSyncCoordinator(delay_seconds=60)
        for run_id in ("r1", "r2", "r3"):
            coordinator.schedule(
                space_id="s1",
                graph_id="g1",
                access_token="token",
                run_id=run_id,
                callback=callback,
            )
        self.assertEqual(coordinator.snapshot()["pending_runs"], 3)
        coordinator.flush_all()
        self.assertEqual(calls[0][3], ("r1", "r2", "r3"))
        coordinator.flush_all()
        self.assertEqual(len(calls), 2)


if __name__ == "__main__":
    unittest.main()
