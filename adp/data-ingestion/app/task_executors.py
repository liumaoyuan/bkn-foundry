# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import asyncio
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import partial
import heapq
from itertools import count
from threading import BoundedSemaphore, Lock, Timer, local
import time
from typing import Any, Callable, Iterator, TypeVar
from uuid import uuid4

from .config import (
    DB_WORK_CONCURRENCY,
    DB_WRITE_CONCURRENCY,
    INGESTION_TASK_MAX_PENDING,
    INGESTION_TASK_MAX_PENDING_PER_DATASET,
    INGESTION_PIPELINE_WORKERS,
    INGESTION_TOTAL_CONCURRENCY,
    INGESTION_UPLOAD_WORKERS,
    LLM_CALL_CONCURRENCY,
    OCR_CONCURRENCY,
    REPORT_EXTRACTION_TASK_WORKERS,
    REPORT_GRAPH_PREPARE_CONCURRENCY,
    REPORT_TASK_MAX_PENDING,
    REPORT_TASK_MAX_PENDING_PER_GRAPH,
)
from .runtime_metrics import (
    add_gauge,
    gauge_metric,
    increment,
    mark_pressure,
    metrics_snapshot,
    observe_ms,
    pressure_active,
    set_gauge,
    timed_metric,
)


T = TypeVar("T")

_upload_executor = ThreadPoolExecutor(
    max_workers=INGESTION_UPLOAD_WORKERS,
    thread_name_prefix="ingestion-upload",
)
_pipeline_executor = ThreadPoolExecutor(
    max_workers=INGESTION_PIPELINE_WORKERS,
    thread_name_prefix="ingestion-pipeline",
)
_report_executor = ThreadPoolExecutor(
    max_workers=REPORT_EXTRACTION_TASK_WORKERS,
    thread_name_prefix="report-extraction",
)
_DB_WORK_SLOTS = BoundedSemaphore(DB_WORK_CONCURRENCY)
_DB_WRITE_SLOTS = BoundedSemaphore(DB_WRITE_CONCURRENCY)
_LLM_CALL_SLOTS = BoundedSemaphore(LLM_CALL_CONCURRENCY)
_OCR_SLOTS = BoundedSemaphore(OCR_CONCURRENCY)
_INGESTION_TOTAL_SLOTS = BoundedSemaphore(INGESTION_TOTAL_CONCURRENCY)
_DB_WORK_STATE = local()
_DB_WRITE_STATE = local()
_LLM_CALL_STATE = local()
_OCR_STATE = local()
_INGESTION_TOTAL_STATE = local()
_DATASET_WRITE_LOCKS: dict[str, Lock] = {}
_DATASET_WRITE_LOCKS_GUARD = Lock()


class QueueCapacityError(RuntimeError):
    """Raised when a keyed background queue exceeds its configured limit."""


class _BoundedSlot:
    """Reentrant, metrics-aware semaphore wrapper."""

    def __init__(
        self,
        *,
        name: str,
        semaphore: BoundedSemaphore,
        thread_state: local,
        gauge_name: str,
    ) -> None:
        self.name = name
        self.semaphore = semaphore
        self.thread_state = thread_state
        self.gauge_name = gauge_name

    @contextmanager
    def slot(self) -> Iterator[None]:
        depth = int(getattr(self.thread_state, "depth", 0) or 0)
        paused_marker = (depth // 1000) * 1000
        active_depth = depth - paused_marker
        if active_depth > 0:
            self.thread_state.depth = depth + 1
            try:
                yield
            finally:
                self.thread_state.depth = depth
            return
        started = time.perf_counter()
        self.semaphore.acquire()
        waited_ms = (time.perf_counter() - started) * 1000
        observe_ms(f"{self.name}_wait_ms", waited_ms)
        increment(f"{self.name}_acquired")
        add_gauge(self.gauge_name, 1)
        if waited_ms >= 1000:
            mark_pressure(f"{self.name}_wait")
        self.thread_state.depth = paused_marker + 1
        started_run = time.perf_counter()
        try:
            yield
        finally:
            observe_ms(f"{self.name}_duration_ms", (time.perf_counter() - started_run) * 1000)
            add_gauge(self.gauge_name, -1)
            self.thread_state.depth = paused_marker
            self.semaphore.release()

    def pause(self) -> bool:
        depth = int(getattr(self.thread_state, "depth", 0) or 0)
        active_depth = depth % 1000
        if active_depth <= 0:
            return False
        self.thread_state.depth = depth - active_depth + 1000
        add_gauge(self.gauge_name, -1)
        increment(f"{self.name}_paused")
        self.semaphore.release()
        return True

    def resume(self) -> None:
        depth = int(getattr(self.thread_state, "depth", 0) or 0)
        if depth < 1000:
            return
        self.semaphore.acquire()
        add_gauge(self.gauge_name, 1)
        self.thread_state.depth = depth - 1000


_DB_WORK_SLOT = _BoundedSlot(
    name="db_work_slot",
    semaphore=_DB_WORK_SLOTS,
    thread_state=_DB_WORK_STATE,
    gauge_name="db_work_active",
)
_DB_WRITE_SLOT = _BoundedSlot(
    name="db_write_slot",
    semaphore=_DB_WRITE_SLOTS,
    thread_state=_DB_WRITE_STATE,
    gauge_name="db_write_active",
)
_LLM_CALL_SLOT = _BoundedSlot(
    name="llm_call_slot",
    semaphore=_LLM_CALL_SLOTS,
    thread_state=_LLM_CALL_STATE,
    gauge_name="llm_calls_active",
)
_OCR_SLOT = _BoundedSlot(
    name="ocr_slot",
    semaphore=_OCR_SLOTS,
    thread_state=_OCR_STATE,
    gauge_name="ocr_active",
)
_INGESTION_TOTAL_SLOT = _BoundedSlot(
    name="ingestion_total_slot",
    semaphore=_INGESTION_TOTAL_SLOTS,
    thread_state=_INGESTION_TOTAL_STATE,
    gauge_name="ingestion_total_active",
)


@contextmanager
def db_work_slot() -> Iterator[None]:
    """Bound simultaneous DB-heavy ingestion/extraction jobs."""
    _DB_WORK_SLOT.semaphore = _DB_WORK_SLOTS
    with _DB_WORK_SLOT.slot():
        yield


@contextmanager
def db_write_slot() -> Iterator[None]:
    """Bound actual database write/commit phases."""
    _DB_WRITE_SLOT.semaphore = _DB_WRITE_SLOTS
    with _DB_WRITE_SLOT.slot():
        yield


@contextmanager
def llm_call_slot() -> Iterator[None]:
    """Bound external model calls without holding a DB work slot."""
    _LLM_CALL_SLOT.semaphore = _LLM_CALL_SLOTS
    with _LLM_CALL_SLOT.slot():
        yield


@contextmanager
def ocr_call_slot() -> Iterator[None]:
    """Bound CPU/memory-heavy OCR work."""
    _OCR_SLOT.semaphore = _OCR_SLOTS
    with _OCR_SLOT.slot():
        yield


@contextmanager
def ingestion_total_slot() -> Iterator[None]:
    """Share one total pipeline gate across uploads, Agent batches and scans."""
    _INGESTION_TOTAL_SLOT.semaphore = _INGESTION_TOTAL_SLOTS
    with _INGESTION_TOTAL_SLOT.slot():
        yield


@contextmanager
def pause_db_slots() -> Iterator[None]:
    """Temporarily release DB work/write slots during model, OCR and parsing calls."""
    paused: list[_BoundedSlot] = []
    for slot in (_DB_WORK_SLOT, _DB_WRITE_SLOT):
        if slot.pause():
            paused.append(slot)
    try:
        yield
    finally:
        for slot in reversed(paused):
            slot.resume()


@contextmanager
def dataset_write_guard(dataset_id: str) -> Iterator[None]:
    """Serialize only the persistence stage for one dataset.

    Parsing, OCR and row extraction happen before this guard, so multiple
    uploads for one dataset can prepare in parallel while writes remain safe.
    """
    key = (dataset_id or "default").strip() or "default"
    with _DATASET_WRITE_LOCKS_GUARD:
        lock = _DATASET_WRITE_LOCKS.setdefault(key, Lock())
    started = time.perf_counter()
    lock.acquire()
    wait_ms = (time.perf_counter() - started) * 1000
    observe_ms("ingestion_dataset_lock_wait_ms", wait_ms)
    increment("ingestion_dataset_lock_acquired")
    if wait_ms >= 1000:
        mark_pressure("ingestion_dataset_lock_wait")
    try:
        with timed_metric("ingestion_dataset_write_ms"):
            yield
    finally:
        lock.release()


@dataclass(order=True)
class _QueuedTask:
    priority: int
    sequence: int
    submitted_at: float = field(compare=False)
    function: Callable[..., Any] = field(compare=False)
    args: tuple[Any, ...] = field(compare=False)
    kwargs: dict[str, Any] = field(compare=False)
    future: Future[Any] = field(compare=False)


class KeyedFairScheduler:
    """Round-robin scheduler with one running task per key.

    A key is normally ``space:graph`` for report extraction. Waiting work does
    not occupy a worker thread, and one busy graph cannot consume every worker.
    """

    def __init__(
        self,
        *,
        name: str,
        executor: ThreadPoolExecutor,
        max_workers: int,
        max_pending: int,
        max_pending_per_key: int,
        max_running_per_key: int = 1,
        key_label: str = "图谱",
    ) -> None:
        self.name = name
        self.executor = executor
        self.max_workers = max(1, max_workers)
        self.max_pending = max(1, max_pending)
        self.max_pending_per_key = max(1, max_pending_per_key)
        self.max_running_per_key = max(1, max_running_per_key)
        self.key_label = key_label
        self._lock = Lock()
        self._sequence = count(1)
        self._queues: dict[str, list[_QueuedTask]] = {}
        self._key_order: deque[str] = deque()
        self._ordered_keys: set[str] = set()
        self._running_by_key: dict[str, int] = {}
        self._running = 0
        self._pending = 0
        self._duration_ewma_ms = 0.0
        self._pressure_retry_scheduled = False
        set_gauge(f"{self.name}_running", 0)
        set_gauge(f"{self.name}_pending", 0)

    def submit(
        self,
        function: Callable[..., T],
        *args: Any,
        task_key: str = "",
        priority: int = 0,
        **kwargs: Any,
    ) -> Future[T]:
        key = (task_key or f"adhoc:{uuid4().hex}").strip()
        future: Future[T] = Future()
        item = _QueuedTask(
            priority=max(0, int(priority)),
            sequence=next(self._sequence),
            submitted_at=time.perf_counter(),
            function=function,
            args=args,
            kwargs=kwargs,
            future=future,
        )
        with self._lock:
            key_queue = self._queues.get(key)
            if self._pending >= self.max_pending:
                raise QueueCapacityError(f"后台队列已满（全局上限 {self.max_pending}）")
            if key_queue is not None and len(key_queue) >= self.max_pending_per_key:
                raise QueueCapacityError(
                    f"该{self.key_label}排队任务过多（上限 {self.max_pending_per_key}）"
                )
            if key_queue is None:
                key_queue = []
                self._queues[key] = key_queue
            heapq.heappush(key_queue, item)
            self._enqueue_key_locked(key)
            self._pending += 1
            set_gauge(f"{self.name}_pending", self._pending)
            increment(f"{self.name}_submitted")
            self._dispatch_locked()
        return future

    def _enqueue_key_locked(self, key: str) -> None:
        if key not in self._ordered_keys and self._queues.get(key):
            self._key_order.append(key)
            self._ordered_keys.add(key)

    def _pop_key_locked(self) -> str:
        key = self._key_order.popleft()
        self._ordered_keys.discard(key)
        return key

    def _dispatch_locked(self) -> None:
        checked = 0
        blocked_by_pressure = False
        while (
            self._running < self.max_workers
            and self._key_order
            and checked < len(self._key_order)
        ):
            key = self._key_order[0]
            key_queue = self._queues.get(key)
            if not key_queue:
                self._pop_key_locked()
                self._queues.pop(key, None)
                continue
            if self._running_by_key.get(key, 0) >= self.max_running_per_key:
                self._key_order.rotate(-1)
                checked += 1
                continue
            item = key_queue[0]
            if item.future.cancelled():
                heapq.heappop(key_queue)
                self._pending = max(0, self._pending - 1)
                self._pop_key_locked()
                if key_queue:
                    self._enqueue_key_locked(key)
                else:
                    self._queues.pop(key, None)
                set_gauge(f"{self.name}_pending", self._pending)
                increment(f"{self.name}_cancelled")
                continue
            if pressure_active() and item.priority >= 10:
                blocked_by_pressure = True
                self._key_order.rotate(-1)
                checked += 1
                continue

            heapq.heappop(key_queue)
            self._pending = max(0, self._pending - 1)
            self._pop_key_locked()
            if key_queue:
                self._enqueue_key_locked(key)
            else:
                self._queues.pop(key, None)
            self._running_by_key[key] = self._running_by_key.get(key, 0) + 1
            self._running += 1
            set_gauge(f"{self.name}_pending", self._pending)
            set_gauge(f"{self.name}_running", self._running)
            checked = 0
            self.executor.submit(self._run_item, key, item)
        if blocked_by_pressure and not self._pressure_retry_scheduled:
            self._pressure_retry_scheduled = True
            timer = Timer(1.0, self._retry_after_pressure)
            timer.daemon = True
            timer.start()

    def _retry_after_pressure(self) -> None:
        with self._lock:
            self._pressure_retry_scheduled = False
            self._dispatch_locked()

    def _run_item(self, key: str, item: _QueuedTask) -> None:
        if item.future.cancelled():
            increment(f"{self.name}_cancelled")
            with self._lock:
                remaining_for_key = self._running_by_key.get(key, 1) - 1
                if remaining_for_key > 0:
                    self._running_by_key[key] = remaining_for_key
                else:
                    self._running_by_key.pop(key, None)
                self._running = max(0, self._running - 1)
                set_gauge(f"{self.name}_running", self._running)
                self._enqueue_key_locked(key)
                self._dispatch_locked()
            return
        waited_ms = (time.perf_counter() - item.submitted_at) * 1000
        observe_ms(f"{self.name}_wait_ms", waited_ms)
        increment(f"{self.name}_started")
        started = time.perf_counter()
        try:
            with gauge_metric(f"{self.name}_active"):
                result = item.function(*item.args, **item.kwargs)
        except BaseException as error:
            increment(f"{self.name}_failed")
            item.future.set_exception(error)
        else:
            increment(f"{self.name}_completed")
            item.future.set_result(result)
        finally:
            duration_ms = (time.perf_counter() - started) * 1000
            observe_ms(f"{self.name}_duration_ms", duration_ms)
            with self._lock:
                self._duration_ewma_ms = (
                    duration_ms
                    if self._duration_ewma_ms <= 0
                    else self._duration_ewma_ms * 0.8 + duration_ms * 0.2
                )
                remaining_for_key = self._running_by_key.get(key, 1) - 1
                if remaining_for_key > 0:
                    self._running_by_key[key] = remaining_for_key
                else:
                    self._running_by_key.pop(key, None)
                self._running = max(0, self._running - 1)
                set_gauge(f"{self.name}_running", self._running)
                self._enqueue_key_locked(key)
                self._dispatch_locked()

    def dispatch_backlog(self) -> None:
        with self._lock:
            self._dispatch_locked()

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "running": self._running,
                "pending": self._pending,
                "keys_waiting": len(self._queues),
                "running_by_key": dict(self._running_by_key),
                "pending_by_key": {
                    key: len(queue)
                    for key, queue in self._queues.items()
                    if queue
                },
                "max_workers": self.max_workers,
                "max_pending": self.max_pending,
                "max_pending_per_key": self.max_pending_per_key,
                "max_running_per_key": self.max_running_per_key,
                "average_duration_ms": round(self._duration_ewma_ms, 3),
                "estimated_wait_seconds": round(
                    (self._pending / max(1, self.max_workers))
                    * (self._duration_ewma_ms / 1000),
                    3,
                ),
            }

    def clear(self) -> None:
        """Cancel queued work; used by unit tests."""
        with self._lock:
            for queue in self._queues.values():
                for item in queue:
                    if not item.future.done():
                        item.future.cancel()
            self._queues.clear()
            self._key_order.clear()
            self._ordered_keys.clear()
            self._pending = 0
            set_gauge(f"{self.name}_pending", 0)


_REPORT_SCHEDULER = KeyedFairScheduler(
    name="report_scheduler",
    executor=_report_executor,
    max_workers=REPORT_EXTRACTION_TASK_WORKERS,
    max_pending=REPORT_TASK_MAX_PENDING,
    max_pending_per_key=REPORT_TASK_MAX_PENDING_PER_GRAPH,
    max_running_per_key=REPORT_GRAPH_PREPARE_CONCURRENCY,
    key_label="图谱",
)

_PIPELINE_SCHEDULER = KeyedFairScheduler(
    name="ingestion_scheduler",
    executor=_pipeline_executor,
    max_workers=INGESTION_PIPELINE_WORKERS,
    max_pending=INGESTION_TASK_MAX_PENDING,
    max_pending_per_key=INGESTION_TASK_MAX_PENDING_PER_DATASET,
    max_running_per_key=2,
    key_label="数据集",
)


def _log_future_error(label: str, future: Future[Any]) -> None:
    try:
        future.result()
    except Exception:
        import logging

        logging.getLogger(__name__).exception("%s task failed", label)


def _submit(
    executor: ThreadPoolExecutor,
    label: str,
    function: Callable[..., T],
    *args: Any,
    **kwargs: Any,
) -> Future[T]:
    increment(f"{label}_submitted")
    future = executor.submit(function, *args, **kwargs)
    future.add_done_callback(partial(_log_future_error, label))
    return future


async def run_upload_parse(function: Callable[..., T], *args: Any, **kwargs: Any) -> T:
    loop = asyncio.get_running_loop()
    with timed_metric("upload_parse_call_ms"):
        return await loop.run_in_executor(
            _upload_executor,
            partial(function, *args, **kwargs),
        )


async def run_report_task(
    function: Callable[..., T],
    *args: Any,
    task_key: str = "",
    priority: int = 0,
    **kwargs: Any,
) -> T:
    future = _REPORT_SCHEDULER.submit(
        function,
        *args,
        task_key=task_key,
        priority=priority,
        **kwargs,
    )
    return await asyncio.wrap_future(future)


def submit_pipeline_task(
    function: Callable[..., T],
    *args: Any,
    task_key: str = "",
    priority: int = 0,
    **kwargs: Any,
) -> Future[T]:
    return _PIPELINE_SCHEDULER.submit(
        function,
        *args,
        task_key=task_key,
        priority=priority,
        **kwargs,
    )


def submit_report_extraction(
    function: Callable[..., T],
    *args: Any,
    task_key: str = "",
    priority: int = 0,
    **kwargs: Any,
) -> Future[T]:
    return _REPORT_SCHEDULER.submit(
        function,
        *args,
        task_key=task_key,
        priority=priority,
        **kwargs,
    )


def dispatch_report_backlog() -> None:
    _REPORT_SCHEDULER.dispatch_backlog()


def dispatch_pipeline_backlog() -> None:
    _PIPELINE_SCHEDULER.dispatch_backlog()


def task_runtime_snapshot() -> dict[str, Any]:
    return {
        "executors": {
            "upload_workers": INGESTION_UPLOAD_WORKERS,
            "pipeline_workers": INGESTION_PIPELINE_WORKERS,
            "report_workers": REPORT_EXTRACTION_TASK_WORKERS,
            "db_work_concurrency": DB_WORK_CONCURRENCY,
            "db_write_concurrency": DB_WRITE_CONCURRENCY,
            "llm_call_concurrency": LLM_CALL_CONCURRENCY,
            "ocr_concurrency": OCR_CONCURRENCY,
            "ingestion_total_concurrency": INGESTION_TOTAL_CONCURRENCY,
        },
        "report_scheduler": _REPORT_SCHEDULER.snapshot(),
        "ingestion_scheduler": _PIPELINE_SCHEDULER.snapshot(),
        "ingestion_total": {
            "active": metrics_snapshot()["gauges"].get(
                "ingestion_total_active",
                0,
            ),
            "limit": INGESTION_TOTAL_CONCURRENCY,
        },
    }
