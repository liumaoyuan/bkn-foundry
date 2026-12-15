# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import asyncio
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from functools import partial
from threading import BoundedSemaphore, local
from typing import Any, Callable, TypeVar

from .config import (
    DB_WORK_CONCURRENCY,
    INGESTION_PIPELINE_WORKERS,
    INGESTION_UPLOAD_WORKERS,
    REPORT_EXTRACTION_TASK_WORKERS,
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
_DB_WORK_STATE = local()


@contextmanager
def db_work_slot():
    """Bound simultaneous DB-heavy ingestion/extraction jobs."""
    depth = int(getattr(_DB_WORK_STATE, "depth", 0) or 0)
    if depth > 0:
        _DB_WORK_STATE.depth = depth + 1
        try:
            yield
        finally:
            _DB_WORK_STATE.depth = depth
        return
    _DB_WORK_SLOTS.acquire()
    _DB_WORK_STATE.depth = 1
    try:
        yield
    finally:
        _DB_WORK_STATE.depth = 0
        _DB_WORK_SLOTS.release()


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
    future = executor.submit(function, *args, **kwargs)
    future.add_done_callback(partial(_log_future_error, label))
    return future


async def run_upload_parse(function: Callable[..., T], *args: Any, **kwargs: Any) -> T:
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(
        _upload_executor,
        partial(function, *args, **kwargs),
    )


async def run_report_task(function: Callable[..., T], *args: Any, **kwargs: Any) -> T:
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(
        _report_executor,
        partial(function, *args, **kwargs),
    )


def submit_pipeline_task(
    function: Callable[..., T],
    *args: Any,
    **kwargs: Any,
) -> Future[T]:
    return _submit(
        _pipeline_executor,
        "ingestion-pipeline",
        function,
        *args,
        **kwargs,
    )


def submit_report_extraction(
    function: Callable[..., T],
    *args: Any,
    **kwargs: Any,
) -> Future[T]:
    return _submit(
        _report_executor,
        "report-extraction",
        function,
        *args,
        **kwargs,
    )
