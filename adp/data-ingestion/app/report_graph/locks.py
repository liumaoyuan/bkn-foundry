# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
import threading
import time
from typing import Iterator

from sqlalchemy import text
from sqlalchemy.orm import Session

from ..runtime_metrics import (
    add_gauge,
    increment,
    mark_pressure,
    observe_ms,
)


_LOCAL_LOCKS: dict[str, threading.Lock] = {}
_LOCAL_LOCKS_GUARD = threading.Lock()
_ACTIVE_LEASES = threading.local()


@dataclass
class _Lease:
    owner_key: str
    lock_key: str
    release_callback: object


def _lease_stack() -> list[_Lease]:
    stack = getattr(_ACTIVE_LEASES, "stack", None)
    if stack is None:
        stack = []
        _ACTIVE_LEASES.stack = stack
    return stack


def _lock_key(space_id: str, graph_id: str) -> str:
    return f"{space_id}:{graph_id or 'default'}"


def acquire_graph_write_lock(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    owner_key: str,
) -> None:
    """Acquire the graph single-writer lock for alignment and persistence only.

    The lease is held until :func:`release_graph_write_lock` is called from the
    same worker thread. Parsing, OCR and model extraction intentionally happen
    before this call and therefore do not hold the graph lock.
    """
    key = _lock_key(space_id, graph_id)
    stack = _lease_stack()
    if any(item.lock_key == key for item in stack):
        # Re-entrant calls on the same worker thread reuse the existing
        # database/advisory lock. The no-op lease keeps nested owner keys
        # balanced without opening another MySQL connection or risking a
        # self-deadlock on GET_LOCK.
        stack.append(
            _Lease(
                owner_key=owner_key,
                lock_key=key,
                release_callback=None,
            )
        )
        return
    started = time.perf_counter()
    engine = db.get_bind()
    if engine.dialect.name in {"mysql", "mariadb"}:
        connection = engine.connect()
        lock_name = "report-graph-extract:" + sha256(key.encode("utf-8")).hexdigest()[:40]
        try:
            acquired = connection.execute(
                text("SELECT GET_LOCK(:name, 600)"),
                {"name": lock_name},
            ).scalar_one()
            if acquired != 1:
                raise RuntimeError("等待同图谱抽取任务锁超时")
            lease = _Lease(
                owner_key=owner_key,
                lock_key=key,
                release_callback=lambda: _release_mysql(connection, lock_name),
            )
            stack.append(lease)
        except BaseException:
            connection.close()
            raise
    else:
        with _LOCAL_LOCKS_GUARD:
            lock = _LOCAL_LOCKS.setdefault(key, threading.Lock())
        lock.acquire()
        lease = _Lease(
            owner_key=owner_key,
            lock_key=key,
            release_callback=lambda: _release_local(lock),
        )
        stack.append(lease)
    waited_ms = (time.perf_counter() - started) * 1000
    observe_ms("graph_lock_wait_ms", waited_ms)
    increment("graph_lock_acquired")
    add_gauge("graph_lock_active", 1)
    if waited_ms >= 1000:
        mark_pressure("graph_lock_wait")


def _release_mysql(connection, lock_name: str) -> None:
    try:
        connection.execute(text("SELECT RELEASE_LOCK(:name)"), {"name": lock_name})
    finally:
        connection.close()


def _release_local(lock: threading.Lock) -> None:
    lock.release()


def release_graph_write_lock(owner_key: str) -> None:
    stack = _lease_stack()
    for index in range(len(stack) - 1, -1, -1):
        lease = stack[index]
        if lease.owner_key != owner_key:
            continue
        stack.pop(index)
        try:
            callback = lease.release_callback
            if callable(callback):
                callback()
        finally:
            if callable(lease.release_callback):
                increment("graph_lock_released")
                add_gauge("graph_lock_active", -1)
        return


@contextmanager
def graph_write_guard(
    db: Session,
    *,
    space_id: str,
    graph_id: str,
    owner_key: str = "",
) -> Iterator[None]:
    resolved_owner = owner_key or f"thread:{threading.get_ident()}:{time.time_ns()}"
    acquire_graph_write_lock(
        db,
        space_id=space_id,
        graph_id=graph_id,
        owner_key=resolved_owner,
    )
    try:
        yield
    finally:
        release_graph_write_lock(resolved_owner)
