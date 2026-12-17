# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import threading
import time
from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session

from .config import (
    BACKPRESSURE_SECONDS,
    DB_PRESSURE_CONNECTIONS,
    DB_PRESSURE_THREADS_RUNNING,
)
from .database import database_pool_snapshot
from .runtime_metrics import mark_pressure, set_gauge


_pressure_since = 0.0
_pressure_lock = threading.Lock()


def sample_database_pressure(db: Session) -> dict[str, Any]:
    """Sample MariaDB/MySQL pressure and apply a bounded backpressure window."""
    status: dict[str, Any] = {}
    dialect_obj = getattr(getattr(db, "bind", None), "dialect", None)
    dialect = str(getattr(dialect_obj, "name", "") or "")
    if dialect in {"mysql", "mariadb"}:
        try:
            rows = db.execute(
                text(
                    "SHOW GLOBAL STATUS WHERE Variable_name IN "
                    "('Threads_connected','Threads_running',"
                    "'Max_used_connections','Aborted_connects',"
                    "'Innodb_row_lock_waits')"
                )
            ).all()
            status = {str(row[0]): row[1] for row in rows}
        except Exception as error:
            status = {"error": f"{type(error).__name__}: {error}"}
    else:
        status = {"supported": False, "dialect": dialect or "unknown"}

    pool = database_pool_snapshot()
    set_gauge("db_pool_checked_out", float(pool.get("checked_out") or 0))
    set_gauge(
        "db_pool_overflow",
        float(pool.get("overflow") or 0),
    )
    try:
        threads_running = int(status.get("Threads_running", 0) or 0)
        connections = int(status.get("Threads_connected", 0) or 0)
        row_lock_waits = int(status.get("Innodb_row_lock_waits", 0) or 0)
        max_used_connections = int(status.get("Max_used_connections", 0) or 0)
        aborted_connects = int(status.get("Aborted_connects", 0) or 0)
    except (TypeError, ValueError):
        threads_running = (
            connections
        ) = row_lock_waits = max_used_connections = aborted_connects = 0
    set_gauge("db_threads_connected", float(connections))
    set_gauge("db_threads_running", float(threads_running))
    set_gauge("db_max_used_connections", float(max_used_connections))
    set_gauge("db_aborted_connects", float(aborted_connects))
    set_gauge("db_innodb_row_lock_waits", float(row_lock_waits))

    pressure = (
        threads_running >= DB_PRESSURE_THREADS_RUNNING
        or connections >= DB_PRESSURE_CONNECTIONS
    )
    now = time.monotonic()
    sustained = False
    with _pressure_lock:
        global _pressure_since
        if pressure:
            if _pressure_since <= 0:
                _pressure_since = now
            sustained = now - _pressure_since >= BACKPRESSURE_SECONDS
        else:
            _pressure_since = 0.0
    if sustained:
        mark_pressure(
            "database_load:"
            f"threads_running={threads_running},connections={connections}"
        )
    return {
        **status,
        "threads_running": threads_running,
        "connections": connections,
        "row_lock_waits": row_lock_waits,
        "max_used_connections": max_used_connections,
        "aborted_connects": aborted_connects,
        "pool": pool,
        "pressure": pressure,
        "pressure_sustained": sustained,
        "thresholds": {
            "threads_running": DB_PRESSURE_THREADS_RUNNING,
            "connections": DB_PRESSURE_CONNECTIONS,
            "duration_seconds": BACKPRESSURE_SECONDS,
        },
    }
