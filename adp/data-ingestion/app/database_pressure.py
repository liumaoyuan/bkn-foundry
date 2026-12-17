# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session

from .config import DB_PRESSURE_CONNECTIONS, DB_PRESSURE_THREADS_RUNNING
from .database import database_pool_snapshot
from .runtime_metrics import mark_pressure, set_gauge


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
                    "('Threads_connected','Threads_running','Innodb_row_lock_waits')"
                )
            ).all()
            status = {str(row[0]): row[1] for row in rows}
        except Exception as error:
            status = {"error": f"{type(error).__name__}: {error}"}
    else:
        status = {"supported": False, "dialect": dialect or "unknown"}

    pool = database_pool_snapshot()
    set_gauge("db_pool_checked_out", float(pool.get("checked_out") or 0))
    try:
        threads_running = int(status.get("Threads_running", 0) or 0)
        connections = int(status.get("Threads_connected", 0) or 0)
        row_lock_waits = int(status.get("Innodb_row_lock_waits", 0) or 0)
    except (TypeError, ValueError):
        threads_running = connections = row_lock_waits = 0

    pressure = (
        threads_running >= DB_PRESSURE_THREADS_RUNNING
        or connections >= DB_PRESSURE_CONNECTIONS
    )
    if pressure:
        mark_pressure(
            "database_load:"
            f"threads_running={threads_running},connections={connections}"
        )
    return {
        **status,
        "threads_running": threads_running,
        "connections": connections,
        "row_lock_waits": row_lock_waits,
        "pool": pool,
        "pressure": pressure,
    }
