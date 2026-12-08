# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import os
from pathlib import Path
import tempfile


os.environ.setdefault("APP_ENV", "test")
os.environ.setdefault("ALLOW_SQLITE_DATABASE", "true")
temporary_database = (
    Path(tempfile.gettempdir())
    / f"openbkn-data-ingestion-tests-{os.getpid()}.db"
)
os.environ.setdefault(
    "DATABASE_URL",
    f"sqlite+pysqlite:///{temporary_database.as_posix()}?check_same_thread=false",
)


def pytest_sessionfinish() -> None:
    try:
        from app.database import engine

        engine.dispose()
    except Exception:
        pass
    try:
        temporary_database.unlink(missing_ok=True)
    except OSError:
        # Windows can report the temporary SQLite file as busy briefly after
        # the test session. Leaving it in the OS temp directory is harmless;
        # turning that cleanup race into a test failure is not.
        pass
