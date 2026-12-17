# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from dataclasses import dataclass, field
from threading import Lock, Timer
from typing import Callable

from ..config import GRAPH_SYNC_DEBOUNCE_SECONDS
from ..runtime_metrics import increment


SyncCallback = Callable[[str, str, str, tuple[str, ...]], None]


@dataclass
class _PendingSync:
    access_token: str
    run_ids: list[str] = field(default_factory=list)
    callback: SyncCallback | None = None
    timer: Timer | None = None
    attempts: int = 0


class GraphSyncCoordinator:
    """Coalesce projection sync requests by space + graph."""

    def __init__(self, delay_seconds: float | None = None) -> None:
        self.delay_seconds = (
            GRAPH_SYNC_DEBOUNCE_SECONDS
            if delay_seconds is None
            else max(0.0, float(delay_seconds))
        )
        self._lock = Lock()
        self._pending: dict[tuple[str, str], _PendingSync] = {}

    def schedule(
        self,
        *,
        space_id: str,
        graph_id: str,
        access_token: str,
        run_id: str,
        callback: SyncCallback,
    ) -> None:
        key = (space_id, graph_id or "default")
        with self._lock:
            pending = self._pending.get(key)
            if pending is None:
                pending = _PendingSync(access_token=access_token, callback=callback)
                self._pending[key] = pending
                timer = Timer(self.delay_seconds, self._flush_key, args=(key,))
                timer.daemon = True
                pending.timer = timer
                increment("graph_sync_scheduled")
                timer.start()
            else:
                increment("graph_sync_coalesced")
            if access_token:
                pending.access_token = access_token
            if callback is not None:
                pending.callback = callback
            if run_id and run_id not in pending.run_ids:
                pending.run_ids.append(run_id)

    def _flush_key(self, key: tuple[str, str]) -> None:
        with self._lock:
            pending = self._pending.pop(key, None)
        if pending is None or pending.callback is None:
            return
        space_id, graph_id = key
        increment("graph_sync_runs")
        try:
            pending.callback(
                space_id,
                graph_id,
                pending.access_token,
                tuple(pending.run_ids),
            )
        except Exception:
            import logging

            logging.getLogger(__name__).exception(
                "coalesced graph sync failed space_id=%s graph_id=%s",
                space_id,
                graph_id,
            )
            if pending.attempts < 3:
                pending.attempts += 1
                retry_delay = min(30.0, max(1.0, self.delay_seconds * (2**pending.attempts)))
                timer = Timer(retry_delay, self._flush_key, args=(key,))
                timer.daemon = True
                pending.timer = timer
                with self._lock:
                    self._pending.setdefault(key, pending)
                increment("graph_sync_retry_scheduled")
                timer.start()

    def flush_all(self) -> None:
        """Flush every pending key immediately (used by tests and shutdown)."""
        with self._lock:
            keys = list(self._pending)
        for key in keys:
            with self._lock:
                pending = self._pending.get(key)
                if pending is not None and pending.timer is not None:
                    pending.timer.cancel()
            self._flush_key(key)

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {
                "pending_graphs": len(self._pending),
                "pending_runs": sum(len(item.run_ids) for item in self._pending.values()),
            }


GRAPH_SYNC_COORDINATOR = GraphSyncCoordinator()
