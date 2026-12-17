from __future__ import annotations

from collections import OrderedDict
from concurrent.futures import Future
from dataclasses import dataclass
import threading
import time
from typing import Callable, Generic, Hashable, TypeVar


T = TypeVar("T")


@dataclass(frozen=True)
class CacheStats:
    entries: int
    hits: int
    misses: int


class VersionedTTLCache(Generic[T]):
    """Small in-process cache whose keys must include input and version hashes."""

    def __init__(self, *, max_entries: int = 256, ttl_seconds: int = 3600) -> None:
        self.max_entries = max(1, max_entries)
        self.ttl_seconds = max(1, ttl_seconds)
        self._values: OrderedDict[
            Hashable,
            tuple[float, T],
        ] = OrderedDict()
        self._lock = threading.RLock()
        self._inflight: dict[Hashable, Future[T]] = {}
        self._hits = 0
        self._misses = 0

    def get_or_create(
        self,
        key: Hashable,
        factory: Callable[[], T],
    ) -> T:
        now = time.monotonic()
        with self._lock:
            cached = self._values.get(key)
            if cached is not None and cached[0] >= now:
                self._values.move_to_end(key)
                self._hits += 1
                return cached[1]
            if cached is not None:
                self._values.pop(key, None)
            pending = self._inflight.get(key)
            if pending is None:
                pending = Future()
                self._inflight[key] = pending
                self._misses += 1
                leader = True
            else:
                self._hits += 1
                leader = False

        if not leader:
            return pending.result()

        try:
            value = factory()
        except BaseException as error:
            with self._lock:
                self._inflight.pop(key, None)
            pending.set_exception(error)
            raise
        with self._lock:
            self._values[key] = (now + self.ttl_seconds, value)
            while len(self._values) > self.max_entries:
                self._values.popitem(last=False)
            self._inflight.pop(key, None)
        pending.set_result(value)
        return value

    def clear(self) -> None:
        with self._lock:
            self._values.clear()
            self._hits = 0
            self._misses = 0

    def stats(self) -> CacheStats:
        with self._lock:
            return CacheStats(
                entries=len(self._values),
                hits=self._hits,
                misses=self._misses,
            )


DOCUMENT_CACHE: VersionedTTLCache[object] = VersionedTTLCache(max_entries=128)
CHUNK_CACHE: VersionedTTLCache[object] = VersionedTTLCache(max_entries=256)
EXTRACTION_CACHE: VersionedTTLCache[object] = VersionedTTLCache(max_entries=1024)
TEMPORAL_CACHE: VersionedTTLCache[object] = VersionedTTLCache(max_entries=4096)
VECTOR_CACHE: VersionedTTLCache[object] = VersionedTTLCache(max_entries=8192)
GRAPH_QUERY_CACHE: VersionedTTLCache[object] = VersionedTTLCache(
    max_entries=256,
    ttl_seconds=3,
)
_GRAPH_GENERATIONS: dict[tuple[str, str], int] = {}
_GRAPH_GENERATIONS_LOCK = threading.Lock()


def graph_cache_generation(space_id: str, graph_id: str = "default") -> int:
    with _GRAPH_GENERATIONS_LOCK:
        return _GRAPH_GENERATIONS.get((space_id, graph_id or "default"), 0)


def invalidate_graph_query_cache(
    space_id: str,
    graph_id: str = "default",
) -> None:
    key = (space_id, graph_id or "default")
    with _GRAPH_GENERATIONS_LOCK:
        _GRAPH_GENERATIONS[key] = _GRAPH_GENERATIONS.get(key, 0) + 1


def all_stats() -> dict[str, dict[str, int]]:
    return {
        "documents": DOCUMENT_CACHE.stats().__dict__,
        "chunks": CHUNK_CACHE.stats().__dict__,
        "extractions": EXTRACTION_CACHE.stats().__dict__,
        "temporal": TEMPORAL_CACHE.stats().__dict__,
        "vectors": VECTOR_CACHE.stats().__dict__,
        "graph_queries": GRAPH_QUERY_CACHE.stats().__dict__,
    }
