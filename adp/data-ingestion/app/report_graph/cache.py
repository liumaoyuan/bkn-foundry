from __future__ import annotations

from collections import OrderedDict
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
            self._misses += 1
            value = factory()
            self._values[key] = (now + self.ttl_seconds, value)
            while len(self._values) > self.max_entries:
                self._values.popitem(last=False)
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


def all_stats() -> dict[str, dict[str, int]]:
    return {
        "documents": DOCUMENT_CACHE.stats().__dict__,
        "chunks": CHUNK_CACHE.stats().__dict__,
        "extractions": EXTRACTION_CACHE.stats().__dict__,
        "temporal": TEMPORAL_CACHE.stats().__dict__,
        "vectors": VECTOR_CACHE.stats().__dict__,
    }
