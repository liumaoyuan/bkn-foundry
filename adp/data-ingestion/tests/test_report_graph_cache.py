# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import threading
import unittest

from app.report_graph.cache import VersionedTTLCache


class VersionedTTLCacheTest(unittest.TestCase):
    def test_different_keys_compute_without_a_global_lock(self) -> None:
        cache = VersionedTTLCache[int](max_entries=8, ttl_seconds=60)
        barrier = threading.Barrier(2)
        values: dict[str, int] = {}

        def load(key: str) -> None:
            values[key] = cache.get_or_create(
                key,
                lambda: (barrier.wait(timeout=2), 1 if key == "a" else 2)[1],
            )

        threads = [
            threading.Thread(target=load, args=("a",)),
            threading.Thread(target=load, args=("b",)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())

        self.assertEqual(values, {"a": 1, "b": 2})

    def test_same_key_is_single_flight(self) -> None:
        cache = VersionedTTLCache[int](max_entries=8, ttl_seconds=60)
        started = threading.Event()
        release = threading.Event()
        calls = 0
        results: list[int] = []

        def factory() -> int:
            nonlocal calls
            calls += 1
            started.set()
            release.wait(timeout=5)
            return 7

        def load() -> None:
            results.append(cache.get_or_create("shared", factory))

        first = threading.Thread(target=load)
        second = threading.Thread(target=load)
        first.start()
        self.assertTrue(started.wait(timeout=2))
        second.start()
        release.set()
        first.join(timeout=5)
        second.join(timeout=5)

        self.assertEqual(calls, 1)
        self.assertEqual(results, [7, 7])
