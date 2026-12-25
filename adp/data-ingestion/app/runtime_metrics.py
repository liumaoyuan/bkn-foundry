# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from collections import deque
from contextlib import contextmanager
import math
from threading import Lock
import time
from typing import Any, Iterator

from .config import BACKPRESSURE_SECONDS


MAX_LATENCY_SAMPLES = 512


class RuntimeMetrics:
    """Small in-process metrics registry for background ingestion/extraction."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._counters: dict[str, float] = {}
        self._gauges: dict[str, float] = {}
        self._latencies: dict[str, dict[str, Any]] = {}
        self._throughput: dict[str, deque[tuple[float, float]]] = {}
        self._pressure_until = 0.0
        self._pressure_reason = ""

    def increment(self, name: str, value: float = 1.0) -> None:
        with self._lock:
            self._counters[name] = self._counters.get(name, 0.0) + value

    def set_gauge(self, name: str, value: float) -> None:
        with self._lock:
            self._gauges[name] = max(0.0, float(value))

    def add_gauge(self, name: str, delta: float) -> None:
        with self._lock:
            self._gauges[name] = max(0.0, self._gauges.get(name, 0.0) + delta)

    def observe_ms(self, name: str, value_ms: float) -> None:
        value = max(0.0, float(value_ms))
        with self._lock:
            record = self._latencies.setdefault(
                name,
                {
                    "count": 0,
                    "sum_ms": 0.0,
                    "max_ms": 0.0,
                    "samples": deque(maxlen=MAX_LATENCY_SAMPLES),
                },
            )
            record["count"] += 1
            record["sum_ms"] += value
            record["max_ms"] = max(float(record["max_ms"]), value)
            record["samples"].append(value)

    def observe_throughput(self, name: str, value: float = 1.0) -> None:
        now = time.monotonic()
        with self._lock:
            samples = self._throughput.setdefault(name, deque())
            samples.append((now, max(0.0, float(value))))
            cutoff = now - 60.0
            while samples and samples[0][0] < cutoff:
                samples.popleft()

    def mark_pressure(self, reason: str, seconds: float | None = None) -> None:
        duration = BACKPRESSURE_SECONDS if seconds is None else max(0.0, float(seconds))
        with self._lock:
            self._pressure_until = max(
                self._pressure_until,
                time.monotonic() + duration,
            )
            self._pressure_reason = reason

    def pressure_active(self) -> bool:
        with self._lock:
            return time.monotonic() < self._pressure_until

    def clear_pressure(self, reason_prefix: str = "") -> None:
        with self._lock:
            if reason_prefix and not self._pressure_reason.startswith(reason_prefix):
                return
            self._pressure_until = 0.0
            self._pressure_reason = ""

    def pressure_snapshot(self) -> dict[str, Any]:
        with self._lock:
            remaining = max(0.0, self._pressure_until - time.monotonic())
            return {
                "active": remaining > 0,
                "remaining_seconds": round(remaining, 3),
                "reason": self._pressure_reason if remaining > 0 else "",
            }

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            counters = {key: round(value, 3) if value % 1 else int(value) for key, value in self._counters.items()}
            gauges = {key: round(value, 3) if value % 1 else int(value) for key, value in self._gauges.items()}
            latencies: dict[str, Any] = {}
            for name, record in self._latencies.items():
                samples = sorted(float(item) for item in record["samples"])
                count = int(record["count"])
                total = float(record["sum_ms"])
                latencies[name] = {
                    "count": count,
                    "avg_ms": round(total / count, 3) if count else 0.0,
                    "max_ms": round(float(record["max_ms"]), 3),
                    "p50_ms": _percentile(samples, 50),
                    "p95_ms": _percentile(samples, 95),
                }
            remaining = max(0.0, self._pressure_until - time.monotonic())
            pressure = {
                "active": remaining > 0,
                "remaining_seconds": round(remaining, 3),
                "reason": self._pressure_reason if remaining > 0 else "",
            }
            now = time.monotonic()
            rates: dict[str, float] = {}
            for name, samples in self._throughput.items():
                cutoff = now - 60.0
                while samples and samples[0][0] < cutoff:
                    samples.popleft()
                rates[name] = round(sum(value for _, value in samples), 3)
        return {
            "counters": counters,
            "gauges": gauges,
            "latencies": latencies,
            "rates_per_minute": rates,
            "backpressure": pressure,
            "timestamp": time.time(),
        }

    def reset(self) -> None:
        with self._lock:
            self._counters.clear()
            self._gauges.clear()
            self._latencies.clear()
            self._throughput.clear()
            self._pressure_until = 0.0
            self._pressure_reason = ""


def _percentile(samples: list[float], percentile: float) -> float:
    if not samples:
        return 0.0
    index = max(0, min(len(samples) - 1, math.ceil(len(samples) * percentile / 100) - 1))
    return round(samples[index], 3)


METRICS = RuntimeMetrics()


def increment(name: str, value: float = 1.0) -> None:
    METRICS.increment(name, value)


def set_gauge(name: str, value: float) -> None:
    METRICS.set_gauge(name, value)


def add_gauge(name: str, delta: float) -> None:
    METRICS.add_gauge(name, delta)


def observe_ms(name: str, value_ms: float) -> None:
    METRICS.observe_ms(name, value_ms)


def observe_throughput(name: str, value: float = 1.0) -> None:
    METRICS.observe_throughput(name, value)


def mark_pressure(reason: str, seconds: float | None = None) -> None:
    METRICS.mark_pressure(reason, seconds)


def pressure_active() -> bool:
    return METRICS.pressure_active()


def clear_pressure(reason_prefix: str = "") -> None:
    METRICS.clear_pressure(reason_prefix)


def metrics_snapshot() -> dict[str, Any]:
    return METRICS.snapshot()


def reset_metrics() -> None:
    METRICS.reset()


@contextmanager
def timed_metric(name: str) -> Iterator[None]:
    started = time.perf_counter()
    try:
        yield
    finally:
        observe_ms(name, (time.perf_counter() - started) * 1000)


@contextmanager
def gauge_metric(name: str) -> Iterator[None]:
    add_gauge(name, 1)
    try:
        yield
    finally:
        add_gauge(name, -1)
