# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.database_pressure import sample_database_pressure
from app.runtime_metrics import RuntimeMetrics


class RuntimeMetricsTests(unittest.TestCase):
    def test_counter_gauge_latency_and_throughput_snapshot(self) -> None:
        metrics = RuntimeMetrics()
        metrics.increment("completed", 3)
        metrics.set_gauge("active", 2)
        for value in (10, 20, 30, 40, 50):
            metrics.observe_ms("stage_ms", value)
        metrics.observe_throughput("rows", 4)
        metrics.observe_throughput("rows", 6)
        metrics.mark_pressure("test_pressure", seconds=10)
        snapshot = metrics.snapshot()
        self.assertEqual(snapshot["counters"]["completed"], 3)
        self.assertEqual(snapshot["gauges"]["active"], 2)
        self.assertEqual(snapshot["latencies"]["stage_ms"]["count"], 5)
        self.assertEqual(snapshot["latencies"]["stage_ms"]["p50_ms"], 30.0)
        self.assertEqual(snapshot["latencies"]["stage_ms"]["p95_ms"], 50.0)
        self.assertEqual(snapshot["rates_per_minute"]["rows"], 10.0)
        self.assertTrue(snapshot["backpressure"]["active"])
        self.assertEqual(snapshot["backpressure"]["reason"], "test_pressure")

    def test_database_pressure_probe_handles_sqlite_without_mysql_status(self) -> None:
        engine = create_engine("sqlite+pysqlite:///:memory:")
        session = sessionmaker(bind=engine)()
        try:
            result = sample_database_pressure(session)
        finally:
            session.close()
            engine.dispose()
        self.assertFalse(result["supported"])
        self.assertFalse(result["pressure"])
        self.assertIn("pool", result)
        self.assertGreaterEqual(result["pool"]["checked_out"], 0)


if __name__ == "__main__":
    unittest.main()
