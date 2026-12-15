# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import timedelta
import unittest

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.models import Base, utc_now
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.alignment import align_event
from app.report_graph.models import ReportEvent


class ReportGraphEventDedupTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.db = self.factory()
        self.start = utc_now()
        self.end = self.start + timedelta(hours=6)

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def _align(self, fingerprint: str, notice_number: str):
        result = align_event(
            self.db,
            space_id="event-dedup-space",
            graph_id="g1",
            event_type="实弹射击",
            title=f"{notice_number} 东部限制区实弹射击",
            time_start=self.start,
            time_end=self.end,
            location_entity_id="location-1",
            participant_entity_ids=["unit-1"],
            evidence_id=f"evidence-{fingerprint}",
            confidence=0.96,
            attributes={
                "deterministic": True,
                "event_fingerprint": fingerprint,
                "notice_number": notice_number,
            },
        )
        self.db.commit()
        return result

    def test_different_explicit_event_fingerprints_never_auto_merge(self) -> None:
        first = self._align("fingerprint-a", "R-1")
        second = self._align("fingerprint-b", "R-2")
        self.assertTrue(second.merged is False)
        self.assertNotEqual(first.event.id, second.event.id)
        active_ids = list(
            self.db.scalars(
                select(ReportEvent.id).where(
                    ReportEvent.status == "active",
                    ReportEvent.review_status == "approved",
                )
            ).all()
        )
        self.assertEqual(set(active_ids), {first.event.id, second.event.id})

    def test_same_fingerprint_can_merge_even_when_other_event_shares_time(self) -> None:
        first = self._align("fingerprint-a", "R-1")
        self._align("fingerprint-b", "R-2")
        duplicate = self._align("fingerprint-a", "R-1")
        self.assertTrue(duplicate.merged)
        self.assertEqual(duplicate.event.id, first.event.id)


if __name__ == "__main__":
    unittest.main()
