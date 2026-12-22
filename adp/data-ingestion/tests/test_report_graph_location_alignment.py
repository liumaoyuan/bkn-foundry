# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.models import Base
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.alignment import align_entity
from app.report_graph.models import Entity


SPACE_ID = "location-alignment-space"
GRAPH_ID = "graph-1"


def _polygon(x_min: float) -> dict[str, object]:
    points = [
        [x_min, 22.8],
        [119.3, 22.8],
        [119.3, 22.7],
        [x_min, 22.7],
        [x_min, 22.8],
    ]
    return {
        "geometry_type": "Polygon",
        "coordinates": [points],
        "centroid": [(x_min + 119.3) / 2, 22.75],
        "bbox": [x_min, 22.7, 119.3, 22.8],
        "geometry_tolerance": 0.0005,
    }


class ReportGraphLocationAlignmentTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.db = self.factory()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def _align(
        self,
        name: str,
        *,
        x_min: float,
        identity: str,
    ):
        return align_entity(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            surface=name,
            entity_type="Location",
            extraction_confidence=0.95,
            attributes={
                **_polygon(x_min),
                "location_identity": identity,
            },
        )

    def test_cross_report_jitter_merges_same_physical_location(self) -> None:
        first = self._align("R-0-0限制区", x_min=119.2, identity="geom-a")
        second = self._align(
            "R-1-0限制区",
            x_min=119.20001,
            identity="geom-b",
        )
        self.db.commit()
        self.assertEqual(second.method, "location_geometry")
        self.assertEqual(second.entity.id, first.entity.id)
        self.assertEqual(
            len(
                self.db.scalars(
                    select(Entity).where(
                        Entity.space_id == SPACE_ID,
                        Entity.entity_type == "Location",
                        Entity.deleted_at.is_(None),
                    )
                ).all()
            ),
            1,
        )

    def test_same_name_far_apart_does_not_auto_merge(self) -> None:
        first = self._align("R-0-0限制区", x_min=119.2, identity="geom-a")
        far = self._align("R-0-0限制区", x_min=121.2, identity="geom-far")
        self.db.commit()
        self.assertNotEqual(far.entity.id, first.entity.id)
        self.assertNotEqual(far.method, "location_geometry")

    def test_agent_location_mentions_with_same_identity_reuse_one_entity(self) -> None:
        first = align_entity(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            surface="射击区域甲",
            entity_type="Location",
            extraction_confidence=0.88,
            attributes={"location_identity": "agent-selected-zone-1"},
        )
        second = align_entity(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            surface="R-18靶区",
            entity_type="Location",
            extraction_confidence=0.92,
            attributes={"location_identity": "agent-selected-zone-1"},
        )
        self.db.commit()
        self.assertIn(second.method, {"location_identity", "location_geometry"})
        self.assertEqual(second.entity.id, first.entity.id)
        self.assertEqual(
            len(
                self.db.scalars(
                    select(Entity).where(
                        Entity.space_id == SPACE_ID,
                        Entity.entity_type == "Location",
                        Entity.deleted_at.is_(None),
                    )
                ).all()
            ),
            1,
        )


if __name__ == "__main__":
    unittest.main()
