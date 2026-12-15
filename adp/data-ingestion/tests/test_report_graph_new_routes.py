# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest

from fastapi import FastAPI
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.testclient import TestClient

from app.database import get_db
from app.models import Base
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.cache import GRAPH_QUERY_CACHE
from app.report_graph.router import router
from app.report_graph.rules import create_rule_profile


SPACE_ID = "new-routes-space"


class ReportGraphNewRoutesTest(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.db = self.factory()
        self.profile = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="射击公告自然语言规则",
            file_name="shooting-rules.md",
            media_type="text/markdown",
            content="公告编号：MyNo\n区域：MyArea\n",
            created_by="analyst",
            metadata_json={
                "rule_format": "natural_language",
                "no_agent_compatible": False,
                "application_mode": "model_prompt",
            },
        )
        self.db.commit()
        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.data_graph_id = "default"
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        self.client = TestClient(app)

    def tearDown(self) -> None:
        self.client.close()
        self.db.close()
        self.engine.dispose()

    def test_status_derived_repair_and_graph_overview_routes_are_available(self) -> None:
        status = self.client.get("/api/report-graph/graph-status")
        self.assertEqual(status.status_code, 200)
        self.assertEqual(status.json()["active_runs"], 0)
        self.assertEqual(status.json()["pending_outbox"], 0)

        derived = self.client.get("/api/report-graph/derived-states")
        self.assertEqual(derived.status_code, 200)
        self.assertEqual(derived.json()["items"], [])

        repair = self.client.post("/api/report-graph/locations/repair")
        self.assertEqual(repair.status_code, 200)
        self.assertFalse(repair.json()["applied"])
        self.assertEqual(repair.json()["planned_merge_count"], 0)

        cleanup = self.client.post("/api/report-graph/relations/derived-cleanup")
        self.assertEqual(cleanup.status_code, 200)
        self.assertEqual(cleanup.json()["candidate_count"], 0)

        overview = self.client.get("/api/report-graph/graph-overview")
        self.assertEqual(overview.status_code, 200)
        self.assertEqual(overview.json()["derived_states"], [])

    def test_natural_language_rule_compiles_to_unpersisted_adapter_draft(self) -> None:
        response = self.client.post(
            "/api/report-graph/rules/compile-adapter-draft",
            json={
                "rule_profile_id": self.profile.id,
                "adapter": "shooting_bulletin",
                "name": "编译后的射击公告规则",
            },
        )
        self.assertEqual(response.status_code, 200, response.text)
        payload = response.json()
        self.assertTrue(payload["requires_confirmation"])
        self.assertEqual(payload["adapter"], "shooting_bulletin")
        self.assertIn("MyNo", payload["content"])
        self.assertEqual(payload["source_rule"]["profile_id"], self.profile.id)

    def test_graph_overview_reuses_short_lived_version_cache(self) -> None:
        GRAPH_QUERY_CACHE.clear()
        params = {"page": 1, "page_size": 20, "mode": "canonical"}
        first = self.client.get("/api/report-graph/graph-overview", params=params)
        second = self.client.get("/api/report-graph/graph-overview", params=params)
        self.assertEqual(first.status_code, 200)
        self.assertEqual(second.status_code, 200)
        self.assertGreaterEqual(GRAPH_QUERY_CACHE.stats().hits, 1)

    def test_confirmed_natural_language_draft_keeps_source_audit_metadata(self) -> None:
        draft = self.client.post(
            "/api/report-graph/rules/compile-adapter-draft",
            json={
                "rule_profile_id": self.profile.id,
                "adapter": "shooting_bulletin",
            },
        ).json()
        uploaded = self.client.post(
            "/api/report-graph/rules",
            data={
                "name": "已确认射击公告规则",
                "confirmed_adapter_draft": "true",
                "source_rule_profile_id": self.profile.id,
            },
            files={
                "file": (
                    "confirmed-adapter.yaml",
                    draft["content"],
                    "application/yaml",
                )
            },
        )
        self.assertEqual(uploaded.status_code, 201, uploaded.text)
        metadata = uploaded.json()["metadata"]
        self.assertTrue(metadata["confirmed_adapter_draft"])
        self.assertEqual(metadata["confirmed_from_profile_id"], self.profile.id)
        self.assertEqual(metadata["source_rule_checksum"], self.profile.checksum)


if __name__ == "__main__":
    unittest.main()
