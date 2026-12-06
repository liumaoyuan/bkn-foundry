# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from unittest.mock import patch

from fastapi import FastAPI
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.testclient import TestClient

from app.database import get_db
from app.models import Base
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.router import router
from app.report_graph.evaluation import run_evaluation
from app.report_graph.schemas import ReportIngestOptions
from app.report_graph.security import Viewer
from app.report_graph.service import create_report_run, process_extraction_run
from app.storage import storage
from app.report_graph.rules import (
    DEFAULT_EXTRACTION_RULES,
    activate_rule_profile,
    create_rule_profile,
    resolve_rule_profile,
    rule_catalog,
)


SPACE_ID = "rules-test"


class ReportGraphRulesTest(unittest.TestCase):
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

    def test_default_rules_include_maritime_and_ais_disambiguation(self) -> None:
        self.assertIn("MMSI", DEFAULT_EXTRACTION_RULES)
        self.assertIn("AIS 航迹", DEFAULT_EXTRACTION_RULES)
        self.assertIn("国家/所属力量冲突时禁止自动合并", DEFAULT_EXTRACTION_RULES)
        for heading in (
            "## 3. 实体",
            "## 4. 事件",
            "## 6. 关系",
            "## 7. 关系消歧",
            "## 8. AIS 航迹",
            "## 9. 实体统一",
            "## 10. 立场、可信度与审核",
            "## 11. 证据和输出",
        ):
            self.assertIn(heading, DEFAULT_EXTRACTION_RULES)

    def test_user_rule_takes_precedence_and_can_be_reactivated(self) -> None:
        first = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="东海水面舰艇规则",
            file_name="surface-rules.md",
            media_type="text/markdown",
            content="# 用户规则\n优先提取 MMSI 和舷号。",
            created_by="analyst",
        )
        self.db.commit()
        selection = resolve_rule_profile(self.db, space_id=SPACE_ID)
        self.assertEqual(selection.source, "user")
        self.assertEqual(selection.rule_profile_id, first.id)

        second = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="AIS 规则",
            file_name="ais-rules.md",
            media_type="text/markdown",
            content="# 用户规则\n按时间排序 AIS 点。",
            created_by="analyst",
        )
        self.db.commit()
        self.assertEqual(
            resolve_rule_profile(self.db, space_id=SPACE_ID).rule_profile_id,
            second.id,
        )

        previous_version = first.version
        activate_rule_profile(
            self.db,
            space_id=SPACE_ID,
            profile_id=first.id,
        )
        self.db.commit()
        selected = resolve_rule_profile(self.db, space_id=SPACE_ID)
        self.assertEqual(selected.rule_profile_id, first.id)
        self.assertEqual(first.version, previous_version + 1)

    def test_catalog_exposes_effective_default_and_user_versions(self) -> None:
        profile = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="自定义",
            file_name="rules.txt",
            media_type="text/plain",
            content="优先抽取舰名、舷号和 MMSI。",
            created_by="analyst",
        )
        self.db.commit()
        catalog = rule_catalog(self.db, space_id=SPACE_ID)
        self.assertEqual(catalog["effective"]["source"], "user")
        self.assertEqual(
            catalog["effective"]["rule_profile_id"],
            profile.id,
        )
        self.assertEqual(catalog["default"]["source"], "default")
        self.assertEqual(len(catalog["user_profiles"]), 1)

    def test_rule_upload_api_activates_uploaded_document(self) -> None:
        app = FastAPI()

        @app.middleware("http")
        async def set_space(request, call_next):
            request.state.data_space_id = SPACE_ID
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        client = TestClient(app)

        response = client.post(
            "/api/report-graph/rules",
            files={
                "file": (
                    "rules.md",
                    "# 用户规则\n舰船优先 MMSI、IMO、舷号和所属国家。",
                    "text/markdown",
                )
            },
            data={"name": "海空规则", "activate": "true"},
        )

        self.assertEqual(response.status_code, 201, response.text)
        profile = response.json()
        self.assertEqual(profile["name"], "海空规则")
        self.assertTrue(profile["active"])

        catalog = client.get("/api/report-graph/rules")
        self.assertEqual(catalog.status_code, 200, catalog.text)
        self.assertEqual(
            catalog.json()["effective"]["rule_profile_id"],
            profile["id"],
        )

    def test_model_failure_falls_back_to_built_in_rules_with_warning(self) -> None:
        profile = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="用户规则",
            file_name="rules.md",
            media_type="text/markdown",
            content="优先抽取舰名、MMSI 和移动关系。",
            created_by="analyst",
        )
        self.db.commit()
        evaluation = run_evaluation(
            self.db,
            space_id=SPACE_ID,
            model_version="model-id",
        )
        self.assertTrue(evaluation.gate_passed)
        values: dict[str, bytes] = {}

        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://{len(values) + 1}"
            values[uri] = content
            return uri

        def failing_runner(_text, _schema):
            raise RuntimeError("model unavailable")

        with (
            patch.object(storage, "save_bytes", side_effect=save_bytes),
            patch.object(
                storage,
                "read_bytes",
                side_effect=lambda uri: values[uri],
            ),
        ):
            created = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report.txt",
                content="2026年12月3日，美国约翰逊舰经巴士海峡驶往菲律宾。".encode(),
                options=ReportIngestOptions(
                    title="航迹通报",
                    extraction_mode="auto",
                    model_id="model-id",
                    model_name="model-name",
                    model_resolution="platform_default",
                    rule_profile_id=profile.id,
                    rule_source="user",
                    rule_version=f"user-rule-{profile.id}-v{profile.version}",
                    rule_checksum=profile.checksum,
                ),
                viewer=Viewer(subject="analyst", is_admin=True),
            )
            result = process_extraction_run(
                self.db,
                run_id=created.run.id,
                space_id=SPACE_ID,
                model_runner=failing_runner,
            )

        self.assertEqual(result.run.status, "success_with_warnings")
        self.assertTrue(
            any(
                warning.get("code") == "model_extraction_fallback"
                for warning in result.run.warnings
            )
        )
        self.assertGreater(result.counts["entity_mentions"], 0)


if __name__ == "__main__":
    unittest.main()
