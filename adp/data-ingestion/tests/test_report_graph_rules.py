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
from app.report_graph.document import ReportChunkData
from app.report_graph.extractor import RuleBasedExtractor
from app.report_graph.lexicon import LexiconTerm
from app.report_graph.schemas import ReportIngestOptions
from app.report_graph.security import Viewer
from app.report_graph.service import (
    _assertion_status,
    create_report_run,
    process_extraction_run,
)
from app.storage import storage
from app.report_graph.rules import (
    DEFAULT_EXTRACTION_RULES,
    create_rule_profile,
    delete_rule_profile,
    resolve_rule_profile,
    rule_catalog,
)
from app.report_graph.structured_rules import (
    STRUCTURED_RULE_EXAMPLE_YAML,
    compile_structured_rule,
)
from app.report_graph.unified_rules import compile_unified_rule
from app.report_graph.warning_policy import (
    report_status_for_warnings,
    serialize_warning_details,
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

    def test_preparation_phrase_never_becomes_departure_relation(self) -> None:
        terms = [
            LexiconTerm("辽宁舰", "辽宁舰", "Equipment"),
            LexiconTerm("宁波", "宁波", "Location"),
        ]

        def extract(text: str):
            return RuleBasedExtractor(terms).extract(
                ReportChunkData(
                    chunk_index=0,
                    page_start=1,
                    page_end=1,
                    paragraph_start=1,
                    paragraph_end=1,
                    char_start=0,
                    char_end=len(text),
                    text=text,
                    text_hash="chunk",
                    metadata={},
                )
            )

        prepared = extract("辽宁舰准备出港。")
        self.assertFalse(
            any(
                item.predicate_raw in {"出港", "出发"}
                for item in prepared.relations
            )
        )
        departed = extract("辽宁舰已出港，驶离宁波。")
        self.assertTrue(
            any(
                item.predicate_raw in {"出港", "驶离"}
                and item.modality == "actual"
                for item in departed.relations
            )
        )
        planned = extract("辽宁舰计划驶往宁波。")
        planned_relation = next(
            item for item in planned.relations if item.predicate_raw == "驶往"
        )
        self.assertEqual(planned_relation.modality, "planned")
        self.assertEqual(
            _assertion_status(
                confidence=0.99,
                aligned=True,
                entities_approved=True,
                modality="planned",
            ),
            "candidate",
        )
        self.assertEqual(
            _assertion_status(
                confidence=0.99,
                aligned=True,
                entities_approved=True,
                modality="actual",
            ),
            "published",
        )

    def test_informational_rule_notice_does_not_mark_run_as_warning(self) -> None:
        warnings = [
            {
                "code": "user_structured_rules_replaced_builtin",
                "message": "用户规则已替换内置业务规则。",
            }
        ]
        self.assertEqual(report_status_for_warnings(warnings), "success")
        details = serialize_warning_details(warnings)
        self.assertEqual(details[0]["severity"], "info")
        self.assertEqual(
            report_status_for_warnings([{"code": "ocr_required", "message": ""}]),
            "warning",
        )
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

    def test_uploaded_rules_are_inert_until_explicitly_selected(self) -> None:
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
        self.assertFalse(first.active)
        self.assertEqual(
            resolve_rule_profile(self.db, space_id=SPACE_ID).source,
            "default",
        )
        selected = resolve_rule_profile(
            self.db,
            space_id=SPACE_ID,
            profile_id=first.id,
        )
        self.assertEqual(selected.source, "user")
        self.assertEqual(selected.rule_profile_id, first.id)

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
            resolve_rule_profile(
                self.db,
                space_id=SPACE_ID,
                profile_id=second.id,
            ).rule_profile_id,
            second.id,
        )
        self.assertEqual(
            resolve_rule_profile(self.db, space_id=SPACE_ID).source,
            "default",
        )
        delete_rule_profile(
            self.db,
            space_id=SPACE_ID,
            profile_id=first.id,
        )
        self.db.commit()
        self.assertEqual(
            resolve_rule_profile(self.db, space_id=SPACE_ID).source,
            "default",
        )
        with self.assertRaises(LookupError):
            resolve_rule_profile(
                self.db,
                space_id=SPACE_ID,
                profile_id=first.id,
            )

    def test_catalog_exposes_default_and_user_versions(self) -> None:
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
        self.assertEqual(catalog["effective"]["source"], "default")
        self.assertEqual(catalog["effective"]["rule_profile_id"], "")
        self.assertEqual(catalog["default"]["source"], "default")
        self.assertEqual(len(catalog["user_profiles"]), 1)
        self.assertEqual(catalog["user_profiles"][0]["id"], profile.id)

    def test_rule_upload_api_stores_but_does_not_apply_uploaded_document(self) -> None:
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
            data={"name": "海空规则"},
        )

        self.assertEqual(response.status_code, 201, response.text)
        profile = response.json()
        self.assertEqual(profile["name"], "海空规则")
        self.assertFalse(profile["active"])

        catalog = client.get("/api/report-graph/rules")
        self.assertEqual(catalog.status_code, 200, catalog.text)
        body = catalog.json()
        self.assertEqual(body["effective"]["source"], "default")
        self.assertEqual(body["effective"]["rule_profile_id"], "")
        self.assertEqual(body["user_profiles"][0]["id"], profile["id"])
        selected = resolve_rule_profile(
            self.db,
            space_id=SPACE_ID,
            profile_id=profile["id"],
        )
        self.assertEqual(selected.source, "user")
        self.assertEqual(selected.rule_profile_id, profile["id"])

        deleted = client.delete(f"/api/report-graph/rules/{profile['id']}")
        self.assertEqual(deleted.status_code, 204, deleted.text)
        after_delete = client.get("/api/report-graph/rules")
        self.assertEqual(after_delete.status_code, 200, after_delete.text)
        after_delete_body = after_delete.json()
        self.assertEqual(after_delete_body["effective"]["source"], "default")
        self.assertEqual(after_delete_body["user_profiles"], [])

    def test_structured_rule_upload_and_downloadable_template_are_valid(self) -> None:
        app = FastAPI()

        @app.middleware("http")
        async def set_space(request, call_next):
            request.state.data_space_id = SPACE_ID
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        client = TestClient(app)

        template = client.get(
            "/api/report-graph/rules/template",
            params={"rule_format": "yaml"},
        )
        self.assertEqual(template.status_code, 200, template.text)
        template_body = template.json()
        self.assertTrue(template_body["filename"].endswith(".yaml"))
        unified = compile_unified_rule(
            template_body["content"],
            file_name=template_body["filename"],
        )
        self.assertEqual(unified.document.rule_mode, "no_agent")
        self.assertEqual(unified.document.target_category, "document")
        pack = compile_structured_rule(
            unified.internal_content,
            file_name="unified-internal.json",
        )
        self.assertEqual(pack.application_mode, "extend")
        self.assertGreaterEqual(len(pack.entity_rules), 2)
        json_template = client.get(
            "/api/report-graph/rules/template",
            params={"rule_format": "json"},
        )
        self.assertEqual(json_template.status_code, 200, json_template.text)
        json_template_body = json_template.json()
        self.assertTrue(json_template_body["filename"].endswith(".json"))
        json_unified = compile_unified_rule(
            json_template_body["content"],
            file_name=json_template_body["filename"],
        )
        self.assertEqual(json_unified.document.rule_mode, "no_agent")

        response = client.post(
            "/api/report-graph/rules",
            files={
                "file": (
                    "rules.yaml",
                    STRUCTURED_RULE_EXAMPLE_YAML,
                    "application/yaml",
                )
            },
            data={"name": "结构化测试规则"},
        )
        self.assertEqual(response.status_code, 201, response.text)
        profile = response.json()
        self.assertEqual(profile["name"], "结构化测试规则")
        self.assertEqual(profile["rule_format"], "structured-v1")
        self.assertTrue(profile["no_agent_compatible"])
        self.assertEqual(profile["application_mode"], "extend")
        catalog = client.get("/api/report-graph/rules").json()
        self.assertEqual(catalog["user_profiles"][0]["id"], profile["id"])
        self.assertEqual(catalog["effective"]["source"], "default")

    def test_default_rule_model_failure_falls_back_with_warning(self) -> None:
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
                    rule_source="default",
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

    def test_explicit_user_rule_model_failure_does_not_fall_back(self) -> None:
        profile = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="必须执行的用户规则",
            file_name="rules.md",
            media_type="text/markdown",
            content="只抽取 U9- 对象。",
            created_by="analyst",
        )
        self.db.commit()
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
                content="U9-测试对象执行验收动作。".encode(),
                options=ReportIngestOptions(
                    title="用户规则不可回退",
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

        self.assertEqual(result.run.status, "failed")
        self.assertIn("用户规则必须由模型执行", result.run.error_message)
        self.assertFalse(
            any(
                warning.get("code") == "model_extraction_fallback"
                for warning in result.run.warnings
            )
        )

    def test_retry_refuses_to_replace_a_deleted_rule_with_default(self) -> None:
        profile = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="待删除规则",
            file_name="delete-me.md",
            media_type="text/markdown",
            content="只抽取 U9- 对象。",
            created_by="analyst",
        )
        self.db.commit()

        def save_bytes(_kind, _run_id, _filename, content):
            return f"memory://{_run_id}/{_filename}"

        with patch.object(storage, "save_bytes", side_effect=save_bytes):
            created = create_report_run(
                self.db,
                space_id=SPACE_ID,
                filename="report.txt",
                content="U9-测试对象执行验收动作。".encode(),
                options=ReportIngestOptions(
                    title="删除规则后的重试",
                    extraction_mode="rules",
                    rule_profile_id=profile.id,
                    rule_source="user",
                    rule_version=f"user-rule-{profile.id}-v{profile.version}",
                    rule_checksum=profile.checksum,
                ),
                viewer=Viewer(subject="analyst", is_admin=True),
            )
        delete_rule_profile(
            self.db,
            space_id=SPACE_ID,
            profile_id=profile.id,
        )
        self.db.commit()

        app = FastAPI()

        @app.middleware("http")
        async def set_space(request, call_next):
            request.state.data_space_id = SPACE_ID
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        response = TestClient(app).post(
            f"/api/report-graph/runs/{created.run.id}/retry"
        )

        self.assertEqual(response.status_code, 409, response.text)
        self.assertIn("原运行指定的用户规则已被删除", response.json()["detail"])


if __name__ == "__main__":
    unittest.main()
