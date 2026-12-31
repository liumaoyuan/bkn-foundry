# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import yaml
from fastapi import FastAPI
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.testclient import TestClient

from app.data_asset_api import router as data_asset_router
from app.database import get_db
from app.models import Base
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.adapter_rules import adapter_rule_example, compile_adapter_rule
from app.report_graph.agent_rules import compile_agent_rule
from app.report_graph.derivation import compile_derivation_rule
from app.report_graph.mapping_drafts import build_spreadsheet_mapping_rule
from app.report_graph.models import ReportGraphCollection
from app.report_graph.router import router as report_graph_router
from app.report_graph.rules import (
    RULE_MODE_AGENT,
    RULE_MODE_NO_AGENT,
    create_rule_profile,
    default_rule_selection,
    migrate_rule_profile_modes,
    resolve_rule_profile,
    rule_catalog,
    rule_template_package,
    validate_rule_selection_for_input,
)
from app.report_graph.security import Viewer
from app.report_graph.service import process_extraction_run
from app.storage import storage
from app.report_graph.structured_rules import (
    STRUCTURED_RULE_EXAMPLE_YAML,
    compile_structured_rule,
    structured_rule_metadata,
)
from app.report_graph.unified_rules import compile_unified_rule


SPACE_ID = "rule-mode-space"


def _adapter_profile(
    db,
    *,
    name: str,
    adapter: str = "shooting_bulletin",
    metadata_extra: dict | None = None,
    strip_declared_mode: bool = False,
):
    example = adapter_rule_example(adapter, "yaml", mode="no_agent")
    content = example["content"]
    if strip_declared_mode:
        payload = yaml.safe_load(content)
        payload.pop("rule_mode", None)
        content = yaml.safe_dump(payload, allow_unicode=True, sort_keys=False)
    compiled = compile_adapter_rule(content)
    metadata = {
        **compiled.metadata,
        **(metadata_extra or {}),
    }
    return create_rule_profile(
        db,
        space_id=SPACE_ID,
        name=name,
        file_name=example["filename"],
        media_type="application/yaml",
        content=compiled.normalized_content,
        created_by="analyst",
        metadata_json=metadata,
        active=True,
    )


class ReportExtractionRuleModesTest(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.db = self.factory()
        self.db.add(
            ReportGraphCollection(
                id="graph-main",
                space_id=SPACE_ID,
                name="规则模式测试图谱",
                status="active",
                is_default=True,
            )
        )
        self.db.commit()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def graph_client(self) -> TestClient:
        app = FastAPI()

        @app.middleware("http")
        async def set_space(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject="analyst",
                is_admin=True,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(report_graph_router)
        app.dependency_overrides[get_db] = lambda: self.db
        return TestClient(app)

    def asset_client(self) -> TestClient:
        app = FastAPI()

        @app.middleware("http")
        async def set_space(request, call_next):
            request.state.data_space_id = SPACE_ID
            request.state.caller = SimpleNamespace(
                subject="analyst",
                is_admin=True,
                access_token="token",
            )
            return await call_next(request)

        app.include_router(data_asset_router)
        app.dependency_overrides[get_db] = lambda: self.db
        return TestClient(app)

    def test_catalog_exposes_independent_defaults_and_mode_filtering(self) -> None:
        agent_default = default_rule_selection(RULE_MODE_AGENT)
        no_agent_default = default_rule_selection(RULE_MODE_NO_AGENT)
        self.assertNotEqual(agent_default.version, no_agent_default.version)

        natural = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="Agent 自然语言规则",
            file_name="agent.md",
            media_type="text/markdown",
            content="# 只允许 Agent 使用",
            created_by="analyst",
            metadata_json={
                "rule_format": "natural_language",
                "rule_mode": RULE_MODE_AGENT,
                "no_agent_compatible": False,
            },
        )
        structured = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="无 Agent 结构化规则",
            file_name="structured.yaml",
            media_type="application/yaml",
            content=STRUCTURED_RULE_EXAMPLE_YAML,
            created_by="analyst",
            metadata_json={
                **structured_rule_metadata(
                    compile_structured_rule(STRUCTURED_RULE_EXAMPLE_YAML)
                ),
                "rule_mode": RULE_MODE_NO_AGENT,
            },
        )
        self.db.commit()

        agent_catalog = rule_catalog(
            self.db,
            space_id=SPACE_ID,
            mode=RULE_MODE_AGENT,
        )
        no_agent_catalog = rule_catalog(
            self.db,
            space_id=SPACE_ID,
            mode=RULE_MODE_NO_AGENT,
        )
        self.assertEqual(
            agent_catalog["default"]["version"],
            agent_default.version,
        )
        self.assertEqual(
            no_agent_catalog["default"]["version"],
            no_agent_default.version,
        )
        self.assertEqual(
            [item["id"] for item in agent_catalog["user_profiles"]],
            [natural.id],
        )
        self.assertEqual(
            [item["id"] for item in no_agent_catalog["user_profiles"]],
            [structured.id],
        )
        self.assertTrue(
            all(
                item["mode"] == RULE_MODE_AGENT
                for item in agent_catalog["templates"]
            )
        )
        self.assertTrue(
            all(
                item["mode"] == RULE_MODE_NO_AGENT
                for item in no_agent_catalog["templates"]
            )
        )

    def test_cross_mode_resolution_is_rejected_and_copy_publish_is_independent(self) -> None:
        profile = _adapter_profile(
            self.db,
            name="无 Agent 射击规则",
            metadata_extra={
                "rule_mode": RULE_MODE_NO_AGENT,
                "rule_modes": [RULE_MODE_NO_AGENT],
            },
        )
        self.db.commit()
        with self.assertRaises(ValueError):
            resolve_rule_profile(
                self.db,
                space_id=SPACE_ID,
                profile_id=profile.id,
                mode=RULE_MODE_AGENT,
            )

        client = self.graph_client()
        copied = client.post(
            f"/api/report-graph/rules/{profile.id}/copy",
            json={"target_mode": RULE_MODE_AGENT},
        )
        self.assertEqual(copied.status_code, 200, copied.text)
        copied_body = copied.json()
        self.assertNotEqual(copied_body["id"], profile.id)
        self.assertEqual(copied_body["rule_mode"], RULE_MODE_AGENT)
        self.assertEqual(copied_body["rule_modes"], [RULE_MODE_AGENT])
        agent_selection = resolve_rule_profile(
            self.db,
            space_id=SPACE_ID,
            profile_id=copied_body["id"],
            mode=RULE_MODE_AGENT,
        )
        self.assertEqual(agent_selection.rule_profile_id, copied_body["id"])
        compile_adapter_rule(agent_selection.content)

        duplicate_copy = client.post(
            f"/api/report-graph/rules/{profile.id}/copy",
            json={"target_mode": RULE_MODE_NO_AGENT},
        )
        self.assertEqual(duplicate_copy.status_code, 400, duplicate_copy.text)

    def test_legacy_rules_migrate_to_separate_modes_without_losing_adapter_entrypoints(
        self,
    ) -> None:
        natural = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="旧自然语言规则",
            file_name="legacy.md",
            media_type="text/markdown",
            content="# 旧规则",
            created_by="analyst",
            metadata_json={"rule_format": "natural_language"},
        )
        structured = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="旧结构化规则",
            file_name="legacy.yaml",
            media_type="application/yaml",
            content=STRUCTURED_RULE_EXAMPLE_YAML,
            created_by="analyst",
            metadata_json={
                **structured_rule_metadata(
                    compile_structured_rule(STRUCTURED_RULE_EXAMPLE_YAML)
                ),
                "rule_mode": "",
            },
        )
        adapter = _adapter_profile(
            self.db,
            name="旧已确认适配器规则",
            metadata_extra={
                "confirmed_adapter_draft": True,
                "rule_mode": "",
            },
            strip_declared_mode=True,
        )
        for item in (natural, structured, adapter):
            metadata = dict(item.metadata_json or {})
            metadata.pop("rule_mode", None)
            metadata.pop("rule_modes", None)
            item.metadata_json = metadata
        self.db.commit()

        changed = migrate_rule_profile_modes(self.db, space_id=SPACE_ID)
        self.db.commit()
        self.assertGreaterEqual(changed, 4)
        self.assertEqual(
            migrate_rule_profile_modes(self.db, space_id=SPACE_ID),
            0,
        )

        natural_modes = rule_catalog(
            self.db,
            space_id=SPACE_ID,
            mode=RULE_MODE_AGENT,
        )["user_profiles"]
        no_agent_modes = rule_catalog(
            self.db,
            space_id=SPACE_ID,
            mode=RULE_MODE_NO_AGENT,
        )["user_profiles"]
        self.assertIn(natural.id, {item["id"] for item in natural_modes})
        self.assertNotIn(natural.id, {item["id"] for item in no_agent_modes})
        self.assertIn(structured.id, {item["id"] for item in no_agent_modes})
        self.assertNotIn(structured.id, {item["id"] for item in natural_modes})
        self.assertIn(adapter.id, {item["id"] for item in natural_modes})
        adapter_no_agent = [
            item
            for item in no_agent_modes
            if item["metadata"].get("copied_from_profile_id") == adapter.id
        ]
        self.assertEqual(len(adapter_no_agent), 1)
        self.assertNotEqual(adapter_no_agent[0]["id"], adapter.id)
        copied_selection = resolve_rule_profile(
            self.db,
            space_id=SPACE_ID,
            profile_id=adapter_no_agent[0]["id"],
            mode=RULE_MODE_NO_AGENT,
        )
        compile_adapter_rule(copied_selection.content)

    def test_rule_packages_cover_both_modes_and_all_categories(self) -> None:
        categories = (
            "document",
            "shooting_bulletin",
            "annotated_image",
            "spreadsheet_table",
            "derivation",
        )
        for mode in (RULE_MODE_AGENT, RULE_MODE_NO_AGENT):
            for category in categories:
                for rule_format in ("yaml", "json"):
                    package = rule_template_package(
                        category,
                        mode=mode,
                        rule_format=rule_format,
                    )
                    self.assertEqual(package["mode"], mode)
                    self.assertTrue(package["content"].strip())
                    self.assertTrue(package["guide"].strip())
                    self.assertIsInstance(package["json_schema"], dict)
                    self.assertTrue(package["sample"]["filename"])
                    if category != "derivation":
                        compiled = compile_unified_rule(
                            package["content"],
                            file_name=package["filename"],
                        )
                        self.assertEqual(compiled.document.rule_mode, mode)
                        self.assertEqual(compiled.document.target_category, category)
                    elif mode == RULE_MODE_AGENT:
                        compile_agent_rule(package["content"], file_name=package["filename"])
                    elif category == "derivation":
                        compile_derivation_rule(package["content"])
            if mode == RULE_MODE_AGENT:
                for category in categories[:-1]:
                    package = rule_template_package(
                        category,
                        mode=mode,
                        rule_format="md",
                    )
                    self.assertEqual(package["rule_format"], "natural_language")
                    self.assertTrue(package["content"].strip())
            else:
                with self.assertRaises(ValueError):
                    rule_template_package(
                        "document",
                        mode=mode,
                        rule_format="md",
                    )

    def test_unified_v2_templates_upload_for_both_modes_and_all_extraction_categories(self) -> None:
        client = self.graph_client()
        categories = (
            "document",
            "shooting_bulletin",
            "annotated_image",
            "spreadsheet_table",
        )
        for mode in (RULE_MODE_AGENT, RULE_MODE_NO_AGENT):
            for category in categories:
                for rule_format in ("yaml", "json"):
                    package = rule_template_package(
                        category,
                        mode=mode,
                        rule_format=rule_format,
                    )
                    response = client.post(
                        "/api/report-graph/rules",
                        data={
                            "rule_mode": mode,
                            "target_category": category,
                        },
                        files=[
                            (
                                "file",
                                (
                                    package["filename"],
                                    package["content"].encode("utf-8"),
                                    "application/json"
                                    if rule_format == "json"
                                    else "application/yaml",
                                ),
                            )
                        ],
                    )
                    self.assertEqual(response.status_code, 201, response.text)
                    body = response.json()
                    self.assertEqual(body["rule_mode"], mode)
                    self.assertEqual(body["metadata"]["target_category"], category)
                    self.assertEqual(
                        body["metadata"]["source_template_format"],
                        "report-extraction-rule-v2",
                    )
                    self.assertTrue(body["applicable_file_types"])
                    selection = resolve_rule_profile(
                        self.db,
                        space_id=SPACE_ID,
                        profile_id=body["id"],
                        mode=mode,
                    )
                    if mode == RULE_MODE_AGENT:
                        compiled = compile_agent_rule(
                            selection.content,
                            file_name="unified-agent.json",
                        )
                    elif category == "document":
                        compiled = compile_structured_rule(
                            selection.content,
                            file_name="unified-document.json",
                        )
                    else:
                        compiled = compile_adapter_rule(
                            selection.content,
                            file_name="unified-adapter.json",
                        )
                    self.assertEqual(compiled.checksum, selection.checksum)

    def test_agent_natural_language_upload_records_and_validates_target_category(self) -> None:
        client = self.graph_client()
        response = client.post(
            "/api/report-graph/rules",
            data={
                "rule_mode": RULE_MODE_AGENT,
                "target_category": "annotated_image",
            },
            files=[
                (
                    "file",
                    (
                        "image-rule.md",
                        "只识别图片中的舰号和标注框，并保留 OCR 证据。".encode("utf-8"),
                        "text/markdown",
                    ),
                )
            ],
        )
        self.assertEqual(response.status_code, 201, response.text)
        body = response.json()
        self.assertEqual(body["rule_format"], "natural_language")
        self.assertEqual(body["metadata"]["target_category"], "annotated_image")
        self.assertIn("jpg", body["applicable_file_types"])
        selection = resolve_rule_profile(
            self.db,
            space_id=SPACE_ID,
            profile_id=body["id"],
            mode=RULE_MODE_AGENT,
        )
        validate_rule_selection_for_input(
            selection,
            filename="annotated.png",
        )
        with self.assertRaises(ValueError):
            validate_rule_selection_for_input(
                selection,
                filename="report.txt",
            )

    def test_no_agent_upload_rejects_natural_language_document(self) -> None:
        client = self.graph_client()
        response = client.post(
            "/api/report-graph/rules",
            data={"rule_mode": RULE_MODE_NO_AGENT},
            files=[
                (
                    "file",
                    (
                        "rule.md",
                        "用自然语言描述抽取要求。".encode("utf-8"),
                        "text/markdown",
                    ),
                )
            ],
        )
        self.assertEqual(response.status_code, 400, response.text)
        self.assertIn("Agent", response.json()["detail"])

    def test_agent_markdown_template_endpoint_is_downloadable(self) -> None:
        client = self.graph_client()
        response = client.get(
            "/api/report-graph/rule-packages/shooting_bulletin",
            params={"mode": RULE_MODE_AGENT, "rule_format": "md"},
        )
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertEqual(body["rule_format"], "natural_language")
        self.assertTrue(body["filename"].endswith(".md"))
        self.assertTrue(body["content"].strip())
        self.assertEqual(body["recommended_name"], "业务场景_射击公告抽取规则_用途_v1")
        self.assertIn("fill_steps", body)
        self.assertIn("expected_result", body)

    def test_table_type_is_required_and_mapping_draft_preview_and_save_work(self) -> None:
        client = self.asset_client()
        graph_client = self.graph_client()
        csv_content = (
            "舰号,单位,地点,开始时间,结束时间,活动\n"
            "101,东海舰队,左营港,2026-12-01 08:00,2026-12-01 17:00,靠泊\n"
        ).encode("utf-8")
        missing_type = client.post(
            "/api/data-assets/report-extraction-batches",
            data={"graph_id": "graph-main"},
            files=[("files", ("activity.csv", csv_content, "text/csv"))],
        )
        self.assertEqual(missing_type.status_code, 400, missing_type.text)

        generic_without_rule = client.post(
            "/api/data-assets/report-extraction-batches",
            data={
                "graph_id": "graph-main",
                "table_type": "spreadsheet_table",
            },
            files=[("files", ("activity.csv", csv_content, "text/csv"))],
        )
        self.assertEqual(
            generic_without_rule.status_code,
            400,
            generic_without_rule.text,
        )

        draft = graph_client.post(
            "/api/report-graph/rules/spreadsheet-mapping-draft",
            json={
                "name": "舰艇活动映射",
                "pattern": "activity_record",
                "headers": [
                    "舰号",
                    "单位",
                    "地点",
                    "开始时间",
                    "结束时间",
                    "活动",
                ],
                "mapping": {
                    "ship": "舰号",
                    "unit": "单位",
                    "location": "地点",
                    "start": "开始时间",
                    "end": "结束时间",
                    "activity": "活动",
                },
            },
        )
        self.assertEqual(draft.status_code, 200, draft.text)
        draft_body = draft.json()
        self.assertTrue(draft_body["requires_confirmation"])
        compiled = compile_adapter_rule(draft_body["content"])
        self.assertEqual(compiled.adapter, "spreadsheet_table")

        preview = graph_client.post(
            "/api/report-graph/rules/preview-draft",
            data={
                "rule_content": draft_body["content"],
                "rule_mode": RULE_MODE_NO_AGENT,
            },
            files=[("file", ("activity.csv", csv_content, "text/csv"))],
        )
        self.assertEqual(preview.status_code, 200, preview.text)
        self.assertEqual(preview.json()["counts"]["events"], 1)

        uploaded = graph_client.post(
            "/api/report-graph/rules",
            data={
                "name": "舰艇活动映射",
                "rule_mode": RULE_MODE_NO_AGENT,
                "table_type": "spreadsheet_table",
                "header_fingerprint": draft_body["header_fingerprint"],
            },
            files=[
                (
                    "file",
                    (
                        "mapping.yaml",
                        draft_body["content"],
                        "application/yaml",
                    ),
                )
            ],
        )
        self.assertEqual(uploaded.status_code, 201, uploaded.text)
        uploaded_body = uploaded.json()
        self.assertEqual(uploaded_body["rule_mode"], RULE_MODE_NO_AGENT)
        self.assertEqual(uploaded_body["table_type"], "spreadsheet_table")
        self.assertEqual(
            uploaded_body["header_fingerprint"],
            draft_body["header_fingerprint"],
        )

        with patch(
            "app.data_asset_api.create_no_agent_report_run",
            new=AsyncMock(
                return_value=SimpleNamespace(
                    report=SimpleNamespace(id="report-1", graph_id="graph-main"),
                    run=SimpleNamespace(
                        id="run-1",
                        timezone="Asia/Shanghai",
                        stage_status={},
                    ),
                    reused=False,
                )
            ),
        ) as create_run, patch(
            "app.data_asset_api.submit_tracked_report_extraction"
        ):
            accepted = client.post(
                "/api/data-assets/report-extraction-batches",
                data={
                    "graph_id": "graph-main",
                    "rule_profile_id": uploaded_body["id"],
                    "table_type": "spreadsheet_table",
                },
                files=[("files", ("activity.csv", csv_content, "text/csv"))],
            )
        self.assertEqual(accepted.status_code, 202, accepted.text)
        self.assertEqual(create_run.await_count, 1)

    def test_agent_endpoint_rejects_no_agent_rules_and_requires_table_type(self) -> None:
        no_agent_rule = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="无 Agent 普通文档规则",
            file_name="document.yaml",
            media_type="application/yaml",
            content=STRUCTURED_RULE_EXAMPLE_YAML,
            created_by="analyst",
            metadata_json={
                **structured_rule_metadata(
                    compile_structured_rule(STRUCTURED_RULE_EXAMPLE_YAML)
                ),
                "rule_mode": RULE_MODE_NO_AGENT,
            },
        )
        self.db.commit()
        client = self.graph_client()

        cross_mode = client.post(
            "/api/report-graph/reports",
            data={
                "graph_id": "graph-main",
                "rule_profile_id": no_agent_rule.id,
            },
            files=[("file", ("report.txt", "临海舰驶往青龙港。", "text/plain"))],
        )
        self.assertEqual(cross_mode.status_code, 400, cross_mode.text)
        self.assertIn("仅适用于", cross_mode.json()["detail"])

        missing_type = client.post(
            "/api/report-graph/reports",
            data={"graph_id": "graph-main"},
            files=[
                (
                    "file",
                    (
                        "table.csv",
                        "Announce,Unit\n实弹射击,海军\n",
                        "text/csv",
                    ),
                )
            ],
        )
        self.assertEqual(missing_type.status_code, 400, missing_type.text)
        self.assertIn("表格类型", missing_type.json()["detail"])

        generic_without_mapping = client.post(
            "/api/report-graph/reports",
            data={
                "graph_id": "graph-main",
                "table_type": "spreadsheet_table",
            },
            files=[
                (
                    "file",
                    (
                        "table.csv",
                        "舰号,地点\n101,左营港\n",
                        "text/csv",
                    ),
                )
            ],
        )
        self.assertEqual(
            generic_without_mapping.status_code,
            400,
            generic_without_mapping.text,
        )
        self.assertIn("通用军事表格", generic_without_mapping.json()["detail"])

    def test_structured_rule_preview_and_template_package_routes(self) -> None:
        client = self.graph_client()
        uploaded = client.post(
            "/api/report-graph/rules",
            data={"name": "结构化预览规则", "rule_mode": RULE_MODE_NO_AGENT},
            files=[
                (
                    "file",
                    (
                        "document.yaml",
                        STRUCTURED_RULE_EXAMPLE_YAML,
                        "application/yaml",
                    ),
                )
            ],
        )
        self.assertEqual(uploaded.status_code, 201, uploaded.text)
        preview = client.post(
            "/api/report-graph/rules/preview",
            data={
                "rule_profile_id": uploaded.json()["id"],
                "rule_mode": RULE_MODE_NO_AGENT,
            },
            files=[
                (
                    "file",
                    (
                        "report.txt",
                        "2026年12月3日，临海舰驶往青龙港。",
                        "text/plain",
                    ),
                )
            ],
        )
        self.assertEqual(preview.status_code, 200, preview.text)
        preview_body = preview.json()
        self.assertEqual(preview_body["rule"]["rule_mode"], RULE_MODE_NO_AGENT)
        self.assertGreaterEqual(preview_body["counts"]["mentions"], 2)
        self.assertGreaterEqual(preview_body["counts"]["relations"], 1)

        agent_rule = (
            'schema_version: "1"\n'
            "kind: agent_rule\n"
            "name: Agent 文档规则\n"
            "rule_mode: agent\n"
            "target_category: document\n"
            "instructions: 保留原文证据并抽取实体关系。\n"
        )
        agent_uploaded = client.post(
            "/api/report-graph/rules",
            data={"name": "Agent 文档规则", "rule_mode": RULE_MODE_AGENT},
            files=[("file", ("agent-rule.yaml", agent_rule, "application/yaml"))],
        )
        self.assertEqual(agent_uploaded.status_code, 201, agent_uploaded.text)
        self.assertEqual(agent_uploaded.json()["rule_mode"], RULE_MODE_AGENT)
        agent_preview = client.post(
            "/api/report-graph/rules/preview",
            data={
                "rule_profile_id": agent_uploaded.json()["id"],
                "rule_mode": RULE_MODE_AGENT,
            },
            files=[
                (
                    "file",
                    ("report.txt", "临海舰驶往青龙港。", "text/plain"),
                )
            ],
        )
        self.assertEqual(agent_preview.status_code, 200, agent_preview.text)
        agent_preview_body = agent_preview.json()
        self.assertEqual(
            agent_preview_body["metadata"]["preview_mode"],
            "agent_rule_parse_only",
        )
        self.assertTrue(
            any(
                item.get("code") == "agent_rule_preview_parse_only"
                for item in agent_preview_body["warnings"]
            )
        )
        cross_preview = client.post(
            "/api/report-graph/rules/preview",
            data={
                "rule_profile_id": agent_uploaded.json()["id"],
                "rule_mode": RULE_MODE_NO_AGENT,
            },
            files=[
                (
                    "file",
                    ("report.txt", "临海舰驶往青龙港。", "text/plain"),
                )
            ],
        )
        self.assertEqual(cross_preview.status_code, 400, cross_preview.text)

        package = client.get(
            "/api/report-graph/rule-packages/shooting_bulletin",
            params={"mode": RULE_MODE_AGENT, "rule_format": "yaml"},
        )
        self.assertEqual(package.status_code, 200, package.text)
        package_body = package.json()
        self.assertEqual(package_body["mode"], RULE_MODE_AGENT)
        self.assertTrue(package_body["guide"])
        self.assertIsInstance(package_body["json_schema"], dict)
        self.assertTrue(package_body["sample"]["filename"])

    def test_all_visual_mapping_patterns_compile_to_safe_adapter_rules(self) -> None:
        headers = ["舰号", "单位", "地点", "开始时间", "结束时间", "活动"]
        common = {
            "ship": "舰号",
            "unit": "单位",
            "location": "地点",
            "start": "开始时间",
            "end": "结束时间",
            "activity": "活动",
        }
        cases = [
            ("activity_record", common),
            ("entity_list", {"entity_name": "舰号", "location": "地点"}),
            ("relation_table", {"subject": "舰号", "object": "地点", "time": "开始时间"}),
            ("cross_table", common),
        ]
        for pattern, mapping in cases:
            with self.subTest(pattern=pattern):
                draft = build_spreadsheet_mapping_rule(
                    name=f"{pattern}-rule",
                    pattern=pattern,
                    headers=headers,
                    mapping=mapping,
                )
                compiled = compile_adapter_rule(draft["content"])
                self.assertEqual(compiled.adapter, "spreadsheet_table")
                self.assertTrue(draft["requires_confirmation"])
                self.assertRegex(draft["header_fingerprint"], r"^[0-9a-f]{64}$")

    def test_no_agent_shooting_default_runs_only_with_explicit_table_type(self) -> None:
        stored: dict[str, bytes] = {}

        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://shooting-{len(stored) + 1}"
            stored[uri] = content
            return uri

        def run_inline(_function, **kwargs):
            return process_extraction_run(
                self.db,
                run_id=kwargs["run_id"],
                space_id=kwargs["space_id"],
                timezone=kwargs["timezone"],
            )

        csv_content = (
            "Announce,AnnounceNo,Unit,Date,Start,End,Area\n"
            "实弹射击,R-18,海军司令部,2026-12-05,000000,090000,R-18限制区\n"
        ).encode("utf-8")
        client = self.asset_client()
        with (
            patch.object(storage, "save_bytes", side_effect=save_bytes),
            patch.object(
                storage,
                "read_bytes",
                side_effect=lambda uri: stored[uri],
            ),
            patch(
                "app.data_asset_api.viewer_from_request",
                return_value=Viewer(subject="analyst", is_admin=True),
            ),
            patch(
                "app.data_asset_api.submit_tracked_report_extraction",
                side_effect=run_inline,
            ),
            patch(
                "app.data_asset_api.resolve_data_space",
                return_value=SimpleNamespace(
                    id=SPACE_ID,
                    name="规则模式测试空间",
                    database_label="sqlite:///test.db",
                ),
            ),
        ):
            response = client.post(
                "/api/data-assets/report-extraction-batches",
                data={
                    "graph_id": "graph-main",
                    "table_type": "shooting_bulletin",
                },
                files=[("files", ("bulletin.csv", csv_content, "text/csv"))],
            )
        self.assertEqual(response.status_code, 202, response.text)
        run_id = response.json()["items"][0]["run_id"]
        self.db.expire_all()
        run = self.db.get(_report_graph_models.ExtractionRun, run_id)
        self.assertIsNotNone(run)
        self.assertIn(run.status, {"success", "success_with_warnings"})
        self.assertEqual(run.stage_status["rule_profile"]["source"], "default")
        self.assertEqual(run.stage_status["rule_profile"]["rule_mode"], RULE_MODE_NO_AGENT)
        self.assertEqual(
            run.stage_status["rule_profile"]["table_type"],
            "shooting_bulletin",
        )
        self.assertGreaterEqual(int((run.counts or {}).get("events", 0)), 1)


if __name__ == "__main__":
    unittest.main()
