# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from app import mcp_server
from app.agent_catalog import (
    MCP_TOOLS,
    REPORT_AGENT_KEY,
    TOOL_INPUT_DETAILS,
    get_agent_manifest,
    get_skill_content,
    tool_allowed_for_profile,
)
from app.agent_runtime import WRITE_TOOLS
from app.mcp_server import mcp
from app.schemas import BatchGroupSpec, SourceRouteSpec


class AgentCatalogBatchToolsTest(unittest.TestCase):
    def test_mcp_request_forwards_session_owner_subject(self) -> None:
        response = MagicMock()
        response.is_error = False
        response.json.return_value = {"ok": True}
        client = MagicMock()
        client.__enter__.return_value.request.return_value = response
        with (
            patch.object(mcp_server, "INTERNAL_SERVICE_TOKEN", "internal"),
            patch.dict(
                os.environ,
                {
                    "DATA_INGESTION_SPACE_ID": "space-1",
                    "DATA_INGESTION_GRAPH_ID": "graph-1",
                    "DATA_INGESTION_AGENT_SESSION_ID": "session-1",
                    "DATA_INGESTION_ACTOR_SUBJECT": "alice",
                    "DATA_INGESTION_ACTOR_ACCESS_TOKEN": "user-token",
                },
            ),
            patch.object(mcp_server.httpx, "Client", return_value=client),
        ):
            result = mcp_server._request("GET", "/api/report-graph/status")

        self.assertEqual(result, {"ok": True})
        request = client.__enter__.return_value.request
        headers = request.call_args.kwargs["headers"]
        self.assertEqual(headers["x-data-ingestion-actor-subject"], "alice")
        self.assertEqual(
            headers["x-data-ingestion-actor-access-token"],
            "user-token",
        )
        self.assertEqual(headers["x-data-ingestion-space"], "space-1")
        self.assertEqual(headers["x-data-ingestion-graph"], "graph-1")
        self.assertEqual(
            headers["x-data-ingestion-agent-session-id"],
            "session-1",
        )

    def test_batch_and_source_tools_are_documented(self) -> None:
        expected = {
            "get_report_graph_storage_target",
            "report_graph_capabilities",
            "report_graph_rules",
            "upload_report_rule_file",
            "list_report_graph_reports",
            "get_report_graph_report",
            "ingest_report_file",
            "retry_report_graph_run",
            "list_report_graph_entities",
            "list_report_graph_assertions",
            "get_report_graph_timeline",
            "get_report_graph_subgraph",
            "get_report_graph_sync",
            "review_report_graph",
            "inspect_attachments",
            "plan_batch_ingestion",
            "create_datasets_batch",
            "ingest_batch",
            "get_batch_status",
            "retry_batch_items",
            "cancel_batch",
            "find_dataset_by_name",
            "get_dataset",
            "validate_dataset_name",
            "create_dataset",
            "list_sources",
            "get_source",
            "test_source",
            "create_source",
            "update_source",
            "list_source_tables",
            "plan_source_ingestion",
            "plan_source_routes",
            "create_source_routes",
            "get_source_routes",
        }
        tool_names = {tool["name"] for tool in MCP_TOOLS}
        self.assertTrue(expected.issubset(tool_names))
        self.assertTrue(expected.issubset(TOOL_INPUT_DETAILS))
        for removed in ("create_ingestion_pipeline", "run_user_pipeline"):
            self.assertNotIn(removed, tool_names)
            self.assertNotIn(removed, TOOL_INPUT_DETAILS)
            self.assertNotIn(removed, WRITE_TOOLS)

    def test_report_storage_target_identifies_database_and_graph_library(self) -> None:
        def request(_method, path, **_kwargs):
            if path == "/api/spaces":
                return [
                    {
                        "id": "space-1",
                        "name": "测试空间",
                        "database_label": "mysql://db.example:3306/bkn",
                    }
                ]
            if path == "/api/report-graph/graph-collections":
                return [
                    {
                        "id": "graph-1",
                        "name": "台湾周边海上态势",
                        "report_count": 3,
                    }
                ]
            raise AssertionError(path)

        with (
            patch.dict(
                os.environ,
                {
                    "DATA_INGESTION_SPACE_ID": "space-1",
                    "DATA_INGESTION_GRAPH_ID": "graph-1",
                },
            ),
            patch.object(mcp_server, "_request", side_effect=request),
        ):
            result = mcp_server.get_report_graph_storage_target()

        self.assertEqual(
            result["space"]["database_label"], "mysql://db.example:3306/bkn"
        )
        self.assertEqual(result["graph_library"]["name"], "台湾周边海上态势")
        self.assertTrue(result["confirmation_required"])
        self.assertIn("独立存储", result["storage"]["isolation"])

    def test_report_ingest_returns_after_background_enqueue_by_default(self) -> None:
        captured: dict[str, object] = {}

        def request(_method, path, **kwargs):
            captured["path"] = path
            captured["data"] = kwargs.get("data")
            captured["timeout"] = kwargs.get("timeout")
            return {"status": "success"}

        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "report.txt"
            source.write_text("测试报文", encoding="utf-8")
            with (
                patch.object(mcp_server, "_allowed_path", return_value=source),
                patch.object(mcp_server, "_request", side_effect=request),
            ):
                result = mcp_server.ingest_report_file(str(source))

        self.assertEqual(result["status"], "success")
        self.assertEqual(captured["path"], "/api/report-graph/reports")
        self.assertEqual(captured["data"]["wait"], "false")
        self.assertEqual(captured["timeout"], 120)

    def test_report_ingest_can_explicitly_wait_for_terminal_state(self) -> None:
        captured: dict[str, object] = {}

        def request(_method, path, **kwargs):
            captured["path"] = path
            captured["data"] = kwargs.get("data")
            captured["timeout"] = kwargs.get("timeout")
            return {"status": "success"}

        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "report.txt"
            source.write_text("测试报文", encoding="utf-8")
            with (
                patch.object(mcp_server, "_allowed_path", return_value=source),
                patch.object(mcp_server, "_request", side_effect=request),
            ):
                result = mcp_server.ingest_report_file(
                    str(source),
                    wait=True,
                )

        self.assertEqual(result["status"], "success")
        self.assertEqual(captured["path"], "/api/report-graph/reports")
        self.assertEqual(captured["data"]["wait"], "true")
        self.assertEqual(captured["timeout"], 900)

    def test_report_mcp_tools_enforce_agent_rules_and_explicit_table_type(self) -> None:
        captured: list[dict[str, object]] = []

        def request(method, path, **kwargs):
            captured.append(
                {
                    "method": method,
                    "path": path,
                    "params": kwargs.get("params"),
                    "data": kwargs.get("data"),
                }
            )
            return {"status": "success"}

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            csv_file = root / "table.csv"
            csv_file.write_text("Announce,Unit\n实弹射击,海军\n", encoding="utf-8")
            rule_file = root / "agent-rule.yaml"
            rule_file.write_text(
                'schema_version: "1"\nkind: agent_rule\nname: 测试规则\n'
                "rule_mode: agent\ninstructions: 保留证据。\n",
                encoding="utf-8",
            )
            with (
                patch.object(mcp_server, "_request", side_effect=request),
                patch.object(
                    mcp_server,
                    "_allowed_path",
                    side_effect=lambda value: Path(value),
                ),
            ):
                mcp_server.report_graph_rules()
                mcp_server.upload_report_rule_file(str(rule_file), "Agent 规则")
                mcp_server.ingest_report_file(
                    str(csv_file),
                    table_type="shooting_bulletin",
                )

        self.assertEqual(captured[0]["path"], "/api/report-graph/rules")
        self.assertEqual(captured[0]["params"], {"mode": "agent"})
        self.assertEqual(captured[1]["data"]["rule_mode"], "agent")
        self.assertEqual(captured[2]["data"]["table_type"], "shooting_bulletin")
        self.assertEqual(captured[2]["data"]["extraction_mode"], "auto")
        self.assertNotIn(
            "extraction_mode",
            {
                argument["name"]
                for argument in TOOL_INPUT_DETAILS["ingest_report_file"]["arguments"]
            },
        )

    def test_report_ingest_accepts_deterministic_import_formats(self) -> None:
        captured: list[str] = []

        def request(_method, _path, **_kwargs):
            captured.append("called")
            return {"status": "queued"}

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            sources = {
                "report.csv": b"id,name\n1,a\n",
                "report.xlsx": b"placeholder",
                "reports.zip": b"placeholder",
                "annotated.png": b"placeholder",
            }
            with patch.object(mcp_server, "_request", side_effect=request):
                for name, content in sources.items():
                    source = root / name
                    source.write_bytes(content)
                    with patch.object(
                        mcp_server,
                        "_allowed_path",
                        return_value=source,
                    ):
                        result = mcp_server.ingest_report_file(str(source))
                    self.assertEqual(result["status"], "queued")

        self.assertEqual(captured, ["called"] * len(sources))

    def test_report_graph_tools_are_documented_and_isolated(self) -> None:
        report_tools = {
            "get_report_graph_storage_target",
            "report_graph_capabilities",
            "report_graph_rules",
            "upload_report_rule_file",
            "list_report_graph_reports",
            "get_report_graph_report",
            "ingest_report_file",
            "retry_report_graph_run",
            "list_report_graph_entities",
            "list_report_graph_assertions",
            "get_report_graph_timeline",
            "get_report_graph_subgraph",
            "get_report_graph_sync",
            "review_report_graph",
        }
        tool_names = {tool["name"] for tool in MCP_TOOLS}
        self.assertTrue(report_tools.issubset(tool_names))
        for name in report_tools - {"api_health"}:
            self.assertTrue(tool_allowed_for_profile(name, "message-graph-extraction"))
            self.assertFalse(tool_allowed_for_profile(name, "data-ingestion"))

    def test_agent_manifests_and_skills_are_independent(self) -> None:
        ingestion = get_agent_manifest()
        report = get_agent_manifest(agent_key=REPORT_AGENT_KEY)
        ingestion_tools = {tool["name"] for tool in ingestion["tools"]}
        report_tools = {tool["name"] for tool in report["tools"]}
        self.assertEqual(ingestion["agent_key"], "marine-data-ingestion-agent")
        self.assertEqual(report["agent_key"], REPORT_AGENT_KEY)
        self.assertEqual(ingestion["skill"]["name"], "multisource-ingestion")
        self.assertEqual(report["skill"]["name"], "message-graph-extraction")
        self.assertFalse(ingestion_tools & report_tools)
        self.assertIn("ingest_batch", ingestion_tools)
        self.assertIn("ingest_report_file", report_tools)
        self.assertTrue(get_skill_content(agent_key=REPORT_AGENT_KEY)["loaded"])
        ingestion_skill = get_skill_content()["content"]
        self.assertNotIn("create_ingestion_pipeline", ingestion_skill)
        self.assertNotIn("run_user_pipeline", ingestion_skill)
        self.assertNotIn("用户管线", ingestion_skill)

    def test_report_skill_stays_within_extraction_scope(self) -> None:
        skill = get_skill_content(agent_key=REPORT_AGENT_KEY)["content"]
        self.assertIn("报文", skill)
        self.assertIn("实体", skill)
        self.assertIn("关系", skill)
        self.assertIn("证据", skill)
        self.assertIn("wait=false", skill)
        self.assertNotIn("wait=true", skill)
        self.assertIn("不得建议重新抽取", skill)
        for unrelated in ("GraphRAG", "全文检索", "社区发现", "全局摘要"):
            self.assertNotIn(unrelated, skill)

    def test_batch_writes_require_approval(self) -> None:
        self.assertTrue(
            {
                "create_datasets_batch",
                "ingest_batch",
                "retry_batch_items",
                "cancel_batch",
                "create_dataset",
                "create_source",
                "update_source",
                "create_source_routes",
            }.issubset(WRITE_TOOLS)
        )

    def test_ingestion_and_message_graph_tool_profiles_are_isolated(self) -> None:
        self.assertTrue(
            tool_allowed_for_profile(
                "ingest_batch",
                "data-ingestion",
            )
        )
        self.assertFalse(
            tool_allowed_for_profile(
                "ingest_batch",
                "message-graph-extraction",
            )
        )
        self.assertFalse(
            tool_allowed_for_profile(
                "get_dataset_record_changes",
                "message-graph-extraction",
            )
        )
        self.assertTrue(
            tool_allowed_for_profile(
                "ingest_report_file",
                "message-graph-extraction",
            )
        )
        self.assertFalse(
            tool_allowed_for_profile(
                "ingest_report_file",
                "data-ingestion",
            )
        )
        self.assertFalse(tool_allowed_for_profile("api_health", "unknown"))

    def test_mcp_batch_and_route_tools_send_typed_nested_payloads(self) -> None:
        with patch.object(
            mcp_server,
            "_request",
            return_value=[],
        ) as request:
            mcp_server.list_datasets("orders")
            self.assertTrue(request.call_args.kwargs["params"]["targetable"])

        with patch.object(
            mcp_server,
            "_request",
            return_value={"status": "missing", "candidates": []},
        ) as request:
            mcp_server.find_dataset_by_name("orders")
            self.assertTrue(request.call_args.kwargs["params"]["targetable"])

        with patch.object(
            mcp_server,
            "_request",
            return_value={"id": "plan-1"},
        ) as request:
            mcp_server.plan_batch_ingestion(
                attachment_ids=["attachment-1"],
                groups=[
                    BatchGroupSpec(
                        data_type_group="tabular_group",
                        template_code="tabular_standard",
                        attachment_ids=["attachment-1"],
                        target_dataset_id="dataset-1",
                    )
                ],
            )
            body = request.call_args.kwargs["json"]
            self.assertNotIn("data_space_id", body)
            self.assertEqual(
                body["groups"][0]["target_dataset_id"],
                "dataset-1",
            )
            self.assertEqual(
                body["groups"][0]["dataset_action"],
                "use_existing",
            )

        with patch.object(
            mcp_server,
            "_request",
            return_value={"routes": []},
        ) as request:
            mcp_server.plan_source_routes(
                "source-1",
                [
                    SourceRouteSpec(
                        match={"file_type": "csv"},
                        target_dataset_id="dataset-1",
                        template_code="tabular_standard",
                    )
                ],
            )
            body = request.call_args.kwargs["json"]
            self.assertEqual(
                body["routes"][0]["match"]["file_type"],
                "csv",
            )

        with patch.object(
            mcp_server,
            "_request",
            return_value={"id": "job-1"},
        ) as request:
            mcp_server.create_scan_job(
                name="Routed scan",
                source_id="source-1",
                scan_type="local",
                routing_mode="routes",
            )
            body = request.call_args.kwargs["json"]
            self.assertIsNone(body["dataset_id"])
            self.assertEqual(body["routing_mode"], "routes")


class RegisteredMcpSchemaTest(unittest.IsolatedAsyncioTestCase):
    async def test_new_tools_are_registered_with_object_input_schemas(self) -> None:
        tools = {tool.name: tool for tool in await mcp.list_tools()}
        self.assertEqual(
            set(tools),
            {tool["name"] for tool in MCP_TOOLS},
        )
        expected = {
            "inspect_attachments",
            "plan_batch_ingestion",
            "create_datasets_batch",
            "ingest_batch",
            "get_batch_status",
            "retry_batch_items",
            "cancel_batch",
            "find_dataset_by_name",
            "validate_dataset_name",
            "create_dataset",
            "list_sources",
            "get_source",
            "test_source",
            "create_source",
            "update_source",
            "list_source_tables",
            "plan_source_ingestion",
            "plan_source_routes",
            "create_source_routes",
            "get_source_routes",
        }
        self.assertTrue(expected.issubset(tools))
        for name in expected:
            schema = tools[name].inputSchema
            self.assertEqual(schema.get("type"), "object")
            self.assertIn("properties", schema)
        self.assertIn(
            "BatchGroupSpec",
            tools["plan_batch_ingestion"].inputSchema["$defs"],
        )
        self.assertIn(
            "DatasetCreateSpec",
            tools["plan_batch_ingestion"].inputSchema["$defs"],
        )
        self.assertIn(
            "SourceRouteSpec",
            tools["plan_source_routes"].inputSchema["$defs"],
        )
        self.assertIn(
            "SourceRouteMatch",
            tools["plan_source_routes"].inputSchema["$defs"],
        )
