# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
from fastapi import HTTPException
from starlette.requests import Request

from app.model_access import STRUCTURED_MODEL_API_URL
from app.report_graph.model_adapter import (
    OpenAICompatibleEntityReranker,
    OpenAICompatibleStructuredRunner,
    PlatformModelSelection,
    PlatformModelUnavailable,
    resolve_platform_model,
)
from app.report_graph.router import _resolve_model_or_error


class ReportGraphModelAccessTest(unittest.TestCase):
    def test_default_model_comes_from_platform_model_management(self) -> None:
        manager = AsyncMock(
            return_value={
                "configured": True,
                "managed_by": "model-resources",
                "default_model_id": "llm-default-id",
                "default_model_name": "llm-default-name",
            }
        )
        with patch(
            "app.report_graph.model_adapter.default_model_status",
            manager,
        ):
            selection = asyncio.run(resolve_platform_model("user-token"))

        manager.assert_awaited_once_with("user-token")
        self.assertEqual(selection.model_id, "llm-default-id")
        self.assertEqual(selection.model_name, "llm-default-name")
        self.assertEqual(selection.resolution, "platform_default")

    def test_explicit_model_overrides_platform_default(self) -> None:
        manager = AsyncMock()
        with patch(
            "app.report_graph.model_adapter.default_model_status",
            manager,
        ):
            selection = asyncio.run(
                resolve_platform_model(
                    "user-token",
                    model_id="override-id",
                    model_name="override-name",
                )
            )

        manager.assert_not_awaited()
        self.assertEqual(selection.model_id, "override-id")
        self.assertEqual(selection.model_name, "override-name")
        self.assertEqual(selection.resolution, "caller_override")

    def test_missing_platform_default_model_is_an_explicit_error(self) -> None:
        manager = AsyncMock(
            return_value={
                "configured": False,
                "managed_by": "model-resources",
                "default_model_id": "",
                "default_model_name": "",
                "error": "model manager returned HTTP 503",
            }
        )
        with (
            patch(
                "app.report_graph.model_adapter.default_model_status",
                manager,
            ),
            self.assertRaisesRegex(
                PlatformModelUnavailable,
                "模型管理尚未配置默认大模型",
            ),
        ):
            asyncio.run(resolve_platform_model("user-token"))

    def test_runner_sends_platform_model_id_name_and_user_token(self) -> None:
        captured: dict[str, object] = {}

        def handler(request: httpx.Request) -> httpx.Response:
            captured["url"] = str(request.url)
            captured["authorization"] = request.headers.get("authorization")
            captured["thinking_mode"] = request.headers.get("x-bkn-model-thinking-mode")
            captured["payload"] = json.loads(request.content)
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": json.dumps(
                                    {
                                        "mentions": [],
                                        "relations": [],
                                        "events": [],
                                    }
                                )
                            }
                        }
                    ]
                },
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        runner = OpenAICompatibleStructuredRunner(
            access_token="user-token",
            model_id="platform-model-id",
            model_name="platform-model-name",
            client=client,
        )
        try:
            result = runner("test text", {"type": "object"})
        finally:
            client.close()

        self.assertEqual(result["mentions"], [])
        self.assertEqual(captured["url"], STRUCTURED_MODEL_API_URL)
        self.assertEqual(captured["authorization"], "Bearer user-token")
        self.assertEqual(captured["thinking_mode"], "enabled")
        payload = captured["payload"]
        self.assertIsInstance(payload, dict)
        assert isinstance(payload, dict)
        self.assertEqual(payload["model"], "platform-model-name")
        self.assertEqual(payload["model_id"], "platform-model-id")
        self.assertNotIn("api_key", payload)

    def test_runner_places_user_rules_in_system_prompt(self) -> None:
        captured: dict[str, object] = {}

        def handler(request: httpx.Request) -> httpx.Response:
            captured["payload"] = json.loads(request.content)
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": json.dumps(
                                    {
                                        "mentions": [],
                                        "relations": [],
                                        "events": [],
                                    }
                                )
                            }
                        }
                    ]
                },
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        runner = OpenAICompatibleStructuredRunner(
            access_token="user-token",
            model_id="model-id",
            model_name="model-name",
            rules="用户规则：优先识别 MMSI 和舷号。",
            client=client,
        )
        try:
            runner("待抽取文本", {"type": "object"})
        finally:
            client.close()

        payload = captured["payload"]
        assert isinstance(payload, dict)
        messages = payload["messages"]
        self.assertIn("用户规则：优先识别 MMSI 和舷号。", messages[0]["content"])
        self.assertIn("唯一的业务抽取方案", messages[0]["content"])

    def test_runner_retries_without_thinking_when_first_content_is_empty(self) -> None:
        payloads: list[dict[str, object]] = []
        thinking_modes: list[str | None] = []

        def handler(request: httpx.Request) -> httpx.Response:
            payloads.append(json.loads(request.content))
            thinking_modes.append(request.headers.get("x-bkn-model-thinking-mode"))
            content = (
                None
                if len(payloads) == 1
                else json.dumps({"mentions": [], "relations": [], "events": []})
            )
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "finish_reason": "stop",
                            "message": {"content": content},
                        }
                    ]
                },
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        runner = OpenAICompatibleStructuredRunner(
            access_token="user-token",
            model_id="model-id",
            model_name="model-name",
            client=client,
        )
        try:
            result = runner("待抽取文本", {"type": "object"})
        finally:
            client.close()

        self.assertEqual(result["mentions"], [])
        self.assertEqual(len(payloads), 2)
        self.assertIn("response_format", payloads[0])
        self.assertIn("response_format", payloads[1])
        self.assertEqual(payloads[0]["max_tokens"], 16384)
        self.assertEqual(payloads[1]["max_tokens"], 8192)
        self.assertEqual(thinking_modes, ["enabled", "disabled"])

    def test_runner_retries_without_thinking_when_thinking_request_fails(self) -> None:
        payloads: list[dict[str, object]] = []
        thinking_modes: list[str | None] = []

        def handler(request: httpx.Request) -> httpx.Response:
            payloads.append(json.loads(request.content))
            thinking_modes.append(request.headers.get("x-bkn-model-thinking-mode"))
            if len(payloads) == 1:
                return httpx.Response(
                    400,
                    json={"error": {"message": "thinking mode unavailable"}},
                )
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "finish_reason": "stop",
                            "message": {
                                "content": json.dumps(
                                    {
                                        "mentions": [],
                                        "relations": [],
                                        "events": [],
                                    }
                                )
                            },
                        }
                    ]
                },
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        runner = OpenAICompatibleStructuredRunner(
            access_token="user-token",
            model_id="model-id",
            model_name="model-name",
            client=client,
        )
        try:
            result = runner("待抽取文本", {"type": "object"})
        finally:
            client.close()

        self.assertEqual(result["mentions"], [])
        self.assertEqual(len(payloads), 2)
        self.assertEqual(payloads[0]["max_tokens"], 16384)
        self.assertEqual(payloads[1]["max_tokens"], 8192)
        self.assertEqual(thinking_modes, ["enabled", "disabled"])

    def test_runner_reports_both_thinking_and_fallback_failures(self) -> None:
        thinking_modes: list[str | None] = []

        def handler(request: httpx.Request) -> httpx.Response:
            thinking_modes.append(request.headers.get("x-bkn-model-thinking-mode"))
            if len(thinking_modes) == 1:
                raise httpx.ReadTimeout("thinking request timed out", request=request)
            return httpx.Response(
                400,
                json={"error": {"message": "fallback request rejected"}},
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        runner = OpenAICompatibleStructuredRunner(
            access_token="user-token",
            model_id="model-id",
            model_name="model-name",
            client=client,
        )
        try:
            with self.assertRaisesRegex(
                RuntimeError,
                "关闭思考后仍失败.*thinking request timed out",
            ):
                runner("待抽取文本", {"type": "object"})
        finally:
            client.close()

        self.assertEqual(thinking_modes, ["enabled", "disabled"])

    def test_router_resolution_uses_current_user_token_and_override(self) -> None:
        request = Request(
            {
                "type": "http",
                "method": "POST",
                "path": "/api/report-graph/reports",
                "headers": [],
            }
        )
        request.state.caller = SimpleNamespace(access_token="request-token")
        resolver = AsyncMock(
            return_value=PlatformModelSelection(
                model_id="override-id",
                model_name="override-name",
                resolution="caller_override",
            )
        )
        with patch(
            "app.report_graph.router.resolve_platform_model",
            resolver,
        ):
            selection = asyncio.run(
                _resolve_model_or_error(
                    request,
                    model_id="override-id",
                    model_name="override-name",
                )
            )
        resolver.assert_awaited_once_with(
            "request-token",
            model_id="override-id",
            model_name="override-name",
        )
        self.assertEqual(selection.resolution, "caller_override")

    def test_router_returns_clear_error_without_platform_default(self) -> None:
        request = Request(
            {
                "type": "http",
                "method": "POST",
                "path": "/api/report-graph/reports",
                "headers": [],
            }
        )
        request.state.caller = SimpleNamespace(access_token="request-token")
        with (
            patch(
                "app.report_graph.router.resolve_platform_model",
                AsyncMock(
                    side_effect=PlatformModelUnavailable(
                        "模型管理尚未配置默认大模型"
                    )
                ),
            ),
            self.assertRaises(HTTPException) as context,
        ):
            asyncio.run(_resolve_model_or_error(request))
        self.assertEqual(context.exception.status_code, 400)
        self.assertIn(
            "模型管理尚未配置默认大模型",
            str(context.exception.detail),
        )

    def test_entity_reranker_uses_same_platform_model_and_token(self) -> None:
        captured: dict[str, object] = {}

        def handler(request: httpx.Request) -> httpx.Response:
            captured["authorization"] = request.headers.get("authorization")
            captured["payload"] = json.loads(request.content)
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": json.dumps(
                                    {
                                        "scores": {"entity-1": 0.95},
                                        "reason": "名称高度相似",
                                    }
                                )
                            }
                        }
                    ]
                },
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        reranker = OpenAICompatibleEntityReranker(
            access_token="user-token",
            model_id="platform-model-id",
            model_name="platform-model-name",
            rules="同名舰船必须核对 MMSI 和所属国家。",
            client=client,
        )
        try:
            result = reranker(
                "东海舰",
                "Organization",
                [{"entity_id": "entity-1", "canonical_name": "东海舰队"}],
            )
        finally:
            client.close()

        self.assertEqual(result["scores"]["entity-1"], 0.95)
        self.assertEqual(captured["authorization"], "Bearer user-token")
        payload = captured["payload"]
        self.assertIsInstance(payload, dict)
        assert isinstance(payload, dict)
        self.assertEqual(payload["model"], "platform-model-name")
        self.assertEqual(payload["model_id"], "platform-model-id")
        self.assertIn(
            "同名舰船必须核对 MMSI 和所属国家。",
            payload["messages"][0]["content"],
        )


if __name__ == "__main__":
    unittest.main()
