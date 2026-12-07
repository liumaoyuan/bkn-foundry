from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any

import httpx

from ..model_access import (
    STRUCTURED_MODEL_API_URL,
    auth_headers,
    default_model_status,
)

SYSTEM_PROMPT = """你是报文知识与事件图谱抽取器。
严格返回一个 JSON 对象，字段只能是 mentions、relations、events。
实体类型只能是 Person、Organization、Country、Location、Facility、Equipment、Event、Report、Role、Other、unknown。
时间、航速、航向、方位、经纬度、MMSI、IMO、呼号和说明性原文短语必须作为实体或关系属性，不得作为独立 mentions。
不要创建 Report、Role、Other 或 unknown 实体。
每个实体提及必须带 evidence.quote、char_start、char_end，且 quote 必须与输入文本对应区间完全一致。
关系必须引用 mentions 中的 mention_id，不得创建正式实体 ID。
保留否定、计划、可能性、转述和来源立场。不得输出 Markdown 或解释文字。"""

logger = logging.getLogger(__name__)


class PlatformModelUnavailable(RuntimeError):
    pass


@dataclass(frozen=True)
class PlatformModelSelection:
    model_id: str
    model_name: str
    resolution: str


async def resolve_platform_model(
    access_token: str,
    *,
    model_id: str = "",
    model_name: str = "",
) -> PlatformModelSelection:
    explicit_id = model_id.strip()
    explicit_name = model_name.strip()
    if explicit_id or explicit_name:
        return PlatformModelSelection(
            model_id=explicit_id or explicit_name,
            model_name=explicit_name or explicit_id,
            resolution="caller_override",
        )
    status = await default_model_status(access_token)
    default_id = str(status.get("default_model_id") or "").strip()
    default_name = str(status.get("default_model_name") or "").strip()
    if not status.get("configured") or not (default_id or default_name):
        detail = str(status.get("error") or "").strip()
        raise PlatformModelUnavailable(
            "模型管理尚未配置默认大模型，请在“模型管理”中设置默认模型"
            + (f"：{detail}" if detail else "")
        )
    return PlatformModelSelection(
        model_id=default_id or default_name,
        model_name=default_name or default_id,
        resolution="platform_default",
    )


class OpenAICompatibleStructuredRunner:
    def __init__(
        self,
        *,
        access_token: str,
        model_id: str,
        model_name: str,
        rules: str = "",
        client: httpx.Client | None = None,
    ) -> None:
        self.access_token = access_token
        self.model_id = model_id
        self.model_name = model_name
        self.rules = rules.strip()
        self._client = client

    def __call__(
        self,
        text: str,
        schema: dict[str, Any],
    ) -> dict[str, Any]:
        owns_client = self._client is None
        client = self._client or httpx.Client(timeout=httpx.Timeout(180, connect=10))
        system_content = SYSTEM_PROMPT
        if self.rules:
            system_content += (
                "\n\n以下规则是本次报文唯一的业务抽取方案。"
                "若它是用户规则，则完整替换平台默认业务规则，不得自动混用其他规则。"
                "规则与基础 JSON 契约冲突时，"
                "以基础 JSON 契约和证据一致性要求为准：\n\n" + self.rules[:120_000]
            )
        payload: dict[str, Any] = {
            "messages": [
                {"role": "system", "content": system_content},
                {
                    "role": "user",
                    "content": (
                        "JSON Schema:\n"
                        + json.dumps(schema, ensure_ascii=False, separators=(",", ":"))
                        + "\n\n待抽取文本：\n"
                        + text
                    ),
                },
            ],
            "temperature": 0,
            "stream": False,
            "model": self.model_name or self.model_id,
            "model_id": self.model_id or self.model_name,
        }
        payload["response_format"] = {
            "type": "json_schema",
            "json_schema": {
                "name": "report_graph_extraction",
                "strict": True,
                "schema": schema,
            },
        }

        def call_model(
            *,
            thinking_mode: str,
            max_tokens: int,
        ) -> tuple[dict[str, Any], dict[str, Any], str]:
            request_payload = {
                **payload,
                "max_tokens": max_tokens,
            }
            headers = auth_headers(self.access_token)
            headers["x-bkn-model-thinking-mode"] = thinking_mode
            response = client.post(
                STRUCTURED_MODEL_API_URL,
                headers=headers,
                json=request_payload,
            )
            if response.status_code == 400 and "response_format" in response.text:
                request_payload.pop("response_format", None)
                response = client.post(
                    STRUCTURED_MODEL_API_URL,
                    headers=headers,
                    json=request_payload,
                )
            if response.is_error:
                raise RuntimeError(
                    f"模型抽取 HTTP {response.status_code}: {response.text[:500]}"
                )
            data = response.json()
            choice = (data.get("choices") or [{}])[0]
            content = (choice.get("message") or {}).get("content") or ""
            if isinstance(content, list):
                content = "".join(
                    str(item.get("text", "")) if isinstance(item, dict) else str(item)
                    for item in content
                )
            return data, choice, str(content).strip()

        def parse_content(content: str) -> dict[str, Any] | None:
            if content.startswith("```"):
                lines = content.splitlines()
                if len(lines) >= 3 and lines[-1].strip() == "```":
                    content = "\n".join(lines[1:-1]).strip()
            if not content:
                return None
            try:
                parsed = json.loads(content)
            except json.JSONDecodeError:
                return None
            return parsed if isinstance(parsed, dict) else None

        try:
            try:
                data, choice, content = call_model(
                    thinking_mode="enabled",
                    max_tokens=16384,
                )
                parsed = parse_content(content)
            # Any provider error must fall through to the non-thinking retry.
            except Exception as thinking_error:  # noqa: BLE001
                thinking_error_message = str(thinking_error)
                data = {}
                choice = {}
                parsed = None
            else:
                thinking_error_message = ""

            if parsed is None:
                logger.warning(
                    "Structured extraction is retrying with thinking disabled: %s",
                    (
                        thinking_error_message
                        or "thinking-mode response did not contain valid JSON"
                    )[:500],
                )
                try:
                    data, choice, content = call_model(
                        thinking_mode="disabled",
                        max_tokens=8192,
                    )
                    parsed = parse_content(content)
                except Exception as fallback_error:
                    detail = (
                        f"；思考模式失败：{thinking_error_message}"
                        if thinking_error_message
                        else ""
                    )
                    raise RuntimeError(
                        f"模型抽取在关闭思考后仍失败：{fallback_error}{detail}"
                    ) from fallback_error

            if parsed is None:
                detail = (
                    f"；思考模式失败：{thinking_error_message}"
                    if thinking_error_message
                    else ""
                )
                raise RuntimeError(
                    "模型未返回有效 JSON "
                    f"(finish_reason={choice.get('finish_reason', '')}, "
                    f"usage={data.get('usage', {})}){detail}"
                )
            return parsed
        finally:
            if owns_client:
                client.close()


class OpenAICompatibleEntityReranker:
    def __init__(
        self,
        *,
        access_token: str,
        model_id: str,
        model_name: str,
        rules: str = "",
        client: httpx.Client | None = None,
    ) -> None:
        self.access_token = access_token
        self.model_id = model_id
        self.model_name = model_name
        self.rules = rules.strip()
        self._client = client

    def __call__(
        self,
        surface: str,
        entity_type: str,
        candidates: list[dict[str, Any]],
    ) -> dict[str, Any]:
        owns_client = self._client is None
        client = self._client or httpx.Client(timeout=httpx.Timeout(90, connect=10))
        headers = auth_headers(self.access_token)
        headers["x-bkn-model-thinking-mode"] = "disabled"
        rerank_prompt = (
            "你是实体对齐重排器。仅输出 JSON："
            '{"scores":{"entity_id":0到1的分数},"reason":"简短理由"}。'
            "结合名称、别名、类型和候选分数，不得创建新 ID。"
        )
        if self.rules:
            rerank_prompt += (
                "\n按以下本次选定的消歧规则判断；规则不得突破实体类型约束：\n"
                + self.rules[:60_000]
            )
        payload: dict[str, Any] = {
            "messages": [
                {
                    "role": "system",
                    "content": rerank_prompt,
                },
                {
                    "role": "user",
                    "content": json.dumps(
                        {
                            "surface": surface,
                            "entity_type": entity_type,
                            "candidates": candidates,
                        },
                        ensure_ascii=False,
                    ),
                },
            ],
            "temperature": 0,
            "stream": False,
            "model": self.model_name or self.model_id,
            "model_id": self.model_id or self.model_name,
        }
        try:
            response = client.post(
                STRUCTURED_MODEL_API_URL,
                headers=headers,
                json=payload,
            )
            if response.is_error:
                raise RuntimeError(
                    f"实体重排 HTTP {response.status_code}: {response.text[:500]}"
                )
            data = response.json()
            content = (data.get("choices", [{}])[0].get("message") or {}).get(
                "content"
            ) or ""
            parsed = json.loads(content)
            if not isinstance(parsed, dict) or not isinstance(
                parsed.get("scores"),
                dict,
            ):
                raise TypeError("实体重排输出缺少 scores")
            allowed = {str(item.get("entity_id")) for item in candidates}
            return {
                "scores": {
                    key: value
                    for key, value in parsed["scores"].items()
                    if key in allowed
                },
                "reason": str(parsed.get("reason") or ""),
            }
        finally:
            if owns_client:
                client.close()
