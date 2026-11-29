from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping
from urllib.parse import quote

import httpx

from .config import BKN_GATEWAY_URL


@dataclass(frozen=True)
class TargetCheck:
    exists: bool | None
    message: str = ""


def forwarded_identity_headers(headers: Mapping[str, str]) -> dict[str, str]:
    allowed = {"authorization", "cookie", "x-request-id"}
    return {
        str(name): str(value)
        for name, value in headers.items()
        if str(name).lower() in allowed
        or str(name).lower().startswith("x-bkn-")
        or str(name).lower().startswith("x-tenant-")
    }


def verify_mount_target(
    *,
    target_kn_id: str,
    target_object_type_id: str,
    target_scope: str,
    target_instance_key: Mapping[str, object],
    request_headers: Mapping[str, str],
    gateway_url: str = BKN_GATEWAY_URL,
    client: httpx.Client | None = None,
) -> TargetCheck:
    """Verify a target through the public gateway using the caller identity."""
    owns_client = client is None
    if client is None:
        client = httpx.Client(
            base_url=gateway_url,
            headers=forwarded_identity_headers(request_headers),
            timeout=httpx.Timeout(12, connect=4),
            follow_redirects=True,
        )

    kn_id = quote(target_kn_id, safe="")
    object_type_id = quote(target_object_type_id, safe="")
    object_type_path = (
        f"/api/bkn-backend/v1/knowledge-networks/{kn_id}/"
        f"object-types/{object_type_id}"
    )
    try:
        response = client.get(object_type_path)
        if response.status_code == 404:
            return TargetCheck(False, "目标对象类型不存在")
        if response.status_code in {401, 403}:
            return TargetCheck(
                None,
                f"无权验证目标对象类型（HTTP {response.status_code}）",
            )
        if not response.is_success:
            return TargetCheck(
                None,
                f"目标对象类型校验失败（HTTP {response.status_code}）",
            )
        if target_scope == "object_type":
            return TargetCheck(True)

        properties = [str(key) for key in target_instance_key if str(key)]
        if not properties:
            return TargetCheck(False, "目标实例主键为空")
        property_path = (
            f"/api/ontology-query/v1/knowledge-networks/{kn_id}/"
            f"object-types/{object_type_id}/properties"
        )
        response = client.post(
            property_path,
            json={
                "_instance_identities": [dict(target_instance_key)],
                "properties": properties,
            },
            headers={"X-HTTP-Method-Override": "GET"},
        )
        if response.status_code == 404:
            return TargetCheck(False, "目标对象类型或实例不存在")
        if response.status_code == 400:
            return TargetCheck(False, "目标实例主键已失效")
        if response.status_code in {401, 403}:
            return TargetCheck(
                None,
                f"无权验证目标实例（HTTP {response.status_code}）",
            )
        if not response.is_success:
            return TargetCheck(
                None,
                f"目标实例校验失败（HTTP {response.status_code}）",
            )
        try:
            payload = response.json()
        except ValueError:
            return TargetCheck(None, "目标实例校验响应不是合法 JSON")
        rows = payload.get("datas") if isinstance(payload, dict) else None
        if not isinstance(rows, list):
            return TargetCheck(None, "目标实例校验响应缺少 datas")
        if not rows:
            return TargetCheck(False, "目标实例不存在或主键已变化")
        return TargetCheck(True)
    except httpx.HTTPError as error:
        return TargetCheck(None, f"目标校验请求失败：{error}")
    finally:
        if owns_client:
            client.close()
