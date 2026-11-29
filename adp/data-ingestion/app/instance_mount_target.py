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
    network_name: str = ""
    object_type_name: str = ""
    display_key: str = ""
    primary_keys: tuple[str, ...] = ()
    instance_display: str = ""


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
        try:
            object_type_payload = response.json()
        except ValueError:
            return TargetCheck(None, "目标对象类型响应不是合法 JSON")
        object_type = _entry_payload(object_type_payload)
        raw_primary_keys = object_type.get("primary_keys", [])
        primary_keys = (
            tuple(str(item) for item in raw_primary_keys)
            if isinstance(raw_primary_keys, list)
            else ()
        )
        object_type_name = str(object_type.get("name") or "")
        display_key = str(object_type.get("display_key") or "")
        network_name = ""
        network_response = client.get(
            f"/api/bkn-backend/v1/knowledge-networks/{kn_id}"
        )
        if network_response.is_success:
            try:
                network_name = str(
                    _entry_payload(network_response.json()).get("name") or ""
                )
            except ValueError:
                network_name = ""
        if target_scope == "object_type":
            return TargetCheck(
                True,
                network_name=network_name,
                object_type_name=object_type_name,
                display_key=display_key,
                primary_keys=primary_keys,
            )

        supplied_keys = tuple(str(key) for key in target_instance_key if str(key))
        if not supplied_keys:
            return TargetCheck(False, "目标实例主键为空")
        if not primary_keys:
            return TargetCheck(False, "目标对象类型未配置主键")
        if set(supplied_keys) != set(primary_keys):
            return TargetCheck(
                False,
                "目标实例主键不完整或包含对象类型未定义的字段",
                network_name=network_name,
                object_type_name=object_type_name,
                display_key=display_key,
                primary_keys=primary_keys,
            )
        property_path = (
            f"/api/ontology-query/v1/knowledge-networks/{kn_id}/"
            f"object-types/{object_type_id}/properties"
        )
        response = client.post(
            property_path,
            json={
                "_instance_identities": [dict(target_instance_key)],
                "properties": list(primary_keys),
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
        row = rows[0] if isinstance(rows[0], dict) else {}
        display_value = str(row.get(display_key) or "") if display_key else ""
        if not display_value:
            display_value = ", ".join(
                f"{key}={target_instance_key.get(key, '')}"
                for key in primary_keys
            )
        return TargetCheck(
            True,
            network_name=network_name,
            object_type_name=object_type_name,
            display_key=display_key,
            primary_keys=primary_keys,
            instance_display=display_value,
        )
    except httpx.HTTPError as error:
        return TargetCheck(None, f"目标校验请求失败：{error}")
    finally:
        if owns_client:
            client.close()


def _entry_payload(payload: object) -> dict[str, object]:
    if not isinstance(payload, dict):
        return {}
    for key in ("entry", "data"):
        nested = payload.get(key)
        if isinstance(nested, dict):
            return nested
    return payload
