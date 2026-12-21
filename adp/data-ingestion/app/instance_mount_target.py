from __future__ import annotations

from dataclasses import dataclass
import json
import time
from typing import Callable, Mapping
from urllib.parse import quote

import httpx

from .config import BKN_GATEWAY_URL


PROXY_SYNC_PENDING_ERROR_CODE = "OntologyQuery.Proxy.SyncPending"
PROXY_SYNC_RETRY_DELAYS = (0.25, 0.5, 1.0, 2.0)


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


def _is_proxy_sync_pending(response: httpx.Response) -> bool:
    return (
        response.status_code == 503
        and (
            PROXY_SYNC_PENDING_ERROR_CODE in response.text
            or "knowledge network proxy synchronization is pending"
            in response.text.lower()
        )
    )


def _post_properties_with_retry(
    client: httpx.Client,
    path: str,
    payload: dict[str, object],
    *,
    retry_delays: tuple[float, ...] = PROXY_SYNC_RETRY_DELAYS,
    sleeper: Callable[[float], None] = time.sleep,
) -> httpx.Response:
    response = client.post(
        path,
        json=payload,
        headers={"X-HTTP-Method-Override": "GET"},
    )
    for delay in retry_delays:
        if not _is_proxy_sync_pending(response):
            break
        sleeper(delay)
        response = client.post(
            path,
            json=payload,
            headers={"X-HTTP-Method-Override": "GET"},
        )
    return response


def verify_mount_target(
    *,
    target_kn_id: str,
    target_object_type_id: str,
    target_scope: str,
    target_instance_key: Mapping[str, object],
    request_headers: Mapping[str, str],
    gateway_url: str = BKN_GATEWAY_URL,
    client: httpx.Client | None = None,
    proxy_sync_retry_delays: tuple[float, ...] = PROXY_SYNC_RETRY_DELAYS,
    sleeper: Callable[[float], None] = time.sleep,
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
        uses_system_identity = set(supplied_keys) == {"id"}
        query_keys = ("id",) if uses_system_identity else primary_keys
        if not query_keys:
            return TargetCheck(False, "目标对象类型未配置可用身份字段")
        if set(supplied_keys) != set(query_keys):
            return TargetCheck(
                False,
                "目标实例主键不完整或包含对象类型未定义的字段",
                network_name=network_name,
                object_type_name=object_type_name,
                display_key=display_key,
                primary_keys=query_keys,
            )
        property_path = (
            f"/api/ontology-query/v1/knowledge-networks/{kn_id}/"
            f"object-types/{object_type_id}/properties"
        )
        response = _post_properties_with_retry(
            client,
            property_path,
            {
                "_instance_identities": [dict(target_instance_key)],
                "properties": list(
                    dict.fromkeys(
                        [
                            *query_keys,
                            *([display_key] if display_key else []),
                        ]
                    )
                ),
            },
            retry_delays=proxy_sync_retry_delays,
            sleeper=sleeper,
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
            message = f"目标实例校验失败（HTTP {response.status_code}）"
            if _is_proxy_sync_pending(response):
                message += "，代理权限同步超时，请稍后重试挂载"
            return TargetCheck(
                None,
                message,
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
                for key in query_keys
            )
        return TargetCheck(
            True,
            network_name=network_name,
            object_type_name=object_type_name,
            display_key=display_key,
            primary_keys=query_keys,
            instance_display=display_value,
        )
    except httpx.HTTPError as error:
        return TargetCheck(None, f"目标校验请求失败：{error}")
    finally:
        if owns_client:
            client.close()


def verify_mount_targets_same_object_type(
    *,
    target_kn_id: str,
    target_object_type_id: str,
    target_scope: str,
    target_instance_keys: Mapping[str, Mapping[str, object]],
    request_headers: Mapping[str, str],
    gateway_url: str = BKN_GATEWAY_URL,
    client: httpx.Client | None = None,
    proxy_sync_retry_delays: tuple[float, ...] = PROXY_SYNC_RETRY_DELAYS,
    sleeper: Callable[[float], None] = time.sleep,
) -> dict[str, TargetCheck]:
    """Verify many instance keys while loading object metadata only once."""
    owns_client = client is None
    if client is None:
        client = httpx.Client(
            base_url=gateway_url,
            headers=forwarded_identity_headers(request_headers),
            timeout=httpx.Timeout(20, connect=4),
            follow_redirects=True,
        )

    kn_id = quote(target_kn_id, safe="")
    object_type_id = quote(target_object_type_id, safe="")
    object_type_path = (
        f"/api/bkn-backend/v1/knowledge-networks/{kn_id}/"
        f"object-types/{object_type_id}"
    )
    results: dict[str, TargetCheck] = {}
    try:
        response = client.get(object_type_path)
        if response.status_code == 404:
            return {
                key: TargetCheck(False, "目标对象类型不存在")
                for key in target_instance_keys
            }
        if response.status_code in {401, 403}:
            return {
                key: TargetCheck(
                    None,
                    f"无权验证目标对象类型（HTTP {response.status_code}）",
                )
                for key in target_instance_keys
            }
        if not response.is_success:
            return {
                key: TargetCheck(
                    None,
                    f"目标对象类型校验失败（HTTP {response.status_code}）",
                )
                for key in target_instance_keys
            }
        object_type = _entry_payload(response.json())
        primary_keys = tuple(
            str(item)
            for item in (
                object_type.get("primary_keys", [])
                if isinstance(object_type.get("primary_keys"), list)
                else []
            )
        )
        object_type_name = str(object_type.get("name") or "")
        display_key = str(object_type.get("display_key") or "")
        network_response = client.get(
            f"/api/bkn-backend/v1/knowledge-networks/{kn_id}"
        )
        network_name = ""
        if network_response.is_success:
            try:
                network_name = str(
                    _entry_payload(network_response.json()).get("name") or ""
                )
            except ValueError:
                network_name = ""
        common = {
            "network_name": network_name,
            "object_type_name": object_type_name,
            "display_key": display_key,
            "primary_keys": primary_keys,
        }
        if target_scope == "object_type":
            return {
                key: TargetCheck(True, **common)
                for key in target_instance_keys
            }
        supplied_sets = [
            {str(name) for name in identity if str(name)}
            for identity in target_instance_keys.values()
        ]
        uses_system_identity = bool(supplied_sets) and all(
            keys == {"id"} for keys in supplied_sets
        )
        query_keys = ("id",) if uses_system_identity else primary_keys
        common["primary_keys"] = query_keys
        if not query_keys:
            return {
                key: TargetCheck(
                    False,
                    "目标对象类型未配置可用身份字段",
                    **common,
                )
                for key in target_instance_keys
            }

        valid_keys: dict[str, Mapping[str, object]] = {}
        for key, identity in target_instance_keys.items():
            supplied_keys = tuple(str(name) for name in identity if str(name))
            if not supplied_keys:
                results[key] = TargetCheck(False, "目标实例主键为空", **common)
            elif set(supplied_keys) != set(query_keys):
                results[key] = TargetCheck(
                    False,
                    "目标实例主键不完整或包含对象类型未定义的字段",
                    **common,
                )
            else:
                valid_keys[key] = identity

        property_path = (
            f"/api/ontology-query/v1/knowledge-networks/{kn_id}/"
            f"object-types/{object_type_id}/properties"
        )
        entries = list(valid_keys.items())
        for offset in range(0, len(entries), 100):
            chunk = entries[offset : offset + 100]
            response = _post_properties_with_retry(
                client,
                property_path,
                {
                    "_instance_identities": [
                        dict(identity) for _, identity in chunk
                    ],
                    "properties": list(
                        dict.fromkeys(
                            [
                                *query_keys,
                                *([display_key] if display_key else []),
                            ]
                        )
                    ),
                },
                retry_delays=proxy_sync_retry_delays,
                sleeper=sleeper,
            )
            if response.status_code == 404:
                for key, _ in chunk:
                    results[key] = TargetCheck(
                        False,
                        "目标对象类型或实例不存在",
                        **common,
                    )
                continue
            if response.status_code == 400:
                for key, _ in chunk:
                    results[key] = TargetCheck(
                        False,
                        "目标实例主键已失效",
                        **common,
                    )
                continue
            if response.status_code in {401, 403}:
                for key, _ in chunk:
                    results[key] = TargetCheck(
                        None,
                        f"无权验证目标实例（HTTP {response.status_code}）",
                        **common,
                    )
                continue
            if not response.is_success:
                message = f"目标实例校验失败（HTTP {response.status_code}）"
                if _is_proxy_sync_pending(response):
                    message += "，代理权限同步超时，请稍后重试挂载"
                for key, _ in chunk:
                    results[key] = TargetCheck(
                        None,
                        message,
                        **common,
                    )
                continue
            try:
                payload = response.json()
            except ValueError:
                for key, _ in chunk:
                    results[key] = TargetCheck(
                        None,
                        "目标实例校验响应不是合法 JSON",
                        **common,
                    )
                continue
            rows = payload.get("datas") if isinstance(payload, dict) else None
            if not isinstance(rows, list):
                for key, _ in chunk:
                    results[key] = TargetCheck(
                        None,
                        "目标实例校验响应缺少 datas",
                        **common,
                    )
                continue
            existing: set[str] = set()
            row_by_identity: dict[str, dict[str, object]] = {}
            for row in rows:
                if not isinstance(row, dict):
                    continue
                identity = {
                    name: str(row.get(name) or "")
                    for name in query_keys
                }
                signature = _identity_signature(identity)
                existing.add(signature)
                row_by_identity[signature] = row
            for key, identity in chunk:
                signature = _identity_signature(
                    {name: identity.get(name) for name in query_keys}
                )
                row = row_by_identity.get(signature)
                display_value = str(
                    row.get(display_key) if row and display_key else ""
                )
                if not display_value:
                    display_value = ", ".join(
                        f"{name}={identity.get(name, '')}"
                        for name in query_keys
                    )
                results[key] = (
                    TargetCheck(True, instance_display=display_value, **common)
                    if signature in existing
                    else TargetCheck(
                        False,
                        "目标实例不存在或主键已变化",
                        **common,
                    )
                )
        return results
    except (httpx.HTTPError, ValueError) as error:
        return {
            key: TargetCheck(None, f"目标校验请求失败：{error}")
            for key in target_instance_keys
        }
    finally:
        if owns_client:
            client.close()


def _entry_payload(payload: object, *, depth: int = 0) -> dict[str, object]:
    if not isinstance(payload, dict) or depth > 2:
        return {}
    for key in ("entry", "data"):
        nested = payload.get(key)
        if isinstance(nested, dict):
            return _entry_payload(nested, depth=depth + 1)
    entries = payload.get("entries")
    if (
        isinstance(entries, list)
        and entries
        and isinstance(entries[0], dict)
    ):
        return entries[0]
    return payload


def _identity_signature(identity: Mapping[str, object]) -> str:
    canonical = {
        str(name): str(value).strip()
        for name, value in identity.items()
    }
    return json.dumps(
        canonical,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
