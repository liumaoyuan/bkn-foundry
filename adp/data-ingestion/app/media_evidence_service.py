from __future__ import annotations

import hashlib
import mimetypes
import re
from dataclasses import dataclass
from typing import Any, Mapping
from urllib.parse import quote

import httpx

from .config import BKN_GATEWAY_URL
from .instance_mount_target import forwarded_identity_headers
from .models import InstanceMount, utc_now


MEDIA_EVIDENCE_OBJECT_TYPE_ID = "media_evidence"
MEDIA_EVIDENCE_OBJECT_TYPE_NAME = "媒体证据"
MEDIA_EVIDENCE_CATALOG_ID = "copilot_import_catalog"


@dataclass(frozen=True)
class MediaEvidenceSyncResult:
    status: str
    media_instance_id: str = ""
    media_object_type_id: str = ""
    relation_type_id: str = ""
    error: str = ""
    synced_at: Any = None


class GatewayRequestError(RuntimeError):
    pass


MEDIA_PROPERTIES: tuple[dict[str, str], ...] = (
    {"name": "evidence_id", "display_name": "证据 ID", "type": "string", "comment": "一条媒体挂载对应一个证据实例"},
    {"name": "title", "display_name": "名称", "type": "string", "comment": "文件名称"},
    {"name": "media_type", "display_name": "媒体类型", "type": "string", "comment": "MIME 类型"},
    {"name": "media_kind", "display_name": "媒体类别", "type": "string", "comment": "image、video、document 或 other"},
    {"name": "file_name", "display_name": "文件名", "type": "string", "comment": "原始文件名"},
    {"name": "file_size", "display_name": "文件大小", "type": "integer", "comment": "字节数"},
    {"name": "mount_id", "display_name": "挂载 ID", "type": "string", "comment": "数据入库服务的挂载记录 ID"},
    {"name": "source_space_id", "display_name": "数据空间", "type": "string", "comment": "来源数据空间"},
    {"name": "source_space_name", "display_name": "数据空间名称", "type": "string", "comment": "来源数据空间显示名称"},
    {"name": "dataset_id", "display_name": "数据集", "type": "string", "comment": "来源数据集"},
    {"name": "dataset_name", "display_name": "数据集名称", "type": "string", "comment": "来源数据集显示名称"},
    {"name": "source_count", "display_name": "来源数量", "type": "integer", "comment": "相同内容关联的来源记录数量"},
    {"name": "source_summary", "display_name": "来源列表", "type": "string", "comment": "来源数据空间、数据集和记录汇总"},
    {"name": "source_records", "display_name": "来源明细", "type": "json", "comment": "相同内容的完整来源记录"},
    {"name": "record_id", "display_name": "记录 ID", "type": "string", "comment": "来源数据记录"},
    {"name": "stable_record_id", "display_name": "稳定记录 ID", "type": "string", "comment": "跨更新的稳定身份"},
    {"name": "mounted_at", "display_name": "挂载时间", "type": "datetime", "comment": "建立关联的时间"},
    {"name": "business_kn_id", "display_name": "业务知识网络", "type": "string", "comment": "业务实例所属知识网络"},
    {"name": "business_kn_name", "display_name": "业务知识网络名称", "type": "string", "comment": "业务实例所属知识网络显示名称"},
    {"name": "business_object_type_id", "display_name": "业务对象类型", "type": "string", "comment": "业务实例所属对象类型"},
    {"name": "business_object_type_name", "display_name": "业务对象类型名称", "type": "string", "comment": "业务对象类型显示名称"},
    {"name": "business_instance_key", "display_name": "业务实例主键", "type": "json", "comment": "业务实例完整主键"},
    {"name": "business_instance_display", "display_name": "业务实例", "type": "string", "comment": "业务实例显示名称"},
    {"name": "mount_kind", "display_name": "挂载类型", "type": "string", "comment": "媒体数据与业务实例的关系类型"},
    {"name": "mount_reason", "display_name": "挂载说明", "type": "string", "comment": "人工挂载时填写的业务说明"},
    {"name": "status", "display_name": "关联状态", "type": "string", "comment": "媒体证据当前状态"},
    {"name": "content_preview", "display_name": "内容摘要", "type": "string", "comment": "识别文本或记录摘要"},
)


def media_kind(media_type: str, file_name: str) -> str:
    resolved = media_type or (mimetypes.guess_type(file_name)[0] or "")
    if resolved.startswith("image/"):
        return "image"
    if resolved.startswith("video/"):
        return "video"
    if resolved in {
        "application/pdf",
        "application/msword",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "text/plain",
        "text/markdown",
        "text/csv",
    }:
        return "document"
    return "other"


def media_resource_id(network_id: str) -> str:
    digest = hashlib.sha256(network_id.encode("utf-8")).hexdigest()[:12]
    return f"media_evidence_{digest}"


def media_business_key_property(name: str) -> str:
    """Return a stable media-evidence property that cannot shadow evidence metadata."""
    raw = str(name).strip()
    if not raw:
        raise ValueError("实例身份字段名不能为空")
    slug = re.sub(r"[^0-9A-Za-z_]+", "_", raw).strip("_") or "key"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:8]
    prefix = "business_key_"
    max_slug_length = 64 - len(prefix) - len(digest) - 1
    return f"{prefix}{slug[:max_slug_length]}_{digest}"


def media_relation_type_id(
    object_type_id: str,
    identity_keys: tuple[str, ...] | list[str] | set[str] = (),
) -> str:
    normalized = "".join(
        character if character.isalnum() or character == "_" else "_"
        for character in object_type_id.lower()
    ).strip("_")
    names = tuple(sorted({str(name).strip() for name in identity_keys if str(name).strip()}))
    identity_payload = "\0".join(names)
    identity_digest = hashlib.sha256(
        identity_payload.encode("utf-8")
    ).hexdigest()[:8]
    suffix = f"_has_media_evidence_{identity_digest}"
    if len(normalized) + len(suffix) <= 64:
        return normalized + suffix
    digest = hashlib.sha256(
        f"{object_type_id}\0{identity_payload}".encode("utf-8")
    ).hexdigest()[:10]
    return f"{normalized[: 64 - len(suffix) - len(digest) - 1]}_{digest}{suffix}"


def sync_media_evidence(
    mount: InstanceMount,
    request_headers: Mapping[str, str],
    *,
    gateway_url: str = BKN_GATEWAY_URL,
    client: httpx.Client | None = None,
) -> MediaEvidenceSyncResult:
    """Create or refresh a Media Evidence instance for a mount relationship."""
    if not mount.asset_path:
        return MediaEvidenceSyncResult(status="not_applicable")

    owns_client = client is None
    if client is None:
        client = httpx.Client(
            base_url=gateway_url,
            headers=forwarded_identity_headers(request_headers),
            timeout=httpx.Timeout(30, connect=5),
            follow_redirects=True,
        )
    try:
        object_type = _ensure_object_type(client, mount)
        resource = _ensure_resource(client, mount, object_type)
        object_type = _bind_object_type(
            client,
            mount.target_kn_id,
            object_type,
            resource,
        )
        media_instance_id = _write_media_document(client, mount, resource, object_type)
        relation_type_id = ""
        relation_error = ""
        try:
            relation_type_id = _ensure_relation_type(client, mount)
        except Exception as error:
            relation_error = f"{type(error).__name__}: {error}"
        return MediaEvidenceSyncResult(
            status="partial" if relation_error else "synced",
            media_instance_id=media_instance_id,
            media_object_type_id=MEDIA_EVIDENCE_OBJECT_TYPE_ID,
            relation_type_id=relation_type_id,
            error=relation_error,
            synced_at=utc_now(),
        )
    finally:
        if owns_client:
            client.close()


def delete_media_evidence(
    mount: InstanceMount,
    request_headers: Mapping[str, str],
    *,
    gateway_url: str = BKN_GATEWAY_URL,
    client: httpx.Client | None = None,
) -> None:
    if not mount.media_instance_id:
        return
    owns_client = client is None
    if client is None:
        client = httpx.Client(
            base_url=gateway_url,
            headers=forwarded_identity_headers(request_headers),
            timeout=httpx.Timeout(20, connect=5),
            follow_redirects=True,
        )
    try:
        _delete_document(
            client,
            media_resource_id(mount.target_kn_id),
            mount.media_instance_id,
        )
    finally:
        if owns_client:
            client.close()


def _ensure_object_type(
    client: httpx.Client,
    mount: InstanceMount,
) -> dict[str, Any]:
    object_types = _object_types(client, mount.target_kn_id)
    existing = next(
        (
            item
            for item in object_types
            if item.get("id") == MEDIA_EVIDENCE_OBJECT_TYPE_ID
        ),
        None,
    )
    if existing is None:
        _request_json(
            client,
            "POST",
            _object_types_path(mount.target_kn_id),
            {
                "entries": [
                    {
                        "id": MEDIA_EVIDENCE_OBJECT_TYPE_ID,
                        "name": MEDIA_EVIDENCE_OBJECT_TYPE_NAME,
                        "comment": "数据入库挂载的图片、视频、文档等证据",
                        "primary_keys": ["evidence_id"],
                        "display_key": "title",
                        "data_properties": [dict(item) for item in MEDIA_PROPERTIES],
                    }
                ]
            },
        )
    existing = _get_object_type(client, mount.target_kn_id)
    properties = [
        dict(item)
        for item in existing.get("data_properties", [])
        if isinstance(item, dict) and item.get("name")
    ]
    names = {str(item["name"]) for item in properties}
    for property_item in MEDIA_PROPERTIES:
        if property_item["name"] not in names:
            properties.append(dict(property_item))
            names.add(property_item["name"])
    for key in sorted(mount.target_instance_key, key=str):
        name = media_business_key_property(str(key))
        if name not in names:
            properties.append(
                {
                    "name": name,
                    "display_name": name,
                    "type": "string",
                    "comment": "用于连接业务实例的关系键",
                }
            )
            names.add(name)
    if len(properties) != len(existing.get("data_properties", [])):
        payload = {
            **_writable_object_type(existing),
            "data_properties": properties,
        }
        _request_json(
            client,
            "PUT",
            f"{_object_types_path(mount.target_kn_id)}/"
            f"{quote(MEDIA_EVIDENCE_OBJECT_TYPE_ID, safe='')}",
            payload,
        )
        existing = _get_object_type(client, mount.target_kn_id)
    return existing


def _ensure_relation_type(
    client: httpx.Client,
    mount: InstanceMount,
) -> str:
    if (
        mount.target_scope != "instance"
        or not mount.target_instance_key
        or mount.target_object_type_id == MEDIA_EVIDENCE_OBJECT_TYPE_ID
    ):
        return ""

    relation_id = media_relation_type_id(
        mount.target_object_type_id,
        tuple(mount.target_instance_key),
    )
    mappings = [
        {
            "source_property": {
                "name": str(name),
                "display_name": str(name),
            },
            "target_property": {
                "name": media_business_key_property(str(name)),
                "display_name": str(name),
            },
        }
        for name in sorted(mount.target_instance_key, key=str)
    ]
    payload = {
        "id": relation_id,
        "name": f"{mount.target_object_type_name or mount.target_object_type_id} 关联媒体证据",
        "type": "direct",
        "source_object_type_id": mount.target_object_type_id,
        "target_object_type_id": MEDIA_EVIDENCE_OBJECT_TYPE_ID,
        "mapping_rules": mappings,
        "tags": ["data-ingestion", "media-evidence"],
        "comment": "由数据入库在媒体挂载时自动维护",
    }
    relation_path = _relation_types_path(mount.target_kn_id)
    existing = next(
        (
            item
            for item in _relation_types(client, mount.target_kn_id)
            if item.get("id") == relation_id
        ),
        None,
    )
    if existing is None:
        _request_json(client, "POST", relation_path, {"entries": [payload]})
    else:
        existing_mappings = existing.get("mapping_rules")
        if existing_mappings != mappings:
            _request_json(
                client,
                "PUT",
                f"{relation_path}/{quote(relation_id, safe='')}",
                payload,
            )
    return relation_id


def _ensure_resource(
    client: httpx.Client,
    mount: InstanceMount,
    object_type: dict[str, Any],
) -> dict[str, Any]:
    _ensure_catalog(client)
    resource_id = media_resource_id(mount.target_kn_id)
    desired_schema = _resource_schema(object_type)
    existing = _get_optional_json(
        client,
        f"/api/vega-backend/v1/resources/{quote(resource_id, safe='')}",
    )
    if existing is None:
        body = {
            "id": resource_id,
            "catalog_id": MEDIA_EVIDENCE_CATALOG_ID,
            "built_in": _catalog_built_in(client),
            "category": "dataset",
            "name": resource_id,
            "description": f"{mount.target_kn_name or mount.target_kn_id} 的数据挂载媒体证据",
            "enabled": True,
            "status": "active",
            "tags": ["data-ingestion", "media-evidence"],
            "schema_definition": desired_schema,
        }
        try:
            _request_json(
                client,
                "POST",
                "/api/vega-backend/v1/resources",
                body,
            )
            existing = _request_json(
                client,
                "GET",
                f"/api/vega-backend/v1/resources/{quote(resource_id, safe='')}",
            )
        except GatewayRequestError:
            existing = _request_json(
                client,
                "GET",
                f"/api/vega-backend/v1/resources/{quote(resource_id, safe='')}",
            )

    resource = _first_entry(existing)
    current_names = {
        str(item.get("name"))
        for item in resource.get("schema_definition", [])
        if isinstance(item, dict) and item.get("name")
    }
    desired_names = {str(item["name"]) for item in desired_schema}
    if current_names != desired_names:
        body = {
            "id": resource_id,
            "catalog_id": str(resource.get("catalog_id") or MEDIA_EVIDENCE_CATALOG_ID),
            "built_in": bool(resource.get("built_in")),
            "category": "dataset",
            "name": str(resource.get("name") or resource_id),
            "description": str(
                resource.get("description")
                or f"{mount.target_kn_name or mount.target_kn_id} 的数据挂载媒体证据"
            ),
            "enabled": bool(resource.get("enabled", True)),
            "status": str(resource.get("status") or "active"),
            "tags": resource.get("tags") or ["data-ingestion", "media-evidence"],
            "schema_definition": desired_schema,
            "expected_update_time": _positive_update_time(resource),
        }
        _request_json(
            client,
            "PUT",
            f"/api/vega-backend/v1/resources/{quote(resource_id, safe='')}",
            body,
        )
        resource = {
            **resource,
            **body,
            "id": resource_id,
        }
        resource.pop("expected_update_time", None)
    return resource


def _positive_update_time(resource: Mapping[str, Any]) -> int:
    try:
        update_time = int(resource.get("update_time") or 0)
    except (TypeError, ValueError):
        update_time = 0
    if update_time <= 0:
        raise GatewayRequestError(
            "媒体证据资源缺少有效的 update_time，无法更新资源结构"
        )
    return update_time


def _bind_object_type(
    client: httpx.Client,
    network_id: str,
    object_type: dict[str, Any],
    resource: dict[str, Any],
) -> dict[str, Any]:
    properties: list[dict[str, Any]] = []
    for property_item in object_type.get("data_properties", []):
        if not isinstance(property_item, dict) or not property_item.get("name"):
            continue
        properties.append(
            {
                **property_item,
                "mapped_field": {
                    "name": property_item["name"],
                    "type": property_item.get("type", "string"),
                    "display_name": property_item.get("display_name")
                    or property_item["name"],
                },
            }
        )
    payload = {
        **_writable_object_type(object_type),
        "data_properties": properties,
        "data_source": {
            "type": "resource",
            "id": resource["id"],
            "name": resource.get("name") or resource["id"],
        },
    }
    _request_json(
        client,
        "PUT",
        f"{_object_types_path(network_id)}/"
        f"{quote(MEDIA_EVIDENCE_OBJECT_TYPE_ID, safe='')}",
        payload,
    )
    return _get_object_type(client, network_id)


def _write_media_document(
    client: httpx.Client,
    mount: InstanceMount,
    resource: dict[str, Any],
    object_type: dict[str, Any],
) -> str:
    document_id = f"media_mount_{mount.id}"
    file_name = mount.source_title or mount.source_object or mount.stable_record_id
    document: dict[str, Any] = {
        "id": document_id,
        "evidence_id": document_id,
        "title": file_name,
        "media_type": mount.media_type,
        "media_kind": media_kind(mount.media_type, file_name),
        "file_name": file_name,
        "file_size": int(mount.file_size or 0),
        "mount_id": mount.id,
        "source_space_id": mount.source_space_id,
        "source_space_name": mount.source_space_name,
        "dataset_id": mount.dataset_id,
        "dataset_name": mount.dataset_name,
        "source_count": sum(
            1 for source in mount.sources if source.status != "removed"
        ),
        "source_summary": "；".join(
            (
                f"{source.source_space_name or source.source_space_id} / "
                f"{source.dataset_name or source.dataset_id} / {source.record_id}"
            )
            for source in mount.sources
            if source.status != "removed"
        ),
        "source_records": [
            {
                "source_space_id": source.source_space_id,
                "source_space_name": source.source_space_name,
                "dataset_id": source.dataset_id,
                "dataset_name": source.dataset_name,
                "record_id": source.record_id,
                "stable_record_id": source.stable_record_id,
                "run_id": source.run_id,
                "status": source.status,
            }
            for source in mount.sources
            if source.status != "removed"
        ],
        "record_id": mount.record_id,
        "stable_record_id": mount.stable_record_id,
        "mounted_at": _timestamp(mount.created_at),
        "business_kn_id": mount.target_kn_id,
        "business_kn_name": mount.target_kn_name,
        "business_object_type_id": mount.target_object_type_id,
        "business_object_type_name": mount.target_object_type_name,
        "business_instance_key": mount.target_instance_key,
        "business_instance_display": mount.target_instance_display,
        "mount_kind": mount.mount_kind,
        "mount_reason": mount.reason,
        "status": mount.status,
        "content_preview": mount.content_preview,
    }
    for name in sorted(mount.target_instance_key, key=str):
        document[media_business_key_property(str(name))] = str(
            mount.target_instance_key[name]
        )

    resource_id = str(resource["id"])
    _delete_document(client, resource_id, document_id)
    _request_json(
        client,
        "POST",
        f"/api/vega-backend/v1/resources/{quote(resource_id, safe='')}/data",
        document,
        extra_headers={"x-http-method-override": "POST"},
    )
    return document_id


def remove_deleted_instance_media(mount: InstanceMount, client: httpx.Client) -> None:
    if mount.media_instance_id:
        _delete_document(
            client,
            media_resource_id(mount.target_kn_id),
            mount.media_instance_id,
            internal=True,
        )


def _delete_document(
    client: httpx.Client,
    resource_id: str,
    document_id: str,
    *,
    internal: bool = False,
) -> None:
    prefix = "/api/vega-backend/in/v1" if internal else "/api/vega-backend/v1"
    response = client.request(
        "POST",
        f"{prefix}/resources/{quote(resource_id, safe='')}/data",
        headers={"x-http-method-override": "DELETE"},
        json={
            "filter_condition": {
                "field": "id",
                "operation": "in",
                "value": [document_id],
            }
        },
    )
    if response.status_code not in {200, 204, 404}:
        raise GatewayRequestError(
            f"删除旧媒体实例失败（HTTP {response.status_code}）：{response.text[:300]}"
        )


def _resource_schema(object_type: dict[str, Any]) -> list[dict[str, Any]]:
    fields = [
        {
            "name": "id",
            "display_name": "ID",
            "type": "string",
            "description": "",
            "original_name": "id",
            "features": [],
            "attributes": {},
        }
    ]
    seen = {"id"}
    for property_item in object_type.get("data_properties", []):
        if not isinstance(property_item, dict):
            continue
        name = str(property_item.get("name") or "").strip()
        if not name or name in seen:
            continue
        seen.add(name)
        property_type = str(property_item.get("type") or "string")
        if property_type not in {
            "integer",
            "float",
            "decimal",
            "boolean",
            "datetime",
            "date",
            "timestamp",
            "json",
            "text",
            "keyword",
        }:
            property_type = "string"
        fields.append(
            {
                "name": name,
                "display_name": str(
                    property_item.get("display_name") or name
                ),
                "type": property_type,
                "description": str(property_item.get("comment") or ""),
                "original_name": name,
                "features": [],
                "attributes": {},
            }
        )
    return fields


def _writable_object_type(object_type: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": object_type.get("id") or MEDIA_EVIDENCE_OBJECT_TYPE_ID,
        "name": object_type.get("name") or MEDIA_EVIDENCE_OBJECT_TYPE_NAME,
        "primary_keys": object_type.get("primary_keys") or ["evidence_id"],
        "display_key": object_type.get("display_key") or "title",
        "data_properties": [
            dict(item)
            for item in object_type.get("data_properties", [])
            if isinstance(item, dict)
        ],
        "logic_properties": [
            dict(item)
            for item in object_type.get("logic_properties", [])
            if isinstance(item, dict)
        ],
        "tags": object_type.get("tags") or [],
        "comment": object_type.get("comment") or "",
        **(
            {"data_source": object_type["data_source"]}
            if isinstance(object_type.get("data_source"), dict)
            else {}
        ),
    }


def _ensure_catalog(client: httpx.Client) -> None:
    path = (
        "/api/vega-backend/v1/catalogs/"
        f"{quote(MEDIA_EVIDENCE_CATALOG_ID, safe='')}"
    )
    existing = _get_optional_json(client, path)
    if existing is not None:
        return
    try:
        _request_json(
            client,
            "POST",
            "/api/vega-backend/v1/catalogs",
            {
                "id": MEDIA_EVIDENCE_CATALOG_ID,
                "name": MEDIA_EVIDENCE_CATALOG_ID,
                "tags": ["data-ingestion"],
                "description": "数据入库与智能构建共用的托管数据集目录",
                "enabled": True,
                "connector_type": "",
                "connector_config": {},
            },
        )
    except GatewayRequestError:
        if _get_optional_json(client, path) is None:
            raise


def _catalog_built_in(client: httpx.Client) -> bool:
    payload = _get_optional_json(
        client,
        "/api/vega-backend/v1/catalogs/"
        f"{quote(MEDIA_EVIDENCE_CATALOG_ID, safe='')}",
    )
    if payload is None:
        return False
    entry = _first_entry(payload)
    return bool(entry.get("built_in"))


def _object_types(
    client: httpx.Client,
    network_id: str,
) -> list[dict[str, Any]]:
    payload = _request_json(client, "GET", _object_types_path(network_id))
    entries = payload.get("entries") if isinstance(payload, dict) else None
    return [item for item in entries or [] if isinstance(item, dict)]


def _get_object_type(
    client: httpx.Client,
    network_id: str,
) -> dict[str, Any]:
    payload = _request_json(
        client,
        "GET",
        f"{_object_types_path(network_id)}/"
        f"{quote(MEDIA_EVIDENCE_OBJECT_TYPE_ID, safe='')}",
    )
    return _first_entry(payload)


def _relation_types(
    client: httpx.Client,
    network_id: str,
) -> list[dict[str, Any]]:
    payload = _request_json(
        client,
        "GET",
        f"{_relation_types_path(network_id)}?limit=200&offset=0",
    )
    entries = payload.get("entries") if isinstance(payload, dict) else None
    return [item for item in entries or [] if isinstance(item, dict)]


def _object_types_path(network_id: str) -> str:
    return (
        "/api/bkn-backend/v1/knowledge-networks/"
        f"{quote(network_id, safe='')}/object-types"
    )


def _relation_types_path(network_id: str) -> str:
    return (
        "/api/bkn-backend/v1/knowledge-networks/"
        f"{quote(network_id, safe='')}/relation-types"
    )


def _first_entry(payload: dict[str, Any]) -> dict[str, Any]:
    entries = payload.get("entries")
    if isinstance(entries, list) and entries and isinstance(entries[0], dict):
        return entries[0]
    entry = payload.get("entry")
    if isinstance(entry, dict):
        return entry
    return payload


def _get_optional_json(
    client: httpx.Client,
    path: str,
) -> dict[str, Any] | None:
    response = client.get(path)
    if response.status_code == 404:
        return None
    if not response.is_success:
        raise GatewayRequestError(
            f"GET {path} 失败（HTTP {response.status_code}）：{response.text[:300]}"
        )
    try:
        payload = response.json()
    except ValueError as error:
        raise GatewayRequestError(f"GET {path} 返回的 JSON 无效") from error
    if not isinstance(payload, dict):
        raise GatewayRequestError(f"GET {path} 返回值不是对象")
    return payload


def _request_json(
    client: httpx.Client,
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    *,
    extra_headers: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    response = client.request(
        method,
        path,
        json=body,
        headers=dict(extra_headers or {}),
    )
    if not response.is_success:
        raise GatewayRequestError(
            f"{method} {path} 失败（HTTP {response.status_code}）："
            f"{response.text[:500]}"
        )
    if not response.content:
        return {}
    try:
        payload = response.json()
    except ValueError as error:
        raise GatewayRequestError(f"{method} {path} 返回的 JSON 无效") from error
    if isinstance(payload, list):
        return {"entries": payload}
    if not isinstance(payload, dict):
        raise GatewayRequestError(f"{method} {path} 返回值不是对象")
    return payload


def _timestamp(value: Any) -> str:
    try:
        return value.isoformat()
    except AttributeError:
        return str(value or "")
