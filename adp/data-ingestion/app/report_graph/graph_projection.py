from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from collections import Counter
import hashlib
import json
import os
import time
from typing import Any, Protocol
from urllib.parse import quote

import httpx
from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from ..config import (
    BKN_GATEWAY_URL,
    REPORT_GRAPH_OUTBOX_LEASE_SECONDS,
)
from ..models import utc_now
from .models import (
    Assertion,
    AssertionEvidence,
    Entity,
    EntityAlias,
    Evidence,
    GraphDeadLetter,
    GraphOutbox,
    GraphProjectionVersion,
    GraphSyncState,
    Predicate,
    Report,
    ReportChunk,
    ReportEvent,
    ReportVersion,
)
from ..query_safety import ordered_models


DEFAULT_BKN_NETWORK_ID = os.getenv(
    "REPORT_GRAPH_BKN_NETWORK_ID",
    "report_graph",
).strip()
DEFAULT_PROJECTION_CATALOG = os.getenv(
    "REPORT_GRAPH_PROJECTION_CATALOG",
    "report_graph_projection",
).strip()
DEFAULT_PROJECTION_OBJECT_TYPE = os.getenv(
    "REPORT_GRAPH_PROJECTION_OBJECT_TYPE",
    "report_graph_projection",
).strip()
MAX_RETRIES = 8
LIVE_PROJECTION_VERSION = "live"
OUTBOX_DEADLOCK_RETRIES = 3
OUTBOX_DEADLOCK_RETRY_BASE_SECONDS = 0.05
OUTBOX_MAX_CONSECUTIVE_FAILURES = 3
_RETRYABLE_MYSQL_ERROR_CODES = frozenset({1205, 1213})


def projection_resource_id(
    *,
    network_id: str,
    space_id: str,
    graph_id: str = "default",
    projection_version: str,
) -> str:
    identity = "\0".join(
        (
            network_id,
            space_id,
            graph_id or "default",
            projection_version or LIVE_PROJECTION_VERSION,
        )
    )
    suffix = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:12]
    return f"report_graph_projection_{suffix}"


def projection_storage_version(graph_id: str, version: str) -> str:
    """Return an internal projection key that cannot collide across graph libraries."""

    graph_id = graph_id or "default"
    version = version or LIVE_PROJECTION_VERSION
    if graph_id == "default" and version == LIVE_PROJECTION_VERSION:
        return LIVE_PROJECTION_VERSION
    suffix = hashlib.sha256("\0".join((graph_id, version)).encode("utf-8")).hexdigest()[
        :16
    ]
    return f"pv-{suffix}"


def active_projection_version(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
) -> GraphProjectionVersion | None:
    rows = ordered_models(
        db,
        select(GraphProjectionVersion).where(
            GraphProjectionVersion.space_id == space_id,
            GraphProjectionVersion.graph_id == graph_id,
            GraphProjectionVersion.status == "active",
        ),
        model=GraphProjectionVersion,
        order_by=(GraphProjectionVersion.activated_at.desc(),),
        limit=1,
    )
    return rows[0] if rows else None


def current_projection_version(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
) -> str:
    active = active_projection_version(db, space_id=space_id, graph_id=graph_id)
    if active is not None:
        return active.storage_version or projection_storage_version(
            graph_id,
            active.version,
        )
    return projection_storage_version(graph_id, LIVE_PROJECTION_VERSION)


class GraphProjectionError(RuntimeError):
    pass


class GraphProjectionAuthRequired(GraphProjectionError):
    pass


class GraphProjectionAdapter(Protocol):
    def upsert(
        self,
        *,
        aggregate_type: str,
        aggregate_id: str,
        operation: str,
        version: int,
        payload: dict[str, Any],
    ) -> None: ...

    def query_subgraph(
        self,
        *,
        space_id: str,
        entity_id: str,
        hops: int,
        max_nodes: int,
    ) -> dict[str, Any]: ...


class InMemoryGraphProjectionAdapter:
    """Deterministic adapter used by tests and local verification."""

    def __init__(self) -> None:
        self.documents: dict[tuple[str, str], dict[str, Any]] = {}
        self.failures: list[Exception] = []

    def upsert(
        self,
        *,
        aggregate_type: str,
        aggregate_id: str,
        operation: str,
        version: int,
        payload: dict[str, Any],
    ) -> None:
        if self.failures:
            raise self.failures.pop(0)
        current = self.documents.get((aggregate_type, aggregate_id))
        if current is not None and int(current["version"]) >= version:
            return
        self.documents[(aggregate_type, aggregate_id)] = {
            "aggregate_type": aggregate_type,
            "aggregate_id": aggregate_id,
            "operation": operation,
            "version": version,
            "payload": payload,
        }

    def query_subgraph(
        self,
        *,
        space_id: str,
        entity_id: str,
        hops: int,
        max_nodes: int,
    ) -> dict[str, Any]:
        selected = [
            item for item in self.documents.values() if item["operation"] != "delete"
        ]
        nodes = {
            item["aggregate_id"]: item["payload"]
            for item in selected
            if item["aggregate_type"] == "entity"
            and item["payload"].get("space_id") == space_id
        }
        edges = [
            item["payload"]
            for item in selected
            if item["aggregate_type"] == "assertion"
            and item["payload"].get("space_id") == space_id
        ]
        visible = {entity_id}
        frontier = {entity_id}
        for _ in range(max(1, min(3, hops))):
            neighbours = {
                value
                for edge in edges
                if edge.get("subject_entity_id") in frontier
                or edge.get("object_entity_id") in frontier
                for value in (
                    edge.get("subject_entity_id"),
                    edge.get("object_entity_id"),
                )
                if value and value not in visible
            }
            visible.update(neighbours)
            frontier = neighbours
            if len(visible) >= max_nodes:
                break
        visible = set(list(visible)[:max_nodes])
        return {
            "nodes": [
                {"id": key, **value} for key, value in nodes.items() if key in visible
            ],
            "edges": [
                edge
                for edge in edges
                if edge.get("subject_entity_id") in visible
                and edge.get("object_entity_id") in visible
            ],
            "truncated": len(visible) >= max_nodes,
        }


class BKNRestGraphProjectionAdapter:
    """Write the graph projection into the existing BKN/Vega gateway."""

    def __init__(
        self,
        *,
        gateway_url: str = BKN_GATEWAY_URL,
        network_id: str = DEFAULT_BKN_NETWORK_ID,
        catalog_id: str = DEFAULT_PROJECTION_CATALOG,
        object_type_id: str = DEFAULT_PROJECTION_OBJECT_TYPE,
        space_id: str = "",
        graph_id: str = "default",
        projection_version: str = LIVE_PROJECTION_VERSION,
        resource_id: str = "",
        access_token: str = "",
        client: httpx.Client | None = None,
    ) -> None:
        self.gateway_url = gateway_url.rstrip("/")
        self.network_id = network_id
        self.catalog_id = catalog_id
        self.object_type_id = object_type_id
        self.space_id = space_id
        self.graph_id = graph_id or "default"
        self.projection_version = projection_version or LIVE_PROJECTION_VERSION
        self.resource_id = resource_id or projection_resource_id(
            network_id=network_id,
            space_id=space_id,
            graph_id=self.graph_id,
            projection_version=self.projection_version,
        )
        self._client = client
        self._owned_client: httpx.Client | None = None
        self._schema_ready = False
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        if access_token.strip():
            headers["Authorization"] = f"Bearer {access_token.strip()}"
        self.headers = headers

    def _http_client(self) -> httpx.Client:
        if self._client is not None:
            return self._client
        if self._owned_client is None or self._owned_client.is_closed:
            self._owned_client = httpx.Client(
                base_url=self.gateway_url,
                headers=self.headers,
                timeout=httpx.Timeout(30, connect=5),
                follow_redirects=True,
            )
        return self._owned_client

    def close(self) -> None:
        if self._owned_client is not None:
            self._owned_client.close()
            self._owned_client = None

    def _request(
        self,
        method: str,
        path: str,
        **kwargs: Any,
    ) -> dict[str, Any]:
        client = self._http_client()
        response = client.request(method, path, **kwargs)
        if response.status_code == 404:
            raise FileNotFoundError(path)
        if response.status_code in {401, 403}:
            raise GraphProjectionAuthRequired(
                f"{method} {path} HTTP {response.status_code}: "
                f"{response.text[:500]}"
            )
        if response.is_error:
            raise GraphProjectionError(
                f"{method} {path} HTTP {response.status_code}: "
                f"{response.text[:500]}"
            )
        if not response.content:
            return {}
        payload = response.json()
        return payload if isinstance(payload, dict) else {"entries": payload}

    def _optional_get(self, path: str) -> dict[str, Any] | None:
        try:
            return self._request("GET", path)
        except FileNotFoundError:
            return None

    @property
    def _resource_path(self) -> str:
        return f"/api/vega-backend/v1/resources/{quote(self.resource_id, safe='')}"

    def _ensure_schema(self) -> None:
        if self._schema_ready:
            return
        catalog_path = (
            f"/api/vega-backend/v1/catalogs/{quote(self.catalog_id, safe='')}"
        )
        if self._optional_get(catalog_path) is None:
            try:
                self._request(
                    "POST",
                    "/api/vega-backend/v1/catalogs",
                    json={
                        "id": self.catalog_id,
                        "name": self.catalog_id,
                        "tags": ["report-graph"],
                        "description": "报文图谱事实源的可重建查询投影",
                        "enabled": True,
                        "connector_type": "",
                        "connector_config": {},
                    },
                )
            except GraphProjectionError:
                if self._optional_get(catalog_path) is None:
                    raise
        if self._optional_get(self._resource_path) is None:
            self._request(
                "POST",
                "/api/vega-backend/v1/resources",
                json={
                    "id": self.resource_id,
                    "catalog_id": self.catalog_id,
                    "built_in": False,
                    "category": "dataset",
                    "name": self.resource_id,
                    "description": "报文、实体、事件和断言图投影",
                    "enabled": True,
                    "status": "active",
                    "tags": ["report-graph", "projection"],
                    "schema_definition": self._resource_schema(),
                },
            )
        self._schema_ready = True

    def _resource_schema(self) -> list[dict[str, Any]]:
        return [
            {
                "name": name,
                "display_name": name,
                "type": data_type,
                "description": "",
                "original_name": name,
                "features": [],
                "attributes": {},
            }
            for name, data_type in (
                ("id", "string"),
                ("space_id", "string"),
                ("aggregate_type", "string"),
                ("aggregate_id", "string"),
                ("operation", "string"),
                ("version", "integer"),
                ("payload_json", "json"),
                ("payload_hash", "string"),
            )
        ]

    def upsert(
        self,
        *,
        aggregate_type: str,
        aggregate_id: str,
        operation: str,
        version: int,
        payload: dict[str, Any],
    ) -> None:
        self._ensure_schema()
        document_id = (
            f"rg_{aggregate_type}_{payload.get('space_id', 'space')}_"
            f"{payload.get('graph_id', self.graph_id)}_{aggregate_id}"
        )
        payload_hash = hashlib.sha256(
            json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        ).hexdigest()
        self._delete_document(document_id)
        self._request(
            "POST",
            f"{self._resource_path}/data",
            headers={"x-http-method-override": "POST"},
            json={
                "id": document_id,
                "space_id": str(payload.get("space_id") or ""),
                "aggregate_type": aggregate_type,
                "aggregate_id": aggregate_id,
                "operation": operation,
                "version": version,
                "payload_json": payload,
                "payload_hash": payload_hash,
            },
        )

    def _delete_document(self, document_id: str) -> None:
        try:
            self._request(
                "POST",
                f"{self._resource_path}/data",
                headers={"x-http-method-override": "DELETE"},
                json={
                    "filter_condition": {
                        "field": "id",
                        "operation": "in",
                        "value": [document_id],
                    }
                },
            )
        except FileNotFoundError:
            return

    def query_subgraph(
        self,
        *,
        space_id: str,
        entity_id: str,
        hops: int,
        max_nodes: int,
    ) -> dict[str, Any]:
        self._ensure_schema()
        result = self._request(
            "POST",
            f"{self._resource_path}/data",
            headers={"x-http-method-override": "GET"},
            json={
                "offset": 0,
                "limit": max(100, min(10000, max_nodes * 8)),
                "filter_condition": {
                    "operation": "eq",
                    "field": "space_id",
                    "value": space_id,
                },
                "output_fields": [
                    "id",
                    "aggregate_type",
                    "aggregate_id",
                    "operation",
                    "version",
                    "payload_json",
                ],
                "need_total": False,
            },
        )
        raw_entries = result.get("entries")
        entries = raw_entries if isinstance(raw_entries, list) else []
        nodes_by_id: dict[str, dict[str, Any]] = {}
        edges: list[dict[str, Any]] = []
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            payload = entry.get("payload_json")
            if isinstance(payload, str):
                try:
                    payload = json.loads(payload)
                except json.JSONDecodeError:
                    continue
            if not isinstance(payload, dict) or payload.get("deleted"):
                continue
            if str(payload.get("graph_id") or self.graph_id) != self.graph_id:
                continue
            aggregate_type = str(entry.get("aggregate_type") or "")
            if aggregate_type == "entity":
                node_id = str(payload.get("id") or "")
                if node_id:
                    nodes_by_id[node_id] = {
                        "id": node_id,
                        "kind": "entity",
                        "label": str(payload.get("canonical_name") or node_id),
                        "entity_type": str(payload.get("entity_type") or "Other"),
                        "status": str(payload.get("status") or "active"),
                        "confidence": float(payload.get("confidence") or 0.0),
                    }
            elif aggregate_type == "event":
                node_id = str(payload.get("id") or "")
                if node_id:
                    nodes_by_id[node_id] = {
                        "id": node_id,
                        "kind": "event",
                        "label": str(payload.get("title") or node_id),
                        "entity_type": "Event",
                        "status": "approved",
                        "confidence": 1.0,
                    }
                    for participant_id in payload.get("participant_entity_ids") or []:
                        edges.append(
                            {
                                "id": f"{node_id}:involves:{participant_id}",
                                "source": node_id,
                                "target": str(participant_id),
                                "label": "INVOLVES",
                                "predicate_id": "",
                                "assertion_id": "",
                                "event_id": node_id,
                                "kind": "event",
                                "occurred_at": payload.get("time_start"),
                                "valid_from": payload.get("time_start"),
                                "valid_to": payload.get("time_end"),
                                "modality": "actual",
                                "confidence": float(payload.get("confidence") or 1.0),
                                "status": "published",
                            }
                        )
            elif aggregate_type == "report":
                node_id = str(payload.get("id") or "")
                if node_id:
                    nodes_by_id[node_id] = {
                        "id": node_id,
                        "kind": "report",
                        "label": str(payload.get("title") or node_id),
                        "entity_type": "Report",
                        "status": str(payload.get("status") or "success"),
                        "confidence": 1.0,
                    }
            elif aggregate_type == "report_chunk":
                node_id = str(payload.get("id") or "")
                report_id = str(payload.get("report_id") or "")
                if node_id:
                    nodes_by_id[node_id] = {
                        "id": node_id,
                        "kind": "report_chunk",
                        "label": f"Chunk {payload.get('chunk_index', '')}",
                        "entity_type": "ReportChunk",
                        "status": "source",
                        "confidence": 1.0,
                    }
                    if report_id:
                        edges.append(
                            {
                                "id": f"{report_id}:contains:{node_id}",
                                "source": report_id,
                                "target": node_id,
                                "label": "CONTAINS",
                                "predicate_id": "",
                                "assertion_id": "",
                                "event_id": None,
                                "kind": "direct",
                                "occurred_at": None,
                                "valid_from": None,
                                "valid_to": None,
                                "modality": "actual",
                                "confidence": 1.0,
                                "status": "published",
                            }
                        )
            elif aggregate_type == "evidence":
                node_id = str(payload.get("id") or "")
                chunk_id = str(payload.get("chunk_id") or "")
                if node_id:
                    nodes_by_id[node_id] = {
                        "id": node_id,
                        "kind": "evidence",
                        "label": str(payload.get("quote") or node_id)[:80],
                        "entity_type": "Evidence",
                        "status": "source",
                        "confidence": 1.0,
                    }
                    if chunk_id:
                        edges.append(
                            {
                                "id": f"{chunk_id}:evidence:{node_id}",
                                "source": chunk_id,
                                "target": node_id,
                                "label": "EVIDENCE_FOR",
                                "predicate_id": "",
                                "assertion_id": "",
                                "event_id": None,
                                "kind": "direct",
                                "occurred_at": None,
                                "valid_from": None,
                                "valid_to": None,
                                "modality": "actual",
                                "confidence": 1.0,
                                "status": "published",
                            }
                        )
            elif aggregate_type == "alias":
                node_id = str(payload.get("id") or "")
                entity_id = str(payload.get("entity_id") or "")
                if node_id:
                    nodes_by_id[node_id] = {
                        "id": node_id,
                        "kind": "alias",
                        "label": str(payload.get("alias") or node_id),
                        "entity_type": "Alias",
                        "status": "approved",
                        "confidence": float(payload.get("confidence") or 1.0),
                    }
                    if entity_id:
                        edges.append(
                            {
                                "id": f"{entity_id}:alias:{node_id}",
                                "source": entity_id,
                                "target": node_id,
                                "label": "HAS_ALIAS",
                                "predicate_id": "",
                                "assertion_id": "",
                                "event_id": None,
                                "kind": "direct",
                                "occurred_at": None,
                                "valid_from": None,
                                "valid_to": None,
                                "modality": "actual",
                                "confidence": 1.0,
                                "status": "published",
                            }
                        )
            elif aggregate_type == "time_point":
                node_id = str(payload.get("id") or "")
                if node_id:
                    nodes_by_id[node_id] = {
                        "id": node_id,
                        "kind": "time",
                        "label": str(payload.get("time") or node_id),
                        "entity_type": "TimePoint",
                        "status": "published",
                        "confidence": 1.0,
                    }
            elif aggregate_type == "assertion":
                assertion_id = str(payload.get("id") or entry.get("id") or "")
                subject_id = str(payload.get("subject_entity_id") or "")
                object_id = str(payload.get("object_entity_id") or "")
                event_id = str(payload.get("event_id") or "")
                report_id = str(payload.get("report_id") or "")
                if assertion_id:
                    nodes_by_id[assertion_id] = {
                        "id": assertion_id,
                        "kind": "assertion",
                        "label": str(
                            payload.get("predicate_name")
                            or payload.get("predicate_id")
                            or assertion_id
                        ),
                        "entity_type": "Assertion",
                        "status": str(payload.get("status") or "published"),
                        "confidence": float(payload.get("confidence") or 0.0),
                    }
                edge_defaults = {
                    "predicate_id": str(payload.get("predicate_id") or ""),
                    "assertion_id": assertion_id,
                    "event_id": event_id or None,
                    "occurred_at": payload.get("occurred_at"),
                    "valid_from": payload.get("valid_from"),
                    "valid_to": payload.get("valid_to"),
                    "modality": str(payload.get("modality") or "actual"),
                    "confidence": float(payload.get("confidence") or 0.0),
                    "status": str(payload.get("status") or "published"),
                }
                if subject_id:
                    edges.append(
                        {
                            "id": f"{subject_id}:subject:{assertion_id}",
                            "source": subject_id,
                            "target": assertion_id,
                            "label": "SUBJECT",
                            "kind": "direct",
                            **edge_defaults,
                        }
                    )
                if object_id:
                    edges.append(
                        {
                            "id": f"{assertion_id}:object:{object_id}",
                            "source": assertion_id,
                            "target": object_id,
                            "label": "OBJECT",
                            "kind": "direct",
                            **edge_defaults,
                        }
                    )
                if event_id:
                    edges.append(
                        {
                            "id": f"{assertion_id}:event:{event_id}",
                            "source": assertion_id,
                            "target": event_id,
                            "label": "REFERS_TO_EVENT",
                            "kind": "event",
                            **edge_defaults,
                        }
                    )
                if report_id:
                    edges.append(
                        {
                            "id": f"{report_id}:assertion:{assertion_id}",
                            "source": report_id,
                            "target": assertion_id,
                            "label": "MAKES_ASSERTION",
                            "kind": "direct",
                            **edge_defaults,
                        }
                    )
                for evidence_id in payload.get("evidence_ids") or []:
                    edges.append(
                        {
                            "id": f"{assertion_id}:evidence:{evidence_id}",
                            "source": assertion_id,
                            "target": str(evidence_id),
                            "label": "SUPPORTED_BY",
                            "kind": "direct",
                            **edge_defaults,
                        }
                    )
                if payload.get("event_id"):
                    for time_id in payload.get("time_point_ids") or []:
                        edges.append(
                            {
                                "id": f"{payload['event_id']}:time:{time_id}",
                                "source": str(payload["event_id"]),
                                "target": str(time_id),
                                "label": "OCCURRED_AT",
                                "predicate_id": "",
                                "assertion_id": str(payload.get("id") or ""),
                                "event_id": payload.get("event_id"),
                                "kind": "event",
                                "occurred_at": payload.get("occurred_at"),
                                "valid_from": None,
                                "valid_to": None,
                                "modality": str(payload.get("modality") or "actual"),
                                "confidence": float(payload.get("confidence") or 0.0),
                                "status": str(payload.get("status") or "published"),
                            }
                        )
        selected = {entity_id}
        frontier = {entity_id}
        selected_edges: dict[str, dict[str, Any]] = {}
        for _ in range(max(1, min(3, hops))):
            queue = set(frontier)
            entity_neighbours: set[str] = set()
            while queue:
                node_id = queue.pop()
                for edge in edges:
                    source = edge.get("source")
                    target = edge.get("target")
                    if node_id not in {source, target}:
                        continue
                    selected_edges[str(edge["id"])] = edge
                    for value in (source, target):
                        if not value or value in selected:
                            continue
                        selected.add(value)
                        node = nodes_by_id.get(value)
                        if node is None or node.get("kind") == "entity":
                            entity_neighbours.add(value)
                        else:
                            queue.add(value)
            frontier = entity_neighbours
            if len(selected) >= max_nodes:
                break
        selected = set(list(selected)[:max_nodes])
        return {
            "root_entity_id": entity_id,
            "nodes": [
                node for node_id, node in nodes_by_id.items() if node_id in selected
            ],
            "edges": [
                edge
                for edge in selected_edges.values()
                if edge.get("source") in selected and edge.get("target") in selected
            ],
            "truncated": len(selected) >= max_nodes,
            "mode": "canonical",
            "projection": {
                "lag_seconds": 0.0,
                "failed": 0,
                "degraded": False,
            },
        }


@dataclass(frozen=True)
class OutboxProcessResult:
    processed: int
    succeeded: int
    skipped: int
    failed: int
    dead_lettered: int
    deferred: int = 0
    reason: str = ""


@dataclass(frozen=True)
class OutboxStatus:
    pending: int
    processing: int
    failed: int
    dead_letter: int
    synced: int
    lag_seconds: float
    dead_letter_count: int
    failure_details: list[dict[str, Any]]


def _json_safe(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(item) for item in value]
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def outbox_event(
    *,
    space_id: str,
    graph_id: str = "",
    projection_version: str = LIVE_PROJECTION_VERSION,
    aggregate_type: str,
    aggregate_id: str,
    operation: str,
    version: int,
    payload: dict[str, Any],
) -> GraphOutbox:
    payload = _json_safe(payload)
    graph_id = graph_id or str(payload.get("graph_id") or "") or "default"
    payload = {"graph_id": graph_id, **payload}
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    )
    return GraphOutbox(
        space_id=space_id,
        graph_id=graph_id,
        projection_version=projection_version or LIVE_PROJECTION_VERSION,
        aggregate_type=aggregate_type,
        aggregate_id=aggregate_id,
        operation=operation,
        version=version,
        payload={"space_id": space_id, **payload},
        payload_hash=hashlib.sha256(encoded.encode("utf-8")).hexdigest(),
        status="pending",
        next_retry_at=utc_now(),
    )


def _is_retryable_outbox_deadlock(error: Exception) -> bool:
    if not isinstance(error, OperationalError):
        return False
    original = getattr(error, "orig", error)
    code: int | None = None
    args = getattr(original, "args", ()) or ()
    if args:
        try:
            code = int(args[0])
        except (TypeError, ValueError):
            code = None
    if code in _RETRYABLE_MYSQL_ERROR_CODES:
        return True
    message = str(original).lower()
    return (
        "deadlock found when trying to get lock" in message
        or "lock wait timeout exceeded" in message
    )


def _release_retry_worker_leases(
    db: Session,
    *,
    space_id: str,
    projection_version: str,
    worker_ids: list[str],
    now: datetime,
) -> None:
    if not worker_ids:
        return
    db.execute(
        update(GraphOutbox)
        .where(
            GraphOutbox.space_id == space_id,
            GraphOutbox.projection_version == projection_version,
            GraphOutbox.status == "processing",
            GraphOutbox.locked_by.in_(worker_ids),
        )
        .values(
            status="failed",
            locked_by="",
            locked_at=None,
            last_error="Outbox worker retrying after database deadlock",
            next_retry_at=now,
        )
        .execution_options(synchronize_session=False)
    )
    db.commit()


def _process_outbox_once(
    db: Session,
    adapter: GraphProjectionAdapter,
    *,
    space_id: str,
    projection_version: str = LIVE_PROJECTION_VERSION,
    limit: int = 100,
    worker_id: str = "report-graph-worker",
    max_attempts: int = MAX_RETRIES,
) -> OutboxProcessResult:
    target_version = projection_version or LIVE_PROJECTION_VERSION
    adapter_version = str(getattr(adapter, "projection_version", "") or "")
    if adapter_version and adapter_version != target_version:
        raise ValueError("Outbox 目标投影版本与图适配器版本不一致")
    if (
        isinstance(adapter, BKNRestGraphProjectionAdapter)
        and not str(adapter.headers.get("Authorization") or "").strip()
    ):
        has_deferred = db.scalar(
            select(GraphOutbox.id)
            .where(
                GraphOutbox.space_id == space_id,
                GraphOutbox.projection_version == target_version,
                GraphOutbox.status.in_(("pending", "processing", "failed")),
            )
            .limit(1)
        )
        return OutboxProcessResult(
            processed=0,
            succeeded=0,
            skipped=0,
            failed=0,
            dead_lettered=0,
            deferred=1 if has_deferred else 0,
            reason="graph_projection_auth_required",
        )
    now = utc_now()
    stale_cutoff = now - timedelta(seconds=max(1, REPORT_GRAPH_OUTBOX_LEASE_SECONDS))
    stale_processing = and_(
        GraphOutbox.status == "processing",
        or_(
            GraphOutbox.locked_at.is_(None),
            GraphOutbox.locked_at < stale_cutoff,
        ),
    )
    claimable = or_(
        and_(
            GraphOutbox.status.in_(("pending", "failed")),
            or_due(now),
        ),
        stale_processing,
    )
    candidate_ids = list(
        db.scalars(
            select(GraphOutbox.id)
            .where(
                GraphOutbox.space_id == space_id,
                GraphOutbox.projection_version == target_version,
                claimable,
            )
            .order_by(GraphOutbox.created_at.asc(), GraphOutbox.id.asc())
            .limit(limit)
        ).all()
    )
    db.commit()
    succeeded = skipped = failed = dead_lettered = deferred = processed = 0
    consecutive_failures = 0
    batch_reason = ""
    for event_id in candidate_ids:
        claimed = db.execute(
            update(GraphOutbox)
            .where(
                GraphOutbox.id == event_id,
                GraphOutbox.space_id == space_id,
                GraphOutbox.projection_version == target_version,
                claimable,
            )
            .values(
                status="processing",
                locked_by=worker_id,
                locked_at=now,
                last_error="",
            )
            .execution_options(synchronize_session=False)
        )
        db.commit()
        if claimed.rowcount != 1:
            continue
        processed += 1
        event = db.get(GraphOutbox, event_id)
        if event is None:
            continue
        state = db.scalar(
            select(GraphSyncState)
            .where(
                GraphSyncState.space_id == event.space_id,
                GraphSyncState.projection_version == event.projection_version,
                GraphSyncState.aggregate_type == event.aggregate_type,
                GraphSyncState.aggregate_id == event.aggregate_id,
            )
            .limit(1)
        )
        if state is not None and state.synced_version >= event.version:
            event.status = "synced"
            event.processed_at = utc_now()
            event.locked_by = ""
            event.locked_at = None
            event.last_error = ""
            db.commit()
            skipped += 1
            consecutive_failures = 0
            continue
        try:
            adapter.upsert(
                aggregate_type=event.aggregate_type,
                aggregate_id=event.aggregate_id,
                operation=event.operation,
                version=event.version,
                payload=event.payload,
            )
            if state is None:
                state = GraphSyncState(
                    space_id=event.space_id,
                    graph_id=event.graph_id,
                    projection_version=event.projection_version,
                    aggregate_type=event.aggregate_type,
                    aggregate_id=event.aggregate_id,
                )
                db.add(state)
            state.synced_version = event.version
            state.payload_hash = event.payload_hash
            state.status = "synced"
            state.last_error = ""
            state.synced_at = utc_now()
            event.status = "synced"
            event.processed_at = utc_now()
            event.locked_by = ""
            event.locked_at = None
            event.last_error = ""
            mark_aggregate_synced(db, event)
            db.commit()
            succeeded += 1
            consecutive_failures = 0
        except GraphProjectionAuthRequired as error:
            db.rollback()
            event = db.get(GraphOutbox, event_id)
            if event is None:
                continue
            event.status = "pending"
            event.last_error = f"graph_projection_auth_required: {error}"
            event.next_retry_at = now
            event.locked_by = ""
            event.locked_at = None
            db.commit()
            deferred += 1
            batch_reason = "graph_projection_auth_required"
            # Every event uses the same gateway credential. Once it is
            # rejected, retrying the rest of the batch would only amplify
            # failed requests and leave rows with misleading retry errors.
            break
        except Exception as error:
            if _is_retryable_outbox_deadlock(error):
                raise
            db.rollback()
            event = db.get(GraphOutbox, event.id)
            if event is None:
                continue
            event.retry_count += 1
            event.last_error = f"{type(error).__name__}: {error}"
            if event.retry_count >= max_attempts:
                event.status = "dead"
                dead_letter = GraphDeadLetter(
                    space_id=event.space_id,
                    graph_id=event.graph_id,
                    projection_version=event.projection_version,
                    outbox_id=event.id,
                    aggregate_type=event.aggregate_type,
                    aggregate_id=event.aggregate_id,
                    version=event.version,
                    payload=event.payload,
                    error=event.last_error,
                    retry_count=event.retry_count,
                )
                db.add(dead_letter)
                dead_lettered += 1
            else:
                event.status = "failed"
                event.next_retry_at = utc_now() + timedelta(
                    seconds=min(3600, 2 ** min(event.retry_count, 10))
                )
            event.locked_by = ""
            event.locked_at = None
            if state is None:
                state = GraphSyncState(
                    space_id=event.space_id,
                    graph_id=event.graph_id,
                    projection_version=event.projection_version,
                    aggregate_type=event.aggregate_type,
                    aggregate_id=event.aggregate_id,
                )
                db.add(state)
            state.status = "dead" if event.status == "dead" else "failed"
            state.last_error = event.last_error
            mark_aggregate_failed(db, event)
            db.commit()
            failed += 1
            consecutive_failures += 1
            if consecutive_failures >= OUTBOX_MAX_CONSECUTIVE_FAILURES:
                batch_reason = "graph_projection_consecutive_failures"
                break
    return OutboxProcessResult(
        processed=processed,
        succeeded=succeeded,
        skipped=skipped,
        failed=failed,
        dead_lettered=dead_lettered,
        deferred=deferred,
        reason=batch_reason,
    )


def process_outbox(
    db: Session,
    adapter: GraphProjectionAdapter,
    *,
    space_id: str,
    projection_version: str = LIVE_PROJECTION_VERSION,
    limit: int = 100,
    worker_id: str = "report-graph-worker",
    max_attempts: int = MAX_RETRIES,
    deadlock_retries: int = OUTBOX_DEADLOCK_RETRIES,
) -> OutboxProcessResult:
    """Process projection events with bounded retries for MySQL deadlocks."""

    retries = max(0, int(deadlock_retries))
    workers_pending_release: list[str] = []
    for attempt in range(retries + 1):
        attempt_worker = (
            worker_id
            if attempt == 0
            else f"{worker_id}#retry{attempt}"[:128]
        )
        try:
            _release_retry_worker_leases(
                db,
                space_id=space_id,
                projection_version=projection_version or LIVE_PROJECTION_VERSION,
                worker_ids=workers_pending_release,
                now=utc_now(),
            )
            workers_pending_release.clear()
            return _process_outbox_once(
                db,
                adapter,
                space_id=space_id,
                projection_version=projection_version,
                limit=limit,
                worker_id=attempt_worker,
                max_attempts=max_attempts,
            )
        except Exception as error:
            db.rollback()
            if (
                not _is_retryable_outbox_deadlock(error)
                or attempt >= retries
            ):
                raise
            if attempt_worker not in workers_pending_release:
                workers_pending_release.append(attempt_worker)
            time.sleep(
                min(
                    1.0,
                    OUTBOX_DEADLOCK_RETRY_BASE_SECONDS * (2**attempt),
                )
            )
    raise RuntimeError("Outbox deadlock retry loop exited unexpectedly")


def or_due(now: datetime):
    return or_(
        GraphOutbox.next_retry_at.is_(None),
        GraphOutbox.next_retry_at <= now,
    )


def mark_aggregate_synced(db: Session, event: GraphOutbox) -> None:
    if event.aggregate_type == "entity":
        entity = db.get(Entity, event.aggregate_id)
        if entity is not None:
            entity.graph_sync_status = "synced"
    elif event.aggregate_type == "assertion":
        assertion = db.get(Assertion, event.aggregate_id)
        if assertion is not None:
            assertion.graph_sync_status = "synced"


def mark_aggregate_failed(db: Session, event: GraphOutbox) -> None:
    if event.aggregate_type == "entity":
        entity = db.get(Entity, event.aggregate_id)
        if entity is not None:
            entity.graph_sync_status = "failed"
    elif event.aggregate_type == "assertion":
        assertion = db.get(Assertion, event.aggregate_id)
        if assertion is not None:
            assertion.graph_sync_status = "failed"


def sync_status(
    db: Session,
    *,
    space_id: str,
    projection_version: str | None = None,
) -> OutboxStatus:
    filters = [GraphOutbox.space_id == space_id]
    if projection_version:
        filters.append(GraphOutbox.projection_version == projection_version)
    counts = {
        status: int(count or 0)
        for status, count in db.execute(
            select(GraphOutbox.status, func.count(GraphOutbox.id))
            .where(*filters)
            .group_by(GraphOutbox.status)
        ).all()
    }
    lag_filters = [
        *filters,
        GraphOutbox.status.in_(("pending", "processing", "failed")),
    ]
    oldest = db.scalar(select(func.min(GraphOutbox.created_at)).where(*lag_filters))
    lag = max(0.0, (datetime.now(UTC) - oldest).total_seconds()) if oldest else 0.0
    dead_filters = [
        GraphDeadLetter.space_id == space_id,
        GraphDeadLetter.replayed.is_(False),
    ]
    if projection_version:
        dead_filters.append(GraphDeadLetter.projection_version == projection_version)
    dead_letter_count = (
        db.scalar(select(func.count(GraphDeadLetter.id)).where(*dead_filters)) or 0
    )
    failure_details = [
        {
            "error": str(error or "未记录失败原因"),
            "aggregate_type": str(aggregate_type or ""),
            "operation": str(operation or ""),
            "count": int(count or 0),
            "oldest_at": oldest_at,
            "latest_at": latest_at,
        }
        for error, aggregate_type, operation, count, oldest_at, latest_at in db.execute(
            select(
                GraphOutbox.last_error,
                GraphOutbox.aggregate_type,
                GraphOutbox.operation,
                func.count(GraphOutbox.id),
                func.min(GraphOutbox.created_at),
                func.max(GraphOutbox.created_at),
            )
            .where(*filters, GraphOutbox.status == "failed")
            .group_by(
                GraphOutbox.last_error,
                GraphOutbox.aggregate_type,
                GraphOutbox.operation,
            )
            .order_by(func.count(GraphOutbox.id).desc())
            .limit(10)
        ).all()
    ]
    return OutboxStatus(
        pending=counts.get("pending", 0),
        processing=counts.get("processing", 0),
        failed=counts.get("failed", 0),
        dead_letter=counts.get("dead", 0),
        synced=counts.get("synced", 0),
        lag_seconds=round(lag, 1),
        dead_letter_count=int(dead_letter_count),
        failure_details=failure_details,
    )


def replay_dead_letter(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    dead_letter_id: str,
) -> GraphOutbox:
    dead_letter = db.get(GraphDeadLetter, dead_letter_id)
    if (
        dead_letter is None
        or dead_letter.space_id != space_id
        or dead_letter.graph_id != graph_id
    ):
        raise LookupError("死信不存在")
    outbox = db.get(GraphOutbox, dead_letter.outbox_id)
    if outbox is None:
        raise LookupError("对应 Outbox 记录不存在")
    target_version = current_projection_version(
        db,
        space_id=space_id,
        graph_id=graph_id,
    )
    replay_target = db.scalar(
        select(GraphOutbox)
        .where(
            GraphOutbox.space_id == space_id,
            GraphOutbox.graph_id == graph_id,
            GraphOutbox.projection_version == target_version,
            GraphOutbox.aggregate_type == dead_letter.aggregate_type,
            GraphOutbox.aggregate_id == dead_letter.aggregate_id,
            GraphOutbox.version == dead_letter.version,
        )
        .limit(1)
    )
    result = replay_target or outbox
    result.graph_id = graph_id
    result.projection_version = target_version
    result.operation = outbox.operation
    result.payload = outbox.payload
    result.payload_hash = outbox.payload_hash
    result.status = "pending"
    result.retry_count = 0
    result.next_retry_at = utc_now()
    result.locked_by = ""
    result.locked_at = None
    result.last_error = ""
    result.processed_at = None
    dead_letter.replayed = True
    dead_letter.replayed_at = utc_now()
    db.commit()
    db.refresh(result)
    return result


def reconcile(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    projection_version: str | None = None,
) -> dict[str, Any]:
    outbox_filters = [
        GraphOutbox.space_id == space_id,
        GraphOutbox.graph_id == graph_id,
        GraphOutbox.status == "synced",
    ]
    state_filters = [
        GraphSyncState.space_id == space_id,
        GraphSyncState.graph_id == graph_id,
    ]
    if projection_version:
        outbox_filters.append(GraphOutbox.projection_version == projection_version)
        state_filters.append(GraphSyncState.projection_version == projection_version)
    outbox_max_all = {
        (aggregate_type, aggregate_id): int(version or 0)
        for aggregate_type, aggregate_id, version in db.execute(
            select(
                GraphOutbox.aggregate_type,
                GraphOutbox.aggregate_id,
                func.max(GraphOutbox.version),
            )
            .where(
                *outbox_filters,
            )
            .group_by(
                GraphOutbox.aggregate_type,
                GraphOutbox.aggregate_id,
            )
        ).all()
    }
    state_values_all = {
        (item.aggregate_type, item.aggregate_id): item.synced_version
        for item in db.scalars(select(GraphSyncState).where(*state_filters)).all()
    }
    report_ids = list(
        db.scalars(
            select(Report.id).where(
                Report.space_id == space_id,
                Report.graph_id == graph_id,
                Report.deleted_at.is_(None),
            )
        ).all()
    )
    entity_ids = set(
        db.scalars(
            select(Entity.id).where(
                Entity.space_id == space_id,
                Entity.graph_id == graph_id,
                Entity.deleted_at.is_(None),
                Entity.status == "active",
                Entity.review_status == "approved",
            )
        ).all()
    )
    assertion_rows = list(
        db.scalars(
            select(Assertion).where(
                Assertion.space_id == space_id,
                Assertion.graph_id == graph_id,
                Assertion.deleted_at.is_(None),
                Assertion.status == "published",
            )
        ).all()
    )
    assertion_ids = {item.id for item in assertion_rows}
    event_ids = set(
        db.scalars(
            select(ReportEvent.id).where(
                ReportEvent.space_id == space_id,
                ReportEvent.graph_id == graph_id,
                ReportEvent.deleted_at.is_(None),
                ReportEvent.review_status == "approved",
            )
        ).all()
    )
    chunk_ids = set(
        db.scalars(
            select(ReportChunk.id).where(
                ReportChunk.space_id == space_id,
                ReportChunk.report_id.in_(report_ids),
            )
        ).all()
    )
    evidence_ids = set(
        db.scalars(
            select(Evidence.id).where(
                Evidence.space_id == space_id,
                Evidence.report_id.in_(report_ids),
            )
        ).all()
    )
    alias_ids = set(
        db.scalars(
            select(EntityAlias.id).where(
                EntityAlias.space_id == space_id,
                EntityAlias.graph_id == graph_id,
                EntityAlias.review_status == "approved",
                EntityAlias.entity_id.in_(entity_ids),
            )
        ).all()
    )
    time_ids = {
        hashlib.sha256(
            (
                f"{space_id}:{graph_id}:"
                f"{(item.occurred_at or item.valid_from).isoformat()}:"
                f"{item.time_granularity}"
            ).encode("utf-8")
        ).hexdigest()[:16]
        for item in assertion_rows
        if item.occurred_at or item.valid_from
    }
    expected_ids: dict[str, set[str]] = {
        "entity": entity_ids,
        "assertion": assertion_ids,
        "event": event_ids,
        "report": set(report_ids),
        "report_chunk": chunk_ids,
        "evidence": evidence_ids,
        "alias": alias_ids,
        "time_point": time_ids,
    }
    expected_counts = {
        aggregate_type: len(aggregate_ids)
        for aggregate_type, aggregate_ids in expected_ids.items()
    }
    outbox_max = {
        key: version
        for key, version in outbox_max_all.items()
        if key[1] in expected_ids.get(key[0], set())
    }
    state_values = {
        key: version
        for key, version in state_values_all.items()
        if key[1] in expected_ids.get(key[0], set())
    }
    outbox_counts = Counter(key[0] for key in outbox_max)
    graph_counts = Counter(key[0] for key in state_values)
    count_drift = {
        aggregate_type: {
            "relational": expected_counts.get(aggregate_type, 0),
            "outbox": outbox_counts.get(aggregate_type, 0),
            "graph": graph_counts.get(aggregate_type, 0),
        }
        for aggregate_type in expected_counts
        if (
            expected_counts.get(aggregate_type, 0)
            != outbox_counts.get(aggregate_type, 0)
            or expected_counts.get(aggregate_type, 0)
            != graph_counts.get(aggregate_type, 0)
        )
    }
    summary_digest = hashlib.sha256(
        json.dumps(
            {
                "relational": expected_counts,
                "outbox": dict(outbox_counts),
                "graph": dict(graph_counts),
            },
            ensure_ascii=False,
            sort_keys=True,
        ).encode("utf-8")
    ).hexdigest()
    drift = [
        {
            "aggregate_type": key[0],
            "aggregate_id": key[1],
            "outbox_version": version,
            "graph_version": state_values.get(key, 0),
        }
        for key, version in outbox_max.items()
        if state_values.get(key, 0) != version
    ]
    drift_count = len(drift) + len(count_drift)
    return {
        "space_id": space_id,
        "graph_id": graph_id,
        "projection_version": projection_version,
        "outbox_aggregates": len(outbox_max),
        "graph_aggregates": len(state_values),
        "drift_count": drift_count,
        "drift": drift[:200],
        "row_drift_count": len(drift),
        "count_drift_count": len(count_drift),
        "relational_counts": expected_counts,
        "outbox_counts": dict(outbox_counts),
        "graph_counts": dict(graph_counts),
        "count_drift": count_drift,
        "summary_digest": summary_digest,
        "historical_outbox_ignored": len(outbox_max_all) - len(outbox_max),
        "historical_graph_ignored": len(state_values_all) - len(state_values),
        "consistent": drift_count == 0,
    }


def rebuild_projection(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    projection_version: str,
) -> GraphProjectionVersion:
    existing = db.scalar(
        select(GraphProjectionVersion.id)
        .where(
            GraphProjectionVersion.space_id == space_id,
            GraphProjectionVersion.graph_id == graph_id,
            GraphProjectionVersion.version == projection_version,
        )
        .limit(1)
    )
    if existing is not None:
        raise ValueError("该投影版本已存在，请使用新的版本号")
    run = GraphProjectionVersion(
        space_id=space_id,
        graph_id=graph_id,
        version=projection_version,
        storage_version=projection_storage_version(graph_id, projection_version),
        resource_id=projection_resource_id(
            network_id=DEFAULT_BKN_NETWORK_ID,
            space_id=space_id,
            graph_id=graph_id,
            projection_version=projection_version,
        ),
        status="building",
    )
    db.add(run)
    db.flush()
    storage_version = run.storage_version
    entities = list(
        db.scalars(
            select(Entity).where(
                Entity.space_id == space_id,
                Entity.graph_id == graph_id,
                Entity.deleted_at.is_(None),
                Entity.status == "active",
                Entity.review_status == "approved",
            )
        ).all()
    )
    assertions = list(
        db.scalars(
            select(Assertion).where(
                Assertion.space_id == space_id,
                Assertion.graph_id == graph_id,
                Assertion.deleted_at.is_(None),
                Assertion.status == "published",
                Assertion.confidence >= 0.72,
            )
        ).all()
    )
    events = list(
        db.scalars(
            select(ReportEvent).where(
                ReportEvent.space_id == space_id,
                ReportEvent.graph_id == graph_id,
                ReportEvent.deleted_at.is_(None),
                ReportEvent.review_status == "approved",
            )
        ).all()
    )
    reports = list(
        db.scalars(
            select(Report).where(
                Report.space_id == space_id,
                Report.graph_id == graph_id,
                Report.deleted_at.is_(None),
            )
        ).all()
    )
    report_ids = [report.id for report in reports]
    chunks = list(
        db.scalars(
            select(ReportChunk).where(
                ReportChunk.space_id == space_id,
                ReportChunk.report_id.in_(report_ids),
            )
        ).all()
    )
    evidence_items = list(
        db.scalars(
            select(Evidence).where(
                Evidence.space_id == space_id,
                Evidence.report_id.in_(report_ids),
            )
        ).all()
    )
    aliases = list(
        db.scalars(
            select(EntityAlias).where(
                EntityAlias.space_id == space_id,
                EntityAlias.graph_id == graph_id,
                EntityAlias.review_status == "approved",
            )
        ).all()
    )
    version_numbers = {
        item.id: item.version_number
        for item in db.scalars(
            select(ReportVersion).where(
                ReportVersion.report_id.in_([report.id for report in reports])
            )
        ).all()
    }
    for entity in entities:
        _stage_rebuild_event(
            db,
            outbox_event(
                space_id=space_id,
                projection_version=storage_version,
                aggregate_type="entity",
                aggregate_id=entity.id,
                operation="upsert",
                version=entity.version,
                payload=entity_projection_payload(entity),
            ),
        )
    for assertion in assertions:
        predicate = db.get(Predicate, assertion.predicate_id)
        report_version = db.get(ReportVersion, assertion.report_version_id)
        evidence_ids = list(
            db.scalars(
                select(AssertionEvidence.evidence_id)
                .where(AssertionEvidence.assertion_id == assertion.id)
                .order_by(AssertionEvidence.evidence_id.asc())
            ).all()
        )
        _stage_rebuild_event(
            db,
            outbox_event(
                space_id=space_id,
                projection_version=storage_version,
                aggregate_type="assertion",
                aggregate_id=assertion.id,
                operation="upsert",
                version=assertion.version,
                payload=assertion_projection_payload(
                    assertion,
                    predicate_name=predicate.canonical_name if predicate else "",
                    report_id=report_version.report_id if report_version else "",
                    evidence_ids=evidence_ids,
                ),
            ),
        )
    for event in events:
        _stage_rebuild_event(
            db,
            outbox_event(
                space_id=space_id,
                projection_version=storage_version,
                aggregate_type="event",
                aggregate_id=event.id,
                operation="upsert",
                version=event.version,
                payload={
                    "space_id": space_id,
                    "graph_id": event.graph_id,
                    "id": event.id,
                    "event_type": event.event_type,
                    "title": event.title,
                    "time_start": event.time_start,
                    "time_end": event.time_end,
                    "location_entity_id": event.location_entity_id,
                    "participants": event.participant_entity_ids or [],
                    "participant_entity_ids": event.participant_entity_ids or [],
                    "confidence": event.confidence,
                },
            ),
        )
    for report in reports:
        _stage_rebuild_event(
            db,
            outbox_event(
                space_id=space_id,
                projection_version=storage_version,
                aggregate_type="report",
                aggregate_id=report.id,
                operation="upsert",
                version=version_numbers.get(report.current_version_id, 1),
                payload=report_projection_payload(
                    report,
                    version_number=version_numbers.get(
                        report.current_version_id,
                        1,
                    ),
                ),
            ),
        )
    for chunk in chunks:
        _stage_rebuild_event(
            db,
            outbox_event(
                space_id=space_id,
                projection_version=storage_version,
                aggregate_type="report_chunk",
                aggregate_id=chunk.id,
                operation="upsert",
                version=1,
                payload=chunk_projection_payload(chunk, graph_id=graph_id),
            ),
        )
    for item in evidence_items:
        _stage_rebuild_event(
            db,
            outbox_event(
                space_id=space_id,
                projection_version=storage_version,
                aggregate_type="evidence",
                aggregate_id=item.id,
                operation="upsert",
                version=1,
                payload=evidence_projection_payload(item, graph_id=graph_id),
            ),
        )
    for alias in aliases:
        _stage_rebuild_event(
            db,
            outbox_event(
                space_id=space_id,
                projection_version=storage_version,
                aggregate_type="alias",
                aggregate_id=alias.id,
                operation="upsert",
                version=1,
                payload=alias_projection_payload(alias),
            ),
        )
    time_points: dict[str, tuple[datetime, str, str]] = {}
    for assertion in assertions:
        value = assertion.occurred_at or assertion.valid_from
        if value is None:
            continue
        time_id = hashlib.sha256(
            (
                f"{space_id}:{assertion.graph_id}:{value.isoformat()}:"
                f"{assertion.time_granularity}"
            ).encode("utf-8")
        ).hexdigest()[:16]
        time_points[time_id] = (
            value,
            assertion.time_granularity,
            assertion.graph_id,
        )
    for time_id, (value, granularity, graph_id) in time_points.items():
        _stage_rebuild_event(
            db,
            outbox_event(
                space_id=space_id,
                projection_version=storage_version,
                aggregate_type="time_point",
                aggregate_id=time_id,
                operation="upsert",
                version=1,
                payload=time_point_projection_payload(
                    space_id=space_id,
                    graph_id=graph_id,
                    time_id=time_id,
                    value=value,
                    granularity=granularity,
                ),
            ),
        )
    run.summary = {
        "entities": len(entities),
        "assertions": len(assertions),
        "events": len(events),
        "reports": len(reports),
        "chunks": len(chunks),
        "evidence": len(evidence_items),
        "aliases": len(aliases),
        "time_points": len(time_points),
        "projection_version": projection_version,
        "graph_id": graph_id,
        "storage_version": storage_version,
    }
    run.status = "staged"
    run.finished_at = utc_now()
    db.commit()
    db.refresh(run)
    return run


def activate_projection_version(
    db: Session,
    *,
    space_id: str,
    projection_id: str,
    graph_id: str = "",
    rollback: bool = False,
) -> GraphProjectionVersion:
    target = db.get(GraphProjectionVersion, projection_id)
    if (
        target is None
        or target.space_id != space_id
        or (graph_id and target.graph_id != graph_id)
    ):
        raise LookupError("投影版本不存在")
    if target.status not in {"ready", "inactive", "rolled_back"}:
        raise ValueError("投影版本尚未完成或当前不可切换")
    if not target.resource_id:
        target.resource_id = projection_resource_id(
            network_id=DEFAULT_BKN_NETWORK_ID,
            space_id=space_id,
            graph_id=target.graph_id,
            projection_version=target.version,
        )
    if not target.storage_version:
        target.storage_version = projection_storage_version(
            target.graph_id,
            target.version,
        )
    for item in db.scalars(
        select(GraphProjectionVersion).where(
            GraphProjectionVersion.space_id == space_id,
            GraphProjectionVersion.graph_id == target.graph_id,
            GraphProjectionVersion.id != target.id,
            GraphProjectionVersion.status == "active",
        )
    ).all():
        item.status = "rolled_back" if rollback else "inactive"
    db.execute(
        update(GraphOutbox)
        .where(
            GraphOutbox.space_id == space_id,
            GraphOutbox.graph_id == target.graph_id,
            GraphOutbox.projection_version != target.storage_version,
            GraphOutbox.status.in_(("pending", "processing", "failed")),
        )
        .values(
            status="cancelled",
            locked_by="",
            locked_at=None,
            next_retry_at=None,
            last_error=(
                f"superseded by projection version {target.version} "
                f"for graph {target.graph_id}"
            ),
        )
        .execution_options(synchronize_session=False)
    )
    target.status = "active"
    target.activated_at = utc_now()
    db.commit()
    db.refresh(target)
    return target


def stage_projection_delta(
    db: Session,
    *,
    space_id: str,
    graph_id: str = "default",
    projection_version: str,
    since: datetime,
) -> int:
    events = ordered_models(
        db,
        select(GraphOutbox).where(
            GraphOutbox.space_id == space_id,
            GraphOutbox.projection_version != projection_version,
            GraphOutbox.graph_id == graph_id,
            GraphOutbox.status != "cancelled",
            GraphOutbox.created_at >= since,
        ),
        model=GraphOutbox,
        order_by=(
            GraphOutbox.created_at.desc(),
            GraphOutbox.version.desc(),
        ),
    )
    staged = 0
    seen: set[tuple[str, str]] = set()
    for event in events:
        identity = (event.aggregate_type, event.aggregate_id)
        if identity in seen:
            continue
        seen.add(identity)
        _stage_rebuild_event(
            db,
            outbox_event(
                space_id=space_id,
                graph_id=event.graph_id,
                projection_version=projection_version,
                aggregate_type=event.aggregate_type,
                aggregate_id=event.aggregate_id,
                operation=event.operation,
                version=event.version,
                payload=event.payload,
            ),
        )
        staged += 1
    db.commit()
    return staged


def _stage_rebuild_event(db: Session, candidate: GraphOutbox) -> None:
    existing = db.scalar(
        select(GraphOutbox)
        .where(
            GraphOutbox.space_id == candidate.space_id,
            GraphOutbox.projection_version == candidate.projection_version,
            GraphOutbox.aggregate_type == candidate.aggregate_type,
            GraphOutbox.aggregate_id == candidate.aggregate_id,
            GraphOutbox.version == candidate.version,
        )
        .limit(1)
    )
    if existing is None:
        db.add(candidate)
        outbox = candidate
    else:
        existing.operation = candidate.operation
        existing.payload = candidate.payload
        existing.payload_hash = candidate.payload_hash
        existing.status = "pending"
        existing.retry_count = 0
        existing.next_retry_at = utc_now()
        existing.locked_by = ""
        existing.locked_at = None
        existing.last_error = ""
        existing.processed_at = None
        outbox = existing
    state = db.scalar(
        select(GraphSyncState)
        .where(
            GraphSyncState.space_id == outbox.space_id,
            GraphSyncState.graph_id == outbox.graph_id,
            GraphSyncState.projection_version == outbox.projection_version,
            GraphSyncState.aggregate_type == outbox.aggregate_type,
            GraphSyncState.aggregate_id == outbox.aggregate_id,
        )
        .limit(1)
    )
    if state is not None:
        state.synced_version = 0
        state.status = "pending"


def entity_projection_payload(entity: Entity) -> dict[str, Any]:
    return {
        "space_id": entity.space_id,
        "graph_id": entity.graph_id,
        "id": entity.id,
        "kind": "entity",
        "entity_type": entity.entity_type,
        "canonical_name": entity.canonical_name,
        "attributes": entity.attributes_json or {},
        "confidence": entity.confidence,
        "status": entity.status,
    }


def report_projection_payload(
    report: Report,
    *,
    version_number: int,
) -> dict[str, Any]:
    return {
        "space_id": report.space_id,
        "graph_id": report.graph_id,
        "id": report.id,
        "kind": "report",
        "title": report.title,
        "report_type": report.report_type,
        "version_number": version_number,
        "issued_at": report.issued_at,
        "classification": report.classification,
        "security_scope": report.security_scope,
        "status": report.parse_status,
    }


def chunk_projection_payload(
    chunk: ReportChunk,
    *,
    graph_id: str = "default",
) -> dict[str, Any]:
    return {
        "space_id": chunk.space_id,
        "graph_id": graph_id,
        "id": chunk.id,
        "kind": "report_chunk",
        "report_id": chunk.report_id,
        "chunk_index": chunk.chunk_index,
        "page_start": chunk.page_start,
        "page_end": chunk.page_end,
        "char_start": chunk.char_start,
        "char_end": chunk.char_end,
        "text": chunk.text,
    }


def evidence_projection_payload(
    evidence: Evidence,
    *,
    graph_id: str = "default",
) -> dict[str, Any]:
    return {
        "space_id": evidence.space_id,
        "graph_id": graph_id,
        "id": evidence.id,
        "kind": "evidence",
        "report_id": evidence.report_id,
        "chunk_id": evidence.chunk_id,
        "page_number": evidence.page_number,
        "paragraph_number": evidence.paragraph_number,
        "char_start": evidence.char_start,
        "char_end": evidence.char_end,
        "quote": evidence.quote,
    }


def alias_projection_payload(alias: EntityAlias) -> dict[str, Any]:
    return {
        "space_id": alias.space_id,
        "graph_id": alias.graph_id,
        "id": alias.id,
        "kind": "alias",
        "entity_id": alias.entity_id,
        "alias": alias.alias,
        "alias_type": alias.alias_type,
        "scope": alias.scope,
        "confidence": alias.confidence,
    }


def time_point_projection_payload(
    *,
    space_id: str,
    graph_id: str,
    time_id: str,
    value: datetime,
    granularity: str,
) -> dict[str, Any]:
    return {
        "space_id": space_id,
        "graph_id": graph_id,
        "id": time_id,
        "kind": "time_point",
        "time": value,
        "granularity": granularity,
    }


def assertion_projection_payload(
    assertion: Assertion,
    *,
    predicate_name: str = "",
    report_id: str = "",
    evidence_ids: list[str] | None = None,
) -> dict[str, Any]:
    time_value = assertion.occurred_at or assertion.valid_from
    time_id = (
        hashlib.sha256(
            (
                f"{assertion.space_id}:{assertion.graph_id}:{time_value.isoformat()}:"
                f"{assertion.time_granularity}"
            ).encode("utf-8")
        ).hexdigest()[:16]
        if time_value is not None
        else ""
    )
    return {
        "space_id": assertion.space_id,
        "graph_id": assertion.graph_id,
        "id": assertion.id,
        "kind": "assertion",
        "report_id": report_id,
        "report_version_id": assertion.report_version_id,
        "subject_entity_id": assertion.subject_entity_id,
        "predicate_id": assertion.predicate_id,
        "predicate_name": predicate_name,
        "object_entity_id": assertion.object_entity_id,
        "event_id": assertion.event_id,
        "occurred_at": assertion.occurred_at,
        "valid_from": assertion.valid_from,
        "valid_to": assertion.valid_to,
        "validity_state": assertion.validity_state,
        "time_precision": assertion.time_precision,
        "asserted_at": assertion.asserted_at,
        "superseded_at": assertion.superseded_at,
        "revision_no": assertion.revision_no,
        "modality": assertion.modality,
        "source_stance": assertion.source_stance,
        "confidence": assertion.confidence,
        "credibility": assertion.credibility,
        "status": assertion.status,
        "evidence_count": assertion.evidence_count,
        "support_count": assertion.support_count,
        "contradict_count": assertion.contradict_count,
        "fact_key": assertion.fact_key,
        "evidence_ids": evidence_ids or [],
        "version": assertion.version,
        "time_point_ids": [time_id] if time_id else [],
    }
