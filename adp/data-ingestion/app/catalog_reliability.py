# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any

from sqlalchemy import inspect, text
from sqlalchemy.engine import Engine

from .models import SPACE_TABLE_NAMES


SYSTEM_SCHEMAS = {"information_schema", "mysql", "performance_schema", "sys"}


def resource_identity(
    resource: dict[str, Any],
    *,
    default_schema: str = "",
) -> tuple[str, str]:
    candidates = [
        str(resource.get(key) or "").strip()
        for key in (
            "source_identifier",
            "original_name",
            "name",
            "table_name",
        )
    ]
    for value in candidates:
        if not value:
            continue
        schema, table = value.rsplit(".", 1) if "." in value else (
            default_schema,
            value,
        )
        if table:
            return schema.strip(), table.strip()
    metadata = (
        resource.get("metadata")
        if isinstance(resource.get("metadata"), dict)
        else {}
    )
    return (
        str(metadata.get("schema") or resource.get("schema") or default_schema),
        str(metadata.get("table") or metadata.get("name") or ""),
    )


def build_baseline_snapshot(
    engine: Engine,
    *,
    database_name: str,
    internal_tables: Iterable[str] | None = None,
) -> dict[str, Any]:
    inspector = inspect(engine)
    schema_names = [
        item
        for item in inspector.get_schema_names()
        if item not in SYSTEM_SCHEMAS
    ]
    schemas: dict[str, dict[str, list[str]]] = {}
    for schema in schema_names:
        schemas[schema] = {
            "tables": sorted(inspector.get_table_names(schema=schema)),
            "views": sorted(inspector.get_view_names(schema=schema)),
        }
    internal = sorted(internal_tables or SPACE_TABLE_NAMES)
    internal_counts: dict[str, int] = {}
    if database_name in schemas:
        existing = set(schemas[database_name]["tables"])
        with engine.connect() as connection:
            for table in internal:
                if table not in existing:
                    continue
                count = connection.execute(
                    text(
                        f"SELECT COUNT(*) FROM "
                        f"{_quote_identifier(database_name)}."
                        f"{_quote_identifier(table)}"
                    )
                ).scalar_one()
                internal_counts[table] = int(count)
    return {
        "database": database_name,
        "schemas": schemas,
        "internal_tables": {
            "names": internal,
            "record_counts": internal_counts,
        },
    }


def build_reconciliation_dry_run(
    snapshot: dict[str, Any],
    resources: Iterable[dict[str, Any]],
    *,
    internal_tables: Iterable[str] | None = None,
    discovery_complete: bool = True,
) -> dict[str, Any]:
    schemas = (
        snapshot.get("schemas")
        if isinstance(snapshot.get("schemas"), dict)
        else {}
    )
    default_schema = str(snapshot.get("database") or "")
    internal = set(internal_tables or SPACE_TABLE_NAMES)
    categories: dict[str, list[dict[str, Any]]] = {
        "internal": [],
        "stale": [],
        "active": [],
        "unknown": [],
    }
    actions: list[dict[str, Any]] = []
    for resource in resources:
        if not isinstance(resource, dict):
            continue
        schema, table = resource_identity(
            resource,
            default_schema=default_schema,
        )
        item = {
            "id": str(resource.get("id") or ""),
            "name": str(resource.get("name") or table),
            "schema": schema,
            "table": table,
            "status": str(resource.get("status") or ""),
            "built_in": bool(resource.get("built_in")),
            "enabled": resource.get("enabled") is not False,
        }
        if table in internal:
            categories["internal"].append(item)
            category = "internal"
        elif not discovery_complete:
            categories["unknown"].append(item)
            continue
        elif schema not in schemas:
            categories["stale"].append(item)
            category = "stale"
        elif table not in {
            *schemas.get(schema, {}).get("tables", []),
            *schemas.get(schema, {}).get("views", []),
        }:
            categories["stale"].append(item)
            category = "stale"
        else:
            categories["active"].append(item)
            category = "active"
        if (
            category in {"internal", "stale"}
            and item["enabled"]
            and not item["built_in"]
            and item["id"]
        ):
            actions.append(
                {
                    "action": "disable_resource",
                    "resource_id": item["id"],
                    "reason": (
                        "internal_table"
                        if category == "internal"
                        else "physical_object_missing"
                    ),
                }
            )
    return {
        "database": default_schema,
        "discovery_complete": discovery_complete,
        "counts": {key: len(value) for key, value in categories.items()},
        "resources": categories,
        "actions": actions,
    }


def apply_disable_actions(
    dry_run: dict[str, Any],
    disable_resource: Callable[[str], None],
) -> list[str]:
    completed: list[str] = []
    for action in dry_run.get("actions") or []:
        if (
            not isinstance(action, dict)
            or action.get("action") != "disable_resource"
        ):
            continue
        resource_id = str(action.get("resource_id") or "").strip()
        if not resource_id:
            continue
        disable_resource(resource_id)
        completed.append(resource_id)
    return completed


def _quote_identifier(value: str) -> str:
    return "`" + value.replace("`", "``") + "`"
