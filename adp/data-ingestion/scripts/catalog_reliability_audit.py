# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import httpx
from sqlalchemy import create_engine

from app.catalog_reliability import (
    apply_disable_actions,
    build_baseline_snapshot,
    build_reconciliation_dry_run,
)


def _load_json(path: str) -> Any:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _write_json(path: str, payload: Any) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="数据目录基线、dry-run 与受控失效资源禁用工具",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    snapshot_parser = subparsers.add_parser("snapshot")
    snapshot_parser.add_argument("--database-url", required=True)
    snapshot_parser.add_argument("--database-name", required=True)
    snapshot_parser.add_argument("--output", required=True)

    dry_run_parser = subparsers.add_parser("dry-run")
    dry_run_parser.add_argument("--snapshot", required=True)
    dry_run_parser.add_argument("--resources", required=True)
    dry_run_parser.add_argument("--output", required=True)
    dry_run_parser.add_argument("--discovery-incomplete", action="store_true")

    cleanup_parser = subparsers.add_parser("cleanup")
    cleanup_parser.add_argument("--report", required=True)
    cleanup_parser.add_argument("--gateway-url", required=True)
    cleanup_parser.add_argument("--access-token", required=True)
    cleanup_parser.add_argument("--apply", action="store_true")
    cleanup_parser.add_argument("--output", required=True)

    args = parser.parse_args()
    if args.command == "snapshot":
        engine = create_engine(args.database_url, pool_pre_ping=True)
        try:
            payload = build_baseline_snapshot(
                engine,
                database_name=args.database_name,
            )
        finally:
            engine.dispose()
        _write_json(args.output, payload)
        return
    if args.command == "dry-run":
        payload = build_reconciliation_dry_run(
            _load_json(args.snapshot),
            _load_json(args.resources),
            discovery_complete=not args.discovery_incomplete,
        )
        _write_json(args.output, payload)
        return

    report = _load_json(args.report)
    if not args.apply:
        _write_json(
            args.output,
            {
                "applied": False,
                "resource_ids": [
                    item.get("resource_id")
                    for item in report.get("actions") or []
                ],
            },
        )
        return
    with httpx.Client(
        base_url=args.gateway_url.rstrip("/"),
        headers={"Authorization": f"Bearer {args.access_token}"},
        timeout=30,
    ) as client:

        def disable(resource_id: str) -> None:
            response = client.post(
                f"/api/vega-backend/v1/resources/{resource_id}/disable"
            )
            response.raise_for_status()

        applied = apply_disable_actions(report, disable)
    _write_json(args.output, {"applied": True, "resource_ids": applied})


if __name__ == "__main__":
    main()
