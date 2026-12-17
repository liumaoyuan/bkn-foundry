# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import statistics
import time
from typing import Any

import httpx


def _shooting_csv(*, batch_index: int, rows: int) -> bytes:
    header = "Announce,AnnounceNo,Unit,Date,Start,End,Coords,Height"
    start = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(days=batch_index % 300)
    lines = [header]
    for index in range(rows):
        date = start + timedelta(days=index)
        jitter = (((batch_index + index) % 7) - 3) * 0.000002
        polygon = (
            f"[[{119.2 + jitter:.5f},22.8],[119.3,22.8],"
            f"[119.3,22.7],[{119.2 + jitter:.5f},22.7]]"
        )
        lines.append(
            f"实弹射击,R-{batch_index}-{index},海军司令部,"
            f"{date:%Y-%m-%d},000000,060000,"
            f'"{polygon}",25000呎'
        )
    return ("\n".join(lines) + "\n").encode("utf-8")


def _percentile(values: list[float], percentile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, round(len(ordered) * percentile) - 1))
    return round(ordered[index], 3)


def _auth_headers(args: argparse.Namespace) -> dict[str, str]:
    return {
        "x-data-ingestion-space": args.space_id,
        "x-data-ingestion-internal-token": args.internal_token,
        "x-data-ingestion-actor-subject": args.actor_subject,
        "x-data-ingestion-actor-admin": "true",
        "x-data-ingestion-actor-roles": "admin",
        "x-data-ingestion-actor-permissions": "*",
    }


def _create_graph(client: httpx.Client, args: argparse.Namespace, name: str) -> str:
    response = client.post(
        "/api/report-graph/graph-collections",
        headers=_auth_headers(args),
        json={"name": name, "description": "load test graph"},
    )
    response.raise_for_status()
    return str(response.json()["id"])


def main() -> None:
    parser = argparse.ArgumentParser(
        description="数据入库/报文抽取批量压测工具（固定输入、可重复）",
    )
    parser.add_argument("--base-url", default="http://127.0.0.1:18000")
    parser.add_argument("--internal-token", required=True)
    parser.add_argument("--actor-subject", default="benchmark:operator")
    parser.add_argument("--space-id", default="default")
    parser.add_argument("--graph-id", action="append", default=[])
    parser.add_argument("--create-graphs", type=int, default=0)
    parser.add_argument("--files-per-graph", type=int, default=20)
    parser.add_argument("--batch-size", type=int, default=20)
    parser.add_argument("--region-rows", type=int, default=8)
    parser.add_argument("--timeout-seconds", type=int, default=900)
    parser.add_argument("--output", default="")
    args = parser.parse_args()

    with httpx.Client(base_url=args.base_url.rstrip("/"), timeout=120) as client:
        graph_ids = list(args.graph_id)
        for index in range(args.create_graphs):
            graph_ids.append(
                _create_graph(
                    client,
                    args,
                    f"load-test-{datetime.now().strftime('%Y%m%d-%H%M%S')}-{index}",
                )
            )
        if not graph_ids:
            catalog = client.get(
                "/api/report-graph/graph-collections",
                headers=_auth_headers(args),
            )
            catalog.raise_for_status()
            active = [
                item
                for item in catalog.json()
                if item.get("status") == "active"
            ]
            if not active:
                raise SystemExit("没有可用图谱，请传入 --graph-id 或 --create-graphs")
            graph_ids = [str(active[0]["id"])]

        run_ids: list[str] = []
        run_ids_by_graph: dict[str, set[str]] = {}
        batch_ids: list[str] = []
        started = time.perf_counter()
        for graph_id in graph_ids:
            for batch_start in range(0, args.files_per_graph, args.batch_size):
                batch_count = min(args.batch_size, args.files_per_graph - batch_start)
                files = [
                    (
                        "files",
                        (
                            f"load-{graph_id}-{batch_start + index:03d}.csv",
                            _shooting_csv(
                                batch_index=batch_start + index,
                                rows=args.region_rows,
                            ),
                            "text/csv",
                        ),
                    )
                    for index in range(batch_count)
                ]
                response = client.post(
                    "/api/data-assets/report-extraction-batches",
                    headers=_auth_headers(args),
                    data={"graph_id": graph_id, "rule_profile_id": ""},
                    files=files,
                )
                response.raise_for_status()
                payload = response.json()
                batch_ids.append(str(payload.get("batch_id") or ""))
                batch_run_ids = {
                    str(item["run_id"])
                    for item in payload.get("items") or []
                    if item.get("run_id")
                }
                run_ids.extend(sorted(batch_run_ids))
                run_ids_by_graph.setdefault(graph_id, set()).update(batch_run_ids)

        api_latencies_ms: list[float] = []
        max_threads_running = 0
        max_connections = 0
        deadline = time.monotonic() + args.timeout_seconds
        terminal: set[str] = set()
        run_snapshots: dict[str, dict[str, Any]] = {}
        while run_ids and time.monotonic() < deadline:
            query_started = time.perf_counter()
            for graph_id in graph_ids:
                headers = {
                    **_auth_headers(args),
                    "x-data-ingestion-graph": graph_id,
                }
                overview = client.get(
                    "/api/report-graph/graph-overview",
                    headers=headers,
                    params={"page": 1, "page_size": 50},
                )
                overview.raise_for_status()
                api_latencies_ms.append((time.perf_counter() - query_started) * 1000)
            metrics = client.get(
                "/api/metrics",
                headers=_auth_headers(args),
            )
            if metrics.is_success:
                database = metrics.json().get("database") or {}
                max_threads_running = max(
                    max_threads_running,
                    int(database.get("threads_running") or 0),
                )
                max_connections = max(
                    max_connections,
                    int(database.get("connections") or 0),
                )
            for graph_id, graph_run_ids in run_ids_by_graph.items():
                page = client.get(
                    "/api/report-graph/reports",
                    headers={
                        **_auth_headers(args),
                        "x-data-ingestion-graph": graph_id,
                    },
                    params={"page": 1, "page_size": 200},
                )
                if not page.is_success:
                    continue
                for report in page.json().get("entries") or []:
                    run = report.get("latest_run") or {}
                    run_id = str(run.get("id") or "")
                    if run_id not in graph_run_ids:
                        continue
                    run_snapshots[run_id] = run
                    if run.get("status") in {
                        "success",
                        "success_with_warnings",
                        "failed",
                        "cancelled",
                    }:
                        terminal.add(run_id)
            if set(run_ids).issubset(terminal):
                break
            time.sleep(0.5)

        elapsed = time.perf_counter() - started
        durations_ms: list[float] = []
        statuses: list[str] = []
        for run_id in run_ids:
            run = run_snapshots.get(run_id)
            if not run:
                continue
            statuses.append(str(run.get("status") or ""))
            if run.get("started_at") and run.get("finished_at"):
                durations_ms.append(
                    (
                        datetime.fromisoformat(
                            str(run["finished_at"]).replace("Z", "+00:00")
                        )
                        - datetime.fromisoformat(
                            str(run["started_at"]).replace("Z", "+00:00")
                        )
                    ).total_seconds()
                    * 1000
                )

        result: dict[str, Any] = {
            "space_id": args.space_id,
            "graph_ids": graph_ids,
            "batch_ids": batch_ids,
            "submitted_files": len(run_ids),
            "completed_files": len(terminal.intersection(run_ids)),
            "status_counts": {
                status: statuses.count(status)
                for status in sorted(set(statuses))
            },
            "elapsed_seconds": round(elapsed, 3),
            "files_per_minute": round(
                len(run_ids) / max(elapsed, 1e-9) * 60,
                3,
            ),
            "file_duration_ms": {
                "p50": _percentile(durations_ms, 50),
                "p95": _percentile(durations_ms, 95),
                "max": round(max(durations_ms), 3) if durations_ms else 0.0,
            },
            "api_overview_ms": {
                "p50": _percentile(api_latencies_ms, 50),
                "p95": _percentile(api_latencies_ms, 95),
                "max": round(max(api_latencies_ms), 3)
                if api_latencies_ms
                else 0.0,
            },
            "database_peak": {
                "threads_running": max_threads_running,
                "connections": max_connections,
            },
            "timed_out": bool(run_ids) and not set(run_ids).issubset(terminal),
        }
        result["mean_file_duration_ms"] = (
            round(statistics.mean(durations_ms), 3)
            if durations_ms
            else 0.0
        )

    serialized = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            handle.write(serialized)
    else:
        print(serialized, end="")


if __name__ == "__main__":
    main()
