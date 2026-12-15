# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import argparse
import json
from pathlib import Path

from app.database import init_database, session_for_space
from app.report_graph.derivation import (
    cleanup_derived_relations,
    restore_derived_relations,
)
from app.report_graph.location_repair import repair_duplicate_locations
from app.report_graph.locks import graph_write_guard
from app.report_graph.security import Viewer, audit


def main() -> None:
    parser = argparse.ArgumentParser(
        description="报告图谱历史重复区域与动态推导误抽关系修复工具",
    )
    parser.add_argument("--space-id", default="default")
    parser.add_argument("--graph-id", default="default")
    parser.add_argument("--apply-location-repair", action="store_true")
    parser.add_argument("--apply-derived-cleanup", action="store_true")
    parser.add_argument(
        "--restore-mapping",
        default="",
        help="使用清理输出的 JSON 映射回滚历史误抽关系",
    )
    parser.add_argument("--output", default="")
    args = parser.parse_args()

    init_database()
    db = session_for_space(args.space_id)
    try:
        if args.restore_mapping:
            mapping = json.loads(
                Path(args.restore_mapping).read_text(encoding="utf-8")
            )
            candidates = (
                mapping.get("candidates")
                or (mapping.get("derived_relations") or {}).get("candidates")
                or []
            )
            with graph_write_guard(
                db,
                space_id=args.space_id,
                graph_id=args.graph_id,
                owner_key=f"cli-restore:{args.space_id}:{args.graph_id}",
            ):
                restored = restore_derived_relations(
                    db,
                    candidates=candidates,
                )
                audit(
                    db,
                    space_id=args.space_id,
                    viewer=Viewer(
                        subject="system:history-repair",
                        is_admin=True,
                    ),
                    action="report.relations.derived_cleanup_rollback",
                    target_type="graph",
                    target_id=args.graph_id,
                    detail=restored,
                )
                db.commit()
            payload = {
                "space_id": args.space_id,
                "graph_id": args.graph_id,
                "restored": restored,
            }
            serialized = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
            if args.output:
                output = Path(args.output)
                output.parent.mkdir(parents=True, exist_ok=True)
                output.write_text(serialized, encoding="utf-8")
            else:
                print(serialized, end="")
            return
        with graph_write_guard(
            db,
            space_id=args.space_id,
            graph_id=args.graph_id,
            owner_key=f"cli-repair:{args.space_id}:{args.graph_id}",
        ):
            location_result = repair_duplicate_locations(
                db,
                space_id=args.space_id,
                graph_id=args.graph_id,
                apply=args.apply_location_repair,
            )
            derived_result = cleanup_derived_relations(
                db,
                space_id=args.space_id,
                graph_id=args.graph_id,
                apply=args.apply_derived_cleanup,
            )
            if args.apply_derived_cleanup:
                audit(
                    db,
                    space_id=args.space_id,
                    viewer=Viewer(
                        subject="system:history-repair",
                        is_admin=True,
                    ),
                    action="report.relations.derived_cleanup",
                    target_type="graph",
                    target_id=args.graph_id,
                    detail={
                        "candidate_count": derived_result.get("candidate_count", 0),
                        "assertion_count": derived_result.get("assertion_count", 0),
                    },
                )
            if args.apply_location_repair or args.apply_derived_cleanup:
                db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

    payload = {
        "space_id": args.space_id,
        "graph_id": args.graph_id,
        "locations": location_result,
        "derived_relations": derived_result,
    }
    serialized = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    if args.output:
        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(serialized, encoding="utf-8")
    else:
        print(serialized, end="")


if __name__ == "__main__":
    main()
