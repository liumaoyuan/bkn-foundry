# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import sys

from .agent_batch_service import run_batch_plan_job


def main() -> int:
    if len(sys.argv) != 3:
        return 2
    run_batch_plan_job(sys.argv[1], sys.argv[2])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
