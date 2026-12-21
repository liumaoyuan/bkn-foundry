# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import os
import sys

from .agent_batch_service import run_batch_plan_job
from .database import initialize_control_database_for_worker
from .publication_context import PublicationContext


def main() -> int:
    if len(sys.argv) != 3:
        return 2
    initialize_control_database_for_worker()
    access_token = os.environ.pop(
        "DATA_INGESTION_AUTO_PUBLISH_TOKEN",
        "",
    ).strip()
    publish_context = (
        PublicationContext(access_token=access_token)
        if access_token
        else None
    )
    if publish_context is None:
        run_batch_plan_job(sys.argv[1], sys.argv[2])
    else:
        run_batch_plan_job(
            sys.argv[1],
            sys.argv[2],
            publish_context=publish_context,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
