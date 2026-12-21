from __future__ import annotations

import logging
import time
from urllib.parse import quote

import httpx
from sqlalchemy.orm import Session

from .config import MCP_API_URL
from .database import session_for_space
from .models import (
    DatasetTable,
    DatasetTablePublication,
    IngestionRun,
)
from .publication_context import (
    PublicationContext,
    remembered_publication_context,
)


logger = logging.getLogger(__name__)

_AUTO_PUBLISH_ATTEMPTS = 3
_AUTO_PUBLISH_TIMEOUT_SECONDS = 120.0


def _mark_table_publication_pending(
    db: Session,
    *,
    space_id: str,
    table: DatasetTable,
) -> None:
    publication = db.get(DatasetTablePublication, table.id)
    if publication is None:
        publication = DatasetTablePublication(
            table_id=table.id,
            dataset_id=table.dataset_id,
            resource_id=(
                f"data-ingestion:table:{space_id}:"
                f"{table.dataset_id}:{table.id}"
            ),
        )
        db.add(publication)
    publication.status = "pending"
    publication.last_error = ""
    table.publication_status = "pending"
    db.commit()


def auto_publish_completed_run(
    run_id: str,
    space_id: str,
    *,
    publish_context: PublicationContext | None = None,
) -> str:
    """Publish a successfully ingested table without relying on the browser.

    The existing publish API remains the single implementation for catalog
    synchronization and resource discovery. A background ingestion worker
    calls that API with the initiating caller's short-lived access token.
    """

    context = publish_context or remembered_publication_context(space_id)
    if context is None or not context.access_token:
        return ""

    db = session_for_space(space_id)
    try:
        run = db.get(IngestionRun, run_id)
        if (
            run is None
            or not str(run.status or "").startswith("success")
            or run.template_code == "report_graph_standard"
            or not run.table_id
        ):
            return ""
        table = db.get(DatasetTable, run.table_id)
        if table is None:
            return ""
        dataset_id = table.dataset_id
        table_id = table.id
        _mark_table_publication_pending(
            db,
            space_id=space_id,
            table=table,
        )
    finally:
        db.close()

    url = (
        f"{MCP_API_URL}/api/datasets/{quote(dataset_id, safe='')}"
        f"/tables/{quote(table_id, safe='')}/publish"
    )
    headers = {
        "Authorization": f"Bearer {context.access_token}",
        "X-Data-Ingestion-Space": space_id,
    }
    last_failure = ""
    for attempt in range(_AUTO_PUBLISH_ATTEMPTS):
        try:
            response = httpx.post(
                url,
                headers=headers,
                timeout=_AUTO_PUBLISH_TIMEOUT_SECONDS,
                follow_redirects=False,
            )
            if response.status_code < 300:
                payload = response.json()
                return str(payload.get("status") or "ready")
            last_failure = (
                f"HTTP {response.status_code}: {response.text[:500]}"
            )
            # 4xx responses are deterministic and should be retried by the
            # visible manual publish fallback after the caller refreshes auth.
            if response.status_code < 500:
                break
        except Exception as error:
            last_failure = f"{type(error).__name__}: {error}"
        if attempt + 1 < _AUTO_PUBLISH_ATTEMPTS:
            time.sleep(0.5 * (attempt + 1))
    logger.warning(
        "Automatic publication failed run_id=%s table_id=%s: %s",
        run_id,
        table_id,
        last_failure[:800],
    )
    return ""
