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
    latest_publication_context,
    remembered_publication_context,
)


logger = logging.getLogger(__name__)

_AUTO_PUBLISH_ATTEMPTS = 8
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
    if publication.status not in {"ready", "discovering", "catalog_ready"}:
        publication.status = "pending"
    publication.last_error = ""
    table.publication_status = publication.status
    db.commit()


def _record_table_publication_retry(
    db: Session,
    *,
    space_id: str,
    table_id: str,
    error: str,
) -> None:
    table = db.get(DatasetTable, table_id)
    if table is None:
        return
    publication = db.get(DatasetTablePublication, table_id)
    if publication is None:
        publication = DatasetTablePublication(
            table_id=table_id,
            dataset_id=table.dataset_id,
            resource_id=(
                f"data-ingestion:table:{space_id}:"
                f"{table.dataset_id}:{table_id}"
            ),
        )
        db.add(publication)
    if publication.status not in {"ready", "discovering", "catalog_ready"}:
        publication.status = "pending"
        publication.last_error = error[:500]
    table.publication_status = publication.status
    db.commit()


def auto_publish_completed_run(
    run_id: str,
    space_id: str,
    *,
    publish_context: PublicationContext | None = None,
    allow_deferred: bool = False,
) -> str:
    """Publish a successfully ingested table without relying on the browser.

    The existing publish API remains the single implementation for catalog
    synchronization and resource discovery. A background ingestion worker
    calls that API with the initiating caller's short-lived access token.
    """

    context = latest_publication_context(space_id, publish_context)
    if context is None:
        context = remembered_publication_context(space_id)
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
        if (
            not allow_deferred
            and bool((run.source_context or {}).get("defer_version_snapshot"))
        ):
            # Auto-scan batches publish once per table after the final snapshot.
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
    last_failure = ""
    for attempt in range(_AUTO_PUBLISH_ATTEMPTS):
        context = latest_publication_context(space_id, context)
        if context is None or not context.access_token:
            last_failure = "publication authentication context is unavailable"
            break
        headers = {
            "Authorization": f"Bearer {context.access_token}",
            "X-Data-Ingestion-Space": space_id,
        }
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
            if response.status_code == 401:
                # The browser refreshes an expired token on its next request.
                # Keep retrying with the newest remembered context so a short
                # expiry window does not leave a table stuck in failed state.
                if attempt + 1 < _AUTO_PUBLISH_ATTEMPTS:
                    time.sleep(min(2.0, 0.5 * (attempt + 1)))
                continue
            if response.status_code < 500:
                break
        except Exception as error:
            last_failure = f"{type(error).__name__}: {error}"
        if attempt + 1 < _AUTO_PUBLISH_ATTEMPTS:
            time.sleep(min(2.0, 0.5 * (attempt + 1)))
    retry_message = (
        "发布认证已失效，已保留待发布状态并等待登录令牌刷新后重试"
        if "401" in last_failure or "UNAUTHORIZED" in last_failure.upper()
        else f"自动发布待重试：{last_failure[:400]}"
    )
    try:
        db = session_for_space(space_id)
        try:
            _record_table_publication_retry(
                db,
                space_id=space_id,
                table_id=table_id,
                error=retry_message,
            )
        finally:
            db.close()
    except Exception:
        logger.exception(
            "Failed to record automatic publication retry state table_id=%s",
            table_id,
        )
    logger.warning(
        "Automatic publication failed run_id=%s table_id=%s: %s",
        run_id,
        table_id,
        last_failure[:800],
    )
    return ""
