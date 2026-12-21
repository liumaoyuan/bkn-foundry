from __future__ import annotations

import threading
from dataclasses import dataclass, field

from fastapi import Request


@dataclass(frozen=True, slots=True)
class PublicationContext:
    """Ephemeral caller identity used by background publication tasks."""

    access_token: str = field(repr=False)


_context_lock = threading.Lock()
_contexts_by_space: dict[str, PublicationContext] = {}


def publication_context_from_request(request: Request) -> PublicationContext | None:
    caller = getattr(request.state, "caller", None)
    access_token = str(getattr(caller, "access_token", "") or "").strip()
    if not access_token:
        authorization = str(request.headers.get("authorization", "") or "").strip()
        if authorization.lower().startswith("bearer "):
            access_token = authorization[7:].strip()
    if not access_token:
        return None
    return PublicationContext(access_token=access_token)


def remember_publication_context(
    space_id: str,
    context: PublicationContext | None,
) -> PublicationContext | None:
    normalized_space_id = str(space_id or "").strip()
    if not normalized_space_id or context is None or not context.access_token:
        return context
    with _context_lock:
        _contexts_by_space[normalized_space_id] = context
    return context


def remember_publication_context_from_request(
    request: Request,
    space_id: str,
) -> PublicationContext | None:
    return remember_publication_context(
        space_id,
        publication_context_from_request(request),
    )


def remembered_publication_context(space_id: str) -> PublicationContext | None:
    normalized_space_id = str(space_id or "").strip()
    if not normalized_space_id:
        return None
    with _context_lock:
        return _contexts_by_space.get(normalized_space_id)


def clear_publication_contexts() -> None:
    """Clear cached identities; intended for tests and worker shutdown."""

    with _context_lock:
        _contexts_by_space.clear()
