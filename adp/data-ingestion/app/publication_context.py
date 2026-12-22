from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field

from fastapi import Request


@dataclass(frozen=True, slots=True)
class PublicationContext:
    """Ephemeral caller identity used by background publication tasks."""

    access_token: str = field(repr=False)
    subject: str = ""
    captured_at: float = field(
        default_factory=time.monotonic,
        compare=False,
        repr=False,
    )


_context_lock = threading.Lock()
_contexts_by_space: dict[str, PublicationContext] = {}
_contexts_by_subject: dict[tuple[str, str], PublicationContext] = {}


def publication_context_from_request(request: Request) -> PublicationContext | None:
    caller = getattr(request.state, "caller", None)
    access_token = str(getattr(caller, "access_token", "") or "").strip()
    if not access_token:
        authorization = str(request.headers.get("authorization", "") or "").strip()
        if authorization.lower().startswith("bearer "):
            access_token = authorization[7:].strip()
    if not access_token:
        return None
    return PublicationContext(
        access_token=access_token,
        subject=str(getattr(caller, "subject", "") or "").strip(),
    )


def remember_publication_context(
    space_id: str,
    context: PublicationContext | None,
) -> PublicationContext | None:
    normalized_space_id = str(space_id or "").strip()
    if not normalized_space_id or context is None or not context.access_token:
        return context
    with _context_lock:
        existing = _contexts_by_space.get(normalized_space_id)
        if existing is None or context.captured_at >= existing.captured_at:
            _contexts_by_space[normalized_space_id] = context
        if context.subject:
            key = (normalized_space_id, context.subject)
            existing_subject = _contexts_by_subject.get(key)
            if (
                existing_subject is None
                or context.captured_at >= existing_subject.captured_at
            ):
                _contexts_by_subject[key] = context
    return context


def remember_publication_context_from_request(
    request: Request,
    space_id: str,
) -> PublicationContext | None:
    return remember_publication_context(
        space_id,
        publication_context_from_request(request),
    )


def remembered_publication_context(
    space_id: str,
    *,
    subject: str = "",
) -> PublicationContext | None:
    normalized_space_id = str(space_id or "").strip()
    if not normalized_space_id:
        return None
    with _context_lock:
        normalized_subject = str(subject or "").strip()
        if normalized_subject:
            scoped = _contexts_by_subject.get(
                (normalized_space_id, normalized_subject)
            )
            if scoped is not None:
                return scoped
        return _contexts_by_space.get(normalized_space_id)


def latest_publication_context(
    space_id: str,
    preferred: PublicationContext | None = None,
) -> PublicationContext | None:
    remembered = remembered_publication_context(
        space_id,
        subject=preferred.subject if preferred is not None else "",
    )
    if preferred is None:
        return remembered
    if remembered is not None and remembered.captured_at > preferred.captured_at:
        return remembered
    return preferred


def clear_publication_contexts() -> None:
    """Clear cached identities; intended for tests and worker shutdown."""

    with _context_lock:
        _contexts_by_space.clear()
        _contexts_by_subject.clear()
