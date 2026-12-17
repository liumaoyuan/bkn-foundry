from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable

from fastapi import HTTPException, Request
from sqlalchemy import select
from sqlalchemy.orm import Session

from .models import AuditLog, Report, ReportAcl


@dataclass(frozen=True)
class Viewer:
    subject: str
    is_admin: bool = False
    trace_id: str = ""
    roles: frozenset[str] = frozenset()
    permissions: frozenset[str] = frozenset()


def viewer_from_request(request: Request) -> Viewer:
    caller = getattr(request.state, "caller", None)
    subject = str(getattr(caller, "subject", "") or "").strip()
    roles = {
        str(item).lower()
        for item in (getattr(caller, "roles", None) or [])
    }
    permissions = {
        str(item).lower()
        for item in (getattr(caller, "permissions", None) or [])
    }
    is_admin = bool(
        getattr(caller, "is_admin", False)
        or {"admin", "super_admin", "platform_admin"}.intersection(roles)
    )
    return Viewer(
        subject=subject or "anonymous",
        is_admin=is_admin,
        trace_id=request.headers.get("x-trace-id", ""),
        roles=frozenset(roles),
        permissions=frozenset(permissions),
    )


def require_internal_business_actor(request: Request) -> None:
    if not getattr(request.state, "internal_service_call", False):
        return
    actor_subject = request.headers.get(
        "x-data-ingestion-actor-subject",
        "",
    ).strip()
    if actor_subject:
        return
    raise HTTPException(
        status_code=400,
        detail=(
            "内部服务导入必须通过 x-data-ingestion-actor-subject "
            "指定业务归属主体，不能创建不可见的服务账号孤儿报文。"
        ),
    )


def can_view_audit(viewer: Viewer) -> bool:
    """Audit access is separate from report read/review permissions."""

    audit_roles = {
        "audit_reader",
        "auditor",
        "compliance",
        "security_admin",
    }
    audit_permissions = {
        "data_ingestion:audit",
        "data_ingestion:audit_view",
        "data_ingestion:audit:read",
    }
    return (
        viewer.is_admin
        or bool(viewer.roles.intersection(audit_roles))
        or bool(viewer.permissions.intersection(audit_permissions))
    )


def _acl_for(
    db: Session,
    *,
    report_id: str,
    subject: str,
) -> ReportAcl | None:
    return db.scalar(
        select(ReportAcl).where(
            ReportAcl.report_id == report_id,
            ReportAcl.subject == subject,
        ).limit(1)
    )


def can_view_report(
    db: Session,
    report: Report,
    viewer: Viewer,
) -> bool:
    if viewer.is_admin or report.owner_subject == viewer.subject:
        return True
    has_explicit_acl = db.scalar(
        select(ReportAcl.id)
        .where(ReportAcl.report_id == report.id)
        .limit(1)
    )
    if has_explicit_acl is None:
        return True
    acl = _acl_for(db, report_id=report.id, subject=viewer.subject)
    return bool(acl and acl.can_view)


def ensure_report_visible(
    db: Session,
    report: Report,
    viewer: Viewer,
) -> None:
    if not can_view_report(db, report, viewer):
        raise HTTPException(status_code=403, detail="无权访问该报文")


def can_review_report(
    db: Session,
    report: Report,
    viewer: Viewer,
) -> bool:
    if viewer.is_admin or report.owner_subject == viewer.subject:
        return True
    acl = _acl_for(db, report_id=report.id, subject=viewer.subject)
    return bool(acl and acl.can_view and acl.can_review)


def can_export_report(
    db: Session,
    report: Report,
    viewer: Viewer,
) -> bool:
    if viewer.is_admin or report.owner_subject == viewer.subject:
        return True
    has_explicit_acl = db.scalar(
        select(ReportAcl.id)
        .where(ReportAcl.report_id == report.id)
        .limit(1)
    )
    if has_explicit_acl is None:
        return True
    acl = _acl_for(db, report_id=report.id, subject=viewer.subject)
    return bool(acl and acl.can_view and acl.can_export)


def visible_report_ids(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
) -> set[str] | None:
    if viewer.is_admin:
        return None
    reports = list(
        db.scalars(
            select(Report).where(
                Report.space_id == space_id,
                Report.deleted_at.is_(None),
            )
        ).all()
    )
    acl_entries = list(
        db.scalars(
            select(ReportAcl).where(ReportAcl.space_id == space_id)
        ).all()
    )
    if not acl_entries:
        return None
    restricted = {item.report_id for item in acl_entries}
    allowed = {
        item.id
        for item in reports
        if item.id not in restricted or item.owner_subject == viewer.subject
    }
    allowed.update(
        item.report_id
        for item in acl_entries
        if item.subject == viewer.subject and item.can_view
    )
    return allowed


def ensure_report_scope(
    db: Session,
    *,
    space_id: str,
    report_ids: Iterable[str],
    viewer: Viewer,
) -> set[str]:
    visible = visible_report_ids(db, space_id=space_id, viewer=viewer)
    values = set(report_ids)
    if visible is None:
        return values
    return values & visible


def redact(
    value: Any,
    *,
    classification: str,
    viewer: Viewer,
) -> Any:
    if viewer.is_admin or classification in {"public", "internal"}:
        return value
    if isinstance(value, dict):
        return {
            key: (
                "[REDACTED]"
                if any(
                    marker in str(key).lower()
                    for marker in ("secret", "credential", "password", "token", "phone")
                )
                else redact(
                    item,
                    classification=classification,
                    viewer=viewer,
                )
            )
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [
            redact(item, classification=classification, viewer=viewer)
            for item in value
        ]
    if classification == "top_secret" and value not in (None, ""):
        return "[REDACTED]"
    return value


def audit(
    db: Session,
    *,
    space_id: str,
    viewer: Viewer,
    action: str,
    target_type: str,
    target_id: str,
    detail: dict[str, Any] | None = None,
) -> None:
    db.add(
        AuditLog(
            space_id=space_id,
            actor=viewer.subject,
            action=action,
            target_type=target_type,
            target_id=target_id,
            detail=detail or {},
            trace_id=viewer.trace_id,
        )
    )


def initial_acl(
    *,
    space_id: str,
    report_id: str,
    viewer: Viewer,
) -> ReportAcl:
    return ReportAcl(
        space_id=space_id,
        report_id=report_id,
        subject=viewer.subject,
        can_view=True,
        can_review=True,
        can_export=True,
    )
