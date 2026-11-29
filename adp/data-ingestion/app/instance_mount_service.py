from __future__ import annotations

import hashlib
import json
from typing import Any

from sqlalchemy import and_, func, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from .models import InstanceMount, utc_now
from .schemas import InstanceMountCreate


def canonical_instance_key(value: dict[str, Any]) -> dict[str, str]:
    if not isinstance(value, dict) or not value:
        raise ValueError("实例主键不能为空")
    normalized: dict[str, str] = {}
    for key, raw in value.items():
        name = str(key).strip()
        if not name:
            raise ValueError("实例主键字段名不能为空")
        if raw is None or isinstance(raw, (dict, list)):
            raise ValueError(f"实例主键 {name} 必须是标量值")
        text = str(raw).strip()
        if not text:
            raise ValueError(f"实例主键 {name} 不能为空")
        normalized[name] = text
    return normalized


def instance_identity_uk(value: dict[str, Any]) -> str:
    canonical = canonical_instance_key(value)
    payload = json.dumps(
        canonical,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def create_instance_mount(
    db: Session,
    payload: InstanceMountCreate,
    *,
    created_by: str,
) -> InstanceMount:
    target_instance_key = (
        canonical_instance_key(payload.target_instance_key)
        if payload.target_scope == "instance"
        else {}
    )
    target_instance_uk = (
        instance_identity_uk(target_instance_key)
        if payload.target_scope == "instance"
        else instance_identity_uk({"__scope__": "object_type"})
    )
    identity_filter = (
        InstanceMount.source_space_id == payload.source_space_id,
        InstanceMount.stable_record_id == payload.stable_record_id,
        InstanceMount.target_kn_id == payload.target_kn_id,
        InstanceMount.target_object_type_id == payload.target_object_type_id,
        InstanceMount.target_instance_uk == target_instance_uk,
        InstanceMount.target_scope == payload.target_scope,
        InstanceMount.mount_kind == payload.mount_kind,
    )
    existing = db.scalar(select(InstanceMount).where(*identity_filter))
    values = {
        "source_space_name": payload.source_space_name,
        "dataset_id": payload.dataset_id,
        "dataset_name": payload.dataset_name,
        "record_id": payload.record_id,
        "stable_record_id": payload.stable_record_id,
        "run_id": payload.run_id,
        "source_kind": payload.source_kind,
        "source_title": payload.source_title,
        "source_object": payload.source_object,
        "asset_path": payload.asset_path,
        "media_type": payload.media_type,
        "file_size": payload.file_size,
        "content_preview": payload.content_preview,
        "target_kn_id": payload.target_kn_id,
        "target_kn_name": payload.target_kn_name,
        "target_object_type_id": payload.target_object_type_id,
        "target_object_type_name": payload.target_object_type_name,
        "target_scope": payload.target_scope,
        "target_instance_key": target_instance_key,
        "target_instance_uk": target_instance_uk,
        "target_instance_display": payload.target_instance_display,
        "mount_kind": payload.mount_kind,
        "origin": payload.origin,
        "status": "active",
        "confidence": payload.confidence,
        "reason": payload.reason,
        "verified_by": created_by,
        "updated_at": utc_now(),
    }
    if existing is not None:
        for key, value in values.items():
            setattr(existing, key, value)
        db.commit()
        db.refresh(existing)
        return existing

    mount = InstanceMount(
        source_space_id=payload.source_space_id,
        created_by=created_by,
        **values,
    )
    db.add(mount)
    try:
        db.commit()
    except IntegrityError:
        # Two identical requests may both miss the initial lookup. The
        # database unique constraint is the final arbiter; replay the request
        # as an update after the losing transaction rolls back.
        db.rollback()
        existing = db.scalar(select(InstanceMount).where(*identity_filter))
        if existing is None:
            raise
        for key, value in values.items():
            setattr(existing, key, value)
        db.commit()
        db.refresh(existing)
        return existing
    db.refresh(mount)
    return mount


def list_instance_mounts_by_record(
    db: Session,
    *,
    source_space_id: str,
    dataset_id: str,
    record_id: str = "",
    stable_record_id: str = "",
    include_unhealthy: bool = False,
) -> list[InstanceMount]:
    visible_statuses = (
        ("active", "stale", "orphaned", "asset_missing")
        if include_unhealthy
        else ("active",)
    )
    statement = select(InstanceMount).where(
        InstanceMount.source_space_id == source_space_id,
        InstanceMount.dataset_id == dataset_id,
        InstanceMount.status.in_(visible_statuses),
    )
    if record_id:
        statement = statement.where(InstanceMount.record_id == record_id)
    elif stable_record_id:
        statement = statement.where(
            InstanceMount.stable_record_id == stable_record_id
        )
    return list(
        db.scalars(
            statement.order_by(
                InstanceMount.created_at.desc(),
                InstanceMount.id.desc(),
            )
        ).all()
    )


def page_instance_mounts_by_record(
    db: Session,
    *,
    source_space_id: str,
    dataset_id: str,
    record_id: str = "",
    stable_record_id: str = "",
    include_unhealthy: bool = False,
    page: int = 1,
    page_size: int = 20,
) -> tuple[int, list[InstanceMount]]:
    visible_statuses = (
        ("active", "stale", "orphaned", "asset_missing")
        if include_unhealthy
        else ("active",)
    )
    filters = [
        InstanceMount.source_space_id == source_space_id,
        InstanceMount.dataset_id == dataset_id,
        InstanceMount.status.in_(visible_statuses),
    ]
    if record_id:
        filters.append(InstanceMount.record_id == record_id)
    elif stable_record_id:
        filters.append(InstanceMount.stable_record_id == stable_record_id)
    total = int(
        db.scalar(select(func.count(InstanceMount.id)).where(*filters))
        or 0
    )
    items = list(
        db.scalars(
            select(InstanceMount)
            .where(*filters)
            .order_by(
                InstanceMount.created_at.desc(),
                InstanceMount.id.desc(),
            )
            .offset(max(page - 1, 0) * page_size)
            .limit(page_size)
        ).all()
    )
    return total, items


def list_instance_mounts_by_instance(
    db: Session,
    *,
    target_kn_id: str,
    target_object_type_id: str,
    target_instance_key: dict[str, Any],
    include_unhealthy: bool = False,
) -> list[InstanceMount]:
    target_instance_uk = instance_identity_uk(target_instance_key)
    visible_statuses = (
        ("active", "stale", "orphaned", "asset_missing")
        if include_unhealthy
        else ("active",)
    )
    return list(
        db.scalars(
            select(InstanceMount)
            .where(
                InstanceMount.target_kn_id == target_kn_id,
                InstanceMount.target_object_type_id
                == target_object_type_id,
                InstanceMount.target_instance_uk == target_instance_uk,
                InstanceMount.target_scope == "instance",
                InstanceMount.status.in_(visible_statuses),
            )
            .order_by(
                InstanceMount.created_at.desc(),
                InstanceMount.id.desc(),
            )
        ).all()
    )


def list_instance_mounts_by_object_type(
    db: Session,
    *,
    target_kn_id: str,
    target_object_type_id: str,
    include_unhealthy: bool = False,
) -> list[InstanceMount]:
    visible_statuses = (
        ("active", "stale", "orphaned", "asset_missing")
        if include_unhealthy
        else ("active",)
    )
    return list(
        db.scalars(
            select(InstanceMount)
            .where(
                InstanceMount.target_kn_id == target_kn_id,
                InstanceMount.target_object_type_id
                == target_object_type_id,
                InstanceMount.target_scope == "object_type",
                InstanceMount.status.in_(visible_statuses),
            )
            .order_by(
                InstanceMount.created_at.desc(),
                InstanceMount.id.desc(),
            )
        ).all()
    )


def page_instance_mounts_by_target(
    db: Session,
    *,
    target_kn_id: str,
    target_object_type_id: str,
    target_instance_key: dict[str, Any] | None = None,
    include_unhealthy: bool = False,
    page: int = 1,
    page_size: int = 20,
) -> tuple[int, list[InstanceMount]]:
    visible_statuses = (
        ("active", "stale", "orphaned", "asset_missing")
        if include_unhealthy
        else ("active",)
    )
    filters = [
        InstanceMount.target_kn_id == target_kn_id,
        InstanceMount.target_object_type_id == target_object_type_id,
        InstanceMount.status.in_(visible_statuses),
    ]
    if target_instance_key:
        target_instance_uk = instance_identity_uk(target_instance_key)
        filters.append(
            or_(
                and_(
                    InstanceMount.target_scope == "instance",
                    InstanceMount.target_instance_uk == target_instance_uk,
                ),
                InstanceMount.target_scope == "object_type",
            )
        )
    else:
        filters.append(InstanceMount.target_scope == "object_type")
    total = int(
        db.scalar(select(func.count(InstanceMount.id)).where(*filters))
        or 0
    )
    items = list(
        db.scalars(
            select(InstanceMount)
            .where(*filters)
            .order_by(
                InstanceMount.created_at.desc(),
                InstanceMount.id.desc(),
            )
            .offset(max(page - 1, 0) * page_size)
            .limit(page_size)
        ).all()
    )
    return total, items


def remove_instance_mount(
    db: Session,
    mount: InstanceMount,
    *,
    actor: str,
) -> InstanceMount:
    mount.status = "removed"
    mount.verified_by = actor
    mount.updated_at = utc_now()
    db.commit()
    db.refresh(mount)
    return mount


def update_instance_mount_status(
    db: Session,
    mount: InstanceMount,
    *,
    status: str,
    actor: str,
) -> bool:
    if status not in {"active", "stale", "orphaned", "asset_missing"}:
        raise ValueError(f"不支持的挂载状态：{status}")
    changed = mount.status != status
    mount.status = status
    mount.verified_by = actor
    mount.updated_at = utc_now()
    db.flush()
    return changed


def mark_dataset_mounts_stale(
    db: Session,
    *,
    source_space_id: str,
    dataset_id: str,
    actor: str,
) -> int:
    mounts = list(
        db.scalars(
            select(InstanceMount).where(
                InstanceMount.source_space_id == source_space_id,
                InstanceMount.dataset_id == dataset_id,
                InstanceMount.status != "removed",
            )
        ).all()
    )
    for mount in mounts:
        update_instance_mount_status(
            db,
            mount,
            status="stale",
            actor=actor,
        )
    return len(mounts)


def mark_run_mounts_stale(
    db: Session,
    *,
    source_space_id: str,
    run_id: str,
    actor: str,
) -> int:
    mounts = list(
        db.scalars(
            select(InstanceMount).where(
                InstanceMount.source_space_id == source_space_id,
                InstanceMount.run_id == run_id,
                InstanceMount.status != "removed",
            )
        ).all()
    )
    for mount in mounts:
        update_instance_mount_status(
            db,
            mount,
            status="stale",
            actor=actor,
        )
    return len(mounts)
