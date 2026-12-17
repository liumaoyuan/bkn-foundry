from __future__ import annotations

import hashlib
import json
from typing import Any

from sqlalchemy import and_, func, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from .models import InstanceMount, InstanceMountSource, utc_now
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


SOURCE_FIELDS = (
    "source_space_name",
    "dataset_id",
    "dataset_name",
    "table_id",
    "table_name",
    "record_id",
    "stable_record_id",
    "run_id",
    "source_kind",
    "source_title",
    "source_object",
    "asset_path",
    "media_type",
    "file_size",
    "content_preview",
)


def _content_fingerprint(payload: InstanceMountCreate) -> str:
    configured = payload.content_fingerprint.strip()
    if configured:
        return configured
    fallback = hashlib.sha256(
        f"{payload.source_space_id}:{payload.stable_record_id}".encode("utf-8")
    ).hexdigest()
    return f"fallback:{fallback}"


def _source_values(payload: InstanceMountCreate) -> dict[str, Any]:
    return {
        "source_space_id": payload.source_space_id,
        "source_space_name": payload.source_space_name,
        "dataset_id": payload.dataset_id,
        "dataset_name": payload.dataset_name,
        "table_id": payload.table_id,
        "table_name": payload.table_name,
        "record_id": payload.record_id,
        "stable_record_id": payload.stable_record_id,
        "content_fingerprint": _content_fingerprint(payload),
        "run_id": payload.run_id,
        "source_kind": payload.source_kind,
        "source_title": payload.source_title,
        "source_object": payload.source_object,
        "asset_path": payload.asset_path,
        "media_type": payload.media_type,
        "file_size": payload.file_size,
        "content_preview": payload.content_preview,
        "source_locator": payload.source_locator,
    }


def _upsert_mount_source(
    db: Session,
    mount: InstanceMount,
    payload: InstanceMountCreate,
) -> InstanceMountSource:
    source = next(
        (
            item
            for item in mount.sources
            if item.source_space_id == payload.source_space_id
            and item.stable_record_id == payload.stable_record_id
        ),
        None,
    )
    values = _source_values(payload)
    if source is None:
        source = InstanceMountSource(
            mount=mount,
            status="active",
            **values,
        )
        db.add(source)
        return source
    for key, value in values.items():
        setattr(source, key, value)
    source.status = "active"
    source.last_seen_at = utc_now()
    return source


def _apply_payload_to_mount(
    mount: InstanceMount,
    payload: InstanceMountCreate,
    *,
    content_fingerprint: str,
    target_instance_key: dict[str, Any],
    target_instance_uk: str,
    created_by: str,
) -> None:
    target_values = {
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
        "content_fingerprint": content_fingerprint,
    }
    for key, value in target_values.items():
        setattr(mount, key, value)
    if (
        mount.source_space_id == payload.source_space_id
        and mount.stable_record_id == payload.stable_record_id
    ):
        for key in SOURCE_FIELDS:
            setattr(mount, key, getattr(payload, key))


def _retire_changed_source_records(
    db: Session,
    payload: InstanceMountCreate,
    *,
    content_fingerprint: str,
    actor: str,
) -> None:
    sources = list(
        db.scalars(
            select(InstanceMountSource).where(
                InstanceMountSource.source_space_id == payload.source_space_id,
                InstanceMountSource.stable_record_id == payload.stable_record_id,
                InstanceMountSource.content_fingerprint != content_fingerprint,
                InstanceMountSource.status == "active",
            )
        ).all()
    )
    affected = {source.mount: source.mount_id for source in sources}
    for source in sources:
        source.status = "stale"
        source.last_seen_at = utc_now()
    for mount in affected:
        _refresh_mount_from_sources(db, mount, actor=actor)


def _refresh_mount(db: Session, mount: InstanceMount) -> None:
    db.refresh(mount)
    db.refresh(mount, attribute_names=["sources"])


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
    content_fingerprint = _content_fingerprint(payload)
    identity_filter = (
        InstanceMount.content_fingerprint == content_fingerprint,
        InstanceMount.target_kn_id == payload.target_kn_id,
        InstanceMount.target_object_type_id == payload.target_object_type_id,
        InstanceMount.target_instance_uk == target_instance_uk,
        InstanceMount.target_scope == payload.target_scope,
    )
    existing = db.scalar(select(InstanceMount).where(*identity_filter))
    if existing is not None:
        _apply_payload_to_mount(
            existing,
            payload,
            content_fingerprint=content_fingerprint,
            target_instance_key=target_instance_key,
            target_instance_uk=target_instance_uk,
            created_by=created_by,
        )
        _upsert_mount_source(db, existing, payload)
        _retire_changed_source_records(
            db,
            payload,
            content_fingerprint=content_fingerprint,
            actor=created_by,
        )
        db.commit()
        _refresh_mount(db, existing)
        return existing

    mount = InstanceMount(
        source_space_id=payload.source_space_id,
        content_fingerprint=content_fingerprint,
        created_by=created_by,
        **{key: getattr(payload, key) for key in SOURCE_FIELDS},
        target_kn_id=payload.target_kn_id,
        target_kn_name=payload.target_kn_name,
        target_object_type_id=payload.target_object_type_id,
        target_object_type_name=payload.target_object_type_name,
        target_scope=payload.target_scope,
        target_instance_key=target_instance_key,
        target_instance_uk=target_instance_uk,
        target_instance_display=payload.target_instance_display,
        mount_kind=payload.mount_kind,
        origin=payload.origin,
        status="active",
        confidence=payload.confidence,
        reason=payload.reason,
        verified_by=created_by,
        updated_at=utc_now(),
    )
    db.add(mount)
    _upsert_mount_source(db, mount, payload)
    _retire_changed_source_records(
        db,
        payload,
        content_fingerprint=content_fingerprint,
        actor=created_by,
    )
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
        _apply_payload_to_mount(
            existing,
            payload,
            content_fingerprint=content_fingerprint,
            target_instance_key=target_instance_key,
            target_instance_uk=target_instance_uk,
            created_by=created_by,
        )
        _upsert_mount_source(db, existing, payload)
        _retire_changed_source_records(
            db,
            payload,
            content_fingerprint=content_fingerprint,
            actor=created_by,
        )
        db.commit()
        _refresh_mount(db, existing)
        return existing
    _refresh_mount(db, mount)
    return mount


def list_instance_mounts_by_record(
    db: Session,
    *,
    source_space_id: str,
    dataset_id: str,
    record_id: str = "",
    table_id: str = "",
    stable_record_id: str = "",
    include_unhealthy: bool = False,
) -> list[InstanceMount]:
    visible_statuses = (
        ("active", "stale", "orphaned", "asset_missing")
        if include_unhealthy
        else ("active",)
    )
    source_filters = [
        InstanceMountSource.source_space_id == source_space_id,
        InstanceMountSource.dataset_id == dataset_id,
        (
            InstanceMountSource.status != "removed"
            if include_unhealthy
            else InstanceMountSource.status == "active"
        ),
    ]
    if record_id:
        source_filters.append(InstanceMountSource.record_id == record_id)
    elif stable_record_id:
        source_filters.append(
            InstanceMountSource.stable_record_id == stable_record_id
        )
    if table_id:
        source_filters.append(InstanceMountSource.table_id == table_id)
    statement = select(InstanceMount).where(
        InstanceMount.sources.any(and_(*source_filters)),
        InstanceMount.status.in_(visible_statuses),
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
    table_id: str = "",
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
    source_filters = [
        InstanceMountSource.source_space_id == source_space_id,
        InstanceMountSource.dataset_id == dataset_id,
        (
            InstanceMountSource.status != "removed"
            if include_unhealthy
            else InstanceMountSource.status == "active"
        ),
    ]
    if record_id:
        source_filters.append(InstanceMountSource.record_id == record_id)
    elif stable_record_id:
        source_filters.append(
            InstanceMountSource.stable_record_id == stable_record_id
        )
    if table_id:
        source_filters.append(InstanceMountSource.table_id == table_id)
    filters = [
        InstanceMount.sources.any(and_(*source_filters)),
        InstanceMount.status.in_(visible_statuses),
    ]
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


def page_instance_mounts_by_media_evidence(
    db: Session,
    *,
    target_kn_id: str,
    include_unhealthy: bool = True,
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
        InstanceMount.asset_path != "",
        InstanceMount.status.in_(visible_statuses),
    ]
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


def _refresh_mount_from_sources(
    db: Session,
    mount: InstanceMount,
    *,
    actor: str,
) -> None:
    active_sources = [source for source in mount.sources if source.status == "active"]
    if active_sources:
        primary = active_sources[0]
        mount.status = "active"
        for key in SOURCE_FIELDS:
            setattr(mount, key, getattr(primary, key))
        mount.source_space_id = primary.source_space_id
    elif mount.status != "removed":
        mount.status = "stale"
    mount.verified_by = actor
    mount.updated_at = utc_now()
    db.flush()


def _mark_source_scope_stale(
    db: Session,
    *,
    filters: list[Any],
    actor: str,
) -> int:
    sources = list(
        db.scalars(
            select(InstanceMountSource)
            .join(
                InstanceMount,
                InstanceMountSource.mount_id == InstanceMount.id,
            )
            .where(
                *filters,
                InstanceMountSource.status != "removed",
                InstanceMount.status != "removed",
            )
        ).all()
    )
    if not sources:
        return 0
    mount_ids = {source.mount_id for source in sources}
    for source in sources:
        source.status = "stale"
        source.last_seen_at = utc_now()
    mounts = list(
        db.scalars(select(InstanceMount).where(InstanceMount.id.in_(mount_ids))).all()
    )
    for mount in mounts:
        _refresh_mount_from_sources(db, mount, actor=actor)
    return len(mounts)


def mark_dataset_mounts_stale(
    db: Session,
    *,
    source_space_id: str,
    dataset_id: str,
    actor: str,
) -> int:
    return _mark_source_scope_stale(
        db,
        filters=[
            InstanceMountSource.source_space_id == source_space_id,
            InstanceMountSource.dataset_id == dataset_id,
        ],
        actor=actor,
    )


def mark_table_mounts_stale(
    db: Session,
    *,
    source_space_id: str,
    dataset_id: str,
    table_id: str,
    actor: str,
) -> int:
    return _mark_source_scope_stale(
        db,
        filters=[
            InstanceMountSource.source_space_id == source_space_id,
            InstanceMountSource.dataset_id == dataset_id,
            InstanceMountSource.table_id == table_id,
        ],
        actor=actor,
    )


def mark_source_object_mounts_stale(
    db: Session,
    *,
    source_space_id: str,
    dataset_id: str,
    source_object: str,
    actor: str,
    table_id: str = "",
) -> int:
    filters = [
        InstanceMountSource.source_space_id == source_space_id,
        InstanceMountSource.dataset_id == dataset_id,
        InstanceMountSource.source_object == source_object,
    ]
    if table_id:
        filters.append(InstanceMountSource.table_id == table_id)
    return _mark_source_scope_stale(
        db,
        filters=filters,
        actor=actor,
    )


def mark_run_mounts_stale(
    db: Session,
    *,
    source_space_id: str,
    run_id: str,
    actor: str,
    table_id: str = "",
) -> int:
    filters = [
        InstanceMountSource.source_space_id == source_space_id,
        InstanceMountSource.run_id == run_id,
    ]
    if table_id:
        filters.append(InstanceMountSource.table_id == table_id)
    return _mark_source_scope_stale(
        db,
        filters=filters,
        actor=actor,
    )
