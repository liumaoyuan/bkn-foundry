# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from typing import Any

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from .models import (
    StructuredParseProfile,
    StructuredParseProfileVersion,
    new_id,
    utc_now,
)
from .structured_profile import (
    StructuredParseProfileSpec,
    StructuredProfileValidationError,
)


def _profile_version(
    db: Session,
    profile: StructuredParseProfile,
    version: int = 0,
) -> StructuredParseProfileVersion:
    resolved_version = int(version or profile.active_version or 0)
    record = db.scalar(
        select(StructuredParseProfileVersion).where(
            StructuredParseProfileVersion.profile_id == profile.id,
            StructuredParseProfileVersion.version == resolved_version,
        )
    )
    if record is None:
        raise LookupError(
            f"结构化解析 Profile {profile.name} 不存在版本 {resolved_version}"
        )
    return record


def serialize_structured_profile(
    profile: StructuredParseProfile,
    version: StructuredParseProfileVersion | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "id": profile.id,
        "space_id": profile.space_id,
        "name": profile.name,
        "description": profile.description,
        "active_version": profile.active_version,
        "created_by": profile.created_by,
        "created_at": profile.created_at.isoformat() if profile.created_at else None,
        "updated_at": profile.updated_at.isoformat() if profile.updated_at else None,
    }
    if version is not None:
        payload.update(
            {
                "version": version.version,
                "checksum": version.checksum,
                "config": dict(version.config or {}),
                "version_created_by": version.created_by,
                "version_created_at": (
                    version.created_at.isoformat()
                    if version.created_at
                    else None
                ),
            }
        )
    return payload


def list_structured_profiles(
    db: Session,
    *,
    space_id: str,
    query: str = "",
) -> list[dict[str, Any]]:
    statement = select(StructuredParseProfile).where(
        StructuredParseProfile.space_id == space_id
    )
    if query.strip():
        token = f"%{query.strip()}%"
        statement = statement.where(
            StructuredParseProfile.name.ilike(token)
            | StructuredParseProfile.description.ilike(token)
        )
    profiles = list(
        db.scalars(
            statement.order_by(
                StructuredParseProfile.updated_at.desc(),
                StructuredParseProfile.name.asc(),
            )
        ).all()
    )
    return [serialize_structured_profile(profile) for profile in profiles]


def get_structured_profile(
    db: Session,
    *,
    profile_id: str,
    version: int = 0,
) -> dict[str, Any]:
    profile = db.get(StructuredParseProfile, profile_id)
    if profile is None:
        raise LookupError("结构化解析 Profile 不存在")
    version_record = _profile_version(db, profile, version)
    return serialize_structured_profile(profile, version_record)


def create_structured_profile(
    db: Session,
    *,
    space_id: str,
    name: str,
    description: str,
    config: dict[str, Any],
    created_by: str,
) -> dict[str, Any]:
    normalized_name = " ".join(str(name or "").split()).strip()
    if not normalized_name:
        raise StructuredProfileValidationError("Profile 名称不能为空")
    if len(normalized_name) > 160:
        raise StructuredProfileValidationError("Profile 名称不能超过 160 个字符")
    duplicate = db.scalar(
        select(StructuredParseProfile.id).where(
            StructuredParseProfile.name == normalized_name
        )
    )
    if duplicate is not None:
        raise ValueError(f"结构化解析 Profile 已存在：{normalized_name}")
    spec = StructuredParseProfileSpec.from_value(config).with_metadata(
        version=1,
        checksum="",
    )
    checksum = spec.compute_checksum()
    stored = spec.with_metadata(version=1, checksum=checksum).to_dict()
    profile = StructuredParseProfile(
        id=new_id(),
        space_id=space_id,
        name=normalized_name,
        description=str(description or "").strip()[:4000],
        active_version=1,
        created_by=created_by,
    )
    version = StructuredParseProfileVersion(
        id=new_id(),
        profile_id=profile.id,
        version=1,
        checksum=checksum,
        config=stored,
        created_by=created_by,
    )
    db.add(profile)
    db.flush()
    db.add(version)
    try:
        db.flush()
    except IntegrityError as error:
        raise ValueError(f"结构化解析 Profile 已存在：{normalized_name}") from error
    return serialize_structured_profile(profile, version)


def update_structured_profile(
    db: Session,
    *,
    profile_id: str,
    name: str | None = None,
    description: str | None = None,
    config: dict[str, Any] | None = None,
    created_by: str,
) -> dict[str, Any]:
    profile = db.get(StructuredParseProfile, profile_id)
    if profile is None:
        raise LookupError("结构化解析 Profile 不存在")
    if name is not None:
        normalized_name = " ".join(str(name or "").split()).strip()
        if not normalized_name:
            raise StructuredProfileValidationError("Profile 名称不能为空")
        duplicate = db.scalar(
            select(StructuredParseProfile.id).where(
                StructuredParseProfile.name == normalized_name,
                StructuredParseProfile.id != profile.id,
            )
        )
        if duplicate is not None:
            raise ValueError(f"结构化解析 Profile 已存在：{normalized_name}")
        profile.name = normalized_name
    if description is not None:
        profile.description = str(description).strip()[:4000]
    active = _profile_version(db, profile)
    candidate_input = (
        dict(config)
        if config is not None
        else dict(active.config or {})
    )
    spec = StructuredParseProfileSpec.from_value(candidate_input)
    checksum = spec.compute_checksum()
    if config is not None and checksum != active.checksum:
        next_version = int(
            db.scalar(
                select(func.max(StructuredParseProfileVersion.version)).where(
                    StructuredParseProfileVersion.profile_id == profile.id
                )
            )
            or 0
        ) + 1
        stored = spec.with_metadata(
            version=next_version,
            checksum=checksum,
        ).to_dict()
        version = StructuredParseProfileVersion(
            id=new_id(),
            profile_id=profile.id,
            version=next_version,
            checksum=checksum,
            config=stored,
            created_by=created_by,
        )
        db.add(version)
        profile.active_version = next_version
    else:
        version = active
    profile.updated_at = utc_now()
    db.flush()
    return serialize_structured_profile(profile, version)


def copy_structured_profile(
    db: Session,
    *,
    profile_id: str,
    name: str,
    description: str = "",
    version: int = 0,
    created_by: str,
) -> dict[str, Any]:
    source = get_structured_profile(
        db,
        profile_id=profile_id,
        version=version,
    )
    return create_structured_profile(
        db,
        space_id=str(source.get("space_id") or "default"),
        name=name,
        description=description or str(source.get("description") or ""),
        config=dict(source.get("config") or {}),
        created_by=created_by,
    )


def resolve_structured_profile(
    db: Session,
    *,
    profile_id: str = "",
    version: int = 0,
    inline_profile: dict[str, Any] | None = None,
) -> tuple[str, int, str, StructuredParseProfileSpec]:
    """Resolve an immutable profile snapshot for a task or route."""

    if profile_id.strip():
        payload = get_structured_profile(
            db,
            profile_id=profile_id.strip(),
            version=version,
        )
        config = dict(payload.get("config") or {})
        spec = StructuredParseProfileSpec.from_value(config).with_metadata(
            version=int(payload.get("version") or 0),
            checksum=str(payload.get("checksum") or ""),
        )
        return (
            str(payload["id"]),
            int(payload.get("version") or 0),
            str(payload.get("checksum") or ""),
            spec,
        )
    if inline_profile:
        spec = StructuredParseProfileSpec.from_value(inline_profile)
        checksum = spec.compute_checksum()
        spec = spec.with_metadata(version=0, checksum=checksum)
        return "", 0, checksum, spec
    spec = StructuredParseProfileSpec()
    checksum = spec.compute_checksum()
    return "", 0, checksum, spec.with_metadata(version=0, checksum=checksum)


def profile_snapshot_payload(
    *,
    profile_id: str,
    profile_version: int,
    checksum: str,
    spec: StructuredParseProfileSpec,
) -> dict[str, Any]:
    return {
        "profile_id": profile_id,
        "profile_version": int(profile_version),
        "checksum": checksum,
        "config": spec.to_dict(),
    }

