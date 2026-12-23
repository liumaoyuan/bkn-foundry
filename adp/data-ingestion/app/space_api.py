# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from .catalog_sync import CatalogSyncError, sync_space_catalog
from .database import (
    SessionLocal,
    connect_space_database,
    control_database_url,
    database_label,
    initialize_space_database,
    invalidate_space_cache,
    list_data_spaces,
    require_initialized_control_database,
    validate_database_url,
)
from .dataset_naming import normalize_resource_name
from .models import DataSpace, InstanceMount, InstanceMountSource, new_id
from .schemas import DataSpaceConnectionTest, DataSpaceCreate, DataSpaceOut
from .secret_store import encrypt_secret


router = APIRouter(prefix="/api/spaces", tags=["data-spaces"])


def _validated_space_database_url(database_url: str) -> str:
    try:
        value = validate_database_url(database_url)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    if database_label(value) == database_label(control_database_url()):
        raise HTTPException(
            status_code=409,
            detail="控制库只保存平台元数据，不能作为数据空间",
        )
    return value


def _database_error_detail(error: Exception, phase: str) -> str:
    message = str(error).lower()
    if phase == "connect":
        return "目标数据库连接失败，请检查服务器、端口、库名、账号和密码。"
    permission_markers = (
        "access denied",
        "command denied",
        "permission denied",
        "not enough privileges",
        "insufficient privilege",
        "must be owner",
        "1142",
    )
    if any(marker in message for marker in permission_markers):
        return (
            "数据库连接成功，但当前账号没有建表或修改表结构的权限。"
            "请授予 CREATE、ALTER、INDEX 权限，或改用平台已初始化且可读写的数据库账号。"
        )
    return "数据库已连接，但数据空间初始化失败，请检查数据库版本、字符集和建表权限。"


def _ensure_database_not_registered(db: Session, label: str) -> None:
    duplicate = db.scalar(
        select(DataSpace.id).where(DataSpace.database_label == label)
    )
    if duplicate:
        raise HTTPException(
            status_code=409,
            detail="该数据库已登记为数据空间，请直接选择已有数据空间",
        )


@router.get(
    "",
    response_model=list[DataSpaceOut],
    dependencies=[Depends(require_initialized_control_database)],
)
def read_data_spaces() -> list[DataSpace]:
    return list_data_spaces()


@router.post(
    "",
    response_model=DataSpaceOut,
    dependencies=[Depends(require_initialized_control_database)],
)
def create_data_space(payload: DataSpaceCreate) -> DataSpace:
    database_url = _validated_space_database_url(payload.database_url)
    label = database_label(database_url)
    name = str(payload.name or "").strip()
    normalized_name = normalize_resource_name(name)
    if not normalized_name:
        raise HTTPException(status_code=400, detail="数据空间名称不能为空")
    db = SessionLocal()
    space_id = new_id()
    try:
        if any(
            normalize_resource_name(item.name) == normalized_name
            for item in db.scalars(select(DataSpace)).all()
        ):
            raise HTTPException(status_code=409, detail="数据空间名称已存在")
        duplicate = db.scalar(
            select(DataSpace.id).where(DataSpace.slug == payload.slug)
        )
        if duplicate:
            raise HTTPException(status_code=409, detail="数据空间标识已存在")
        _ensure_database_not_registered(db, label)
        space = DataSpace(
            id=space_id,
            name=name,
            name_normalized=normalized_name,
            slug=payload.slug.strip().lower(),
            database_url_encrypted=encrypt_secret(database_url),
            database_label=label,
            is_default=db.scalar(
                select(DataSpace.id).where(DataSpace.is_default.is_(True))
            )
            is None,
            status="initializing",
        )
        try:
            connect_space_database(space)
        except Exception as error:
            invalidate_space_cache(space_id)
            raise HTTPException(
                status_code=503,
                detail=_database_error_detail(error, "connect"),
            ) from error
        try:
            initialize_space_database(space)
        except Exception as error:
            invalidate_space_cache(space_id)
            raise HTTPException(
                status_code=409,
                detail=_database_error_detail(error, "initialize"),
            ) from error
        space.status = "ready"
        space.last_error = ""
        db.add(space)
        db.commit()
        db.refresh(space)
        return space
    except HTTPException:
        raise
    except IntegrityError as error:
        db.rollback()
        invalidate_space_cache(space_id)
        raise HTTPException(
            status_code=409,
            detail="数据空间名称或标识已存在",
        ) from error
    except Exception as error:
        db.rollback()
        invalidate_space_cache(space_id)
        raise HTTPException(status_code=500, detail="数据空间创建失败") from error
    finally:
        db.close()


@router.post(
    "/test-connection",
    dependencies=[Depends(require_initialized_control_database)],
)
def test_data_space_connection(payload: DataSpaceConnectionTest) -> dict[str, Any]:
    database_url = _validated_space_database_url(payload.database_url)
    label = database_label(database_url)
    db = SessionLocal()
    temporary_id = new_id()
    try:
        _ensure_database_not_registered(db, label)
        space = DataSpace(
            id=temporary_id,
            name="连接测试",
            slug=f"connection-test-{temporary_id}",
            database_url_encrypted=encrypt_secret(database_url),
            database_label=label,
            is_default=False,
            status="initializing",
        )
        try:
            connect_space_database(space)
        except Exception as error:
            raise HTTPException(
                status_code=503,
                detail=_database_error_detail(error, "connect"),
            ) from error
        try:
            initialize_space_database(space)
        except Exception as error:
            raise HTTPException(
                status_code=409,
                detail=_database_error_detail(error, "initialize"),
            ) from error
        return {
            "connected": True,
            "schema_initialized": True,
            "database_label": label,
        }
    finally:
        invalidate_space_cache(temporary_id)
        db.close()


@router.put(
    "/{space_id}/default",
    response_model=DataSpaceOut,
    dependencies=[Depends(require_initialized_control_database)],
)
def set_default_data_space(space_id: str) -> DataSpace:
    db = SessionLocal()
    try:
        space = db.get(DataSpace, space_id)
        if space is None:
            raise HTTPException(status_code=404, detail="数据空间不存在")
        if space.status != "ready":
            raise HTTPException(status_code=409, detail="数据空间不可用，不能设为默认")
        db.execute(
            update(DataSpace)
            .where(DataSpace.id != space_id)
            .values(is_default=False)
        )
        space.is_default = True
        db.commit()
        db.refresh(space)
        return space
    finally:
        db.close()


@router.delete(
    "/{space_id}",
    status_code=204,
    dependencies=[Depends(require_initialized_control_database)],
)
def delete_data_space(space_id: str) -> None:
    db = SessionLocal()
    try:
        space = db.get(DataSpace, space_id)
        if space is None:
            raise HTTPException(status_code=404, detail="数据空间不存在")
        deleted_default = space.is_default
        invalidate_space_cache(space.id)

        source_links = db.scalars(
            select(InstanceMountSource).where(
                InstanceMountSource.source_space_id == space.id
            )
        ).all()
        mount_ids = {source.mount_id for source in source_links}
        for source in source_links:
            source.status = "removed"
        if mount_ids:
            mounts = db.scalars(
                select(InstanceMount).where(InstanceMount.id.in_(mount_ids))
            ).all()
            for mount in mounts:
                if not any(source.status != "removed" for source in mount.sources):
                    mount.status = "removed"

        db.delete(space)
        if deleted_default:
            replacement = db.scalar(
                select(DataSpace)
                .where(DataSpace.id != space.id, DataSpace.status == "ready")
                .order_by(DataSpace.created_at.asc())
            )
            if replacement is not None:
                replacement.is_default = True
        db.commit()
    except HTTPException:
        db.rollback()
        raise
    except Exception as error:
        db.rollback()
        raise HTTPException(status_code=500, detail="数据空间删除失败") from error
    finally:
        db.close()


@router.post(
    "/{space_id}/test",
    dependencies=[Depends(require_initialized_control_database)],
)
def test_data_space(space_id: str) -> dict[str, Any]:
    db = SessionLocal()
    try:
        space = db.get(DataSpace, space_id)
        if space is None:
            raise HTTPException(status_code=404, detail="数据空间不存在")
        try:
            connect_space_database(space)
        except Exception as error:
            invalidate_space_cache(space.id)
            space.status = "connection_error"
            space.last_error = _database_error_detail(error, "connect")
            db.commit()
            raise HTTPException(
                status_code=503, detail=space.last_error
            ) from error
        try:
            initialize_space_database(space)
        except Exception as error:
            invalidate_space_cache(space.id)
            space.status = "schema_error"
            space.last_error = _database_error_detail(error, "initialize")
            db.commit()
            raise HTTPException(
                status_code=409, detail=space.last_error
            ) from error
        space.status = "ready"
        space.last_error = ""
        db.commit()
        return {
            "id": space.id,
            "status": space.status,
            "database_label": space.database_label,
            "connected": True,
            "schema_initialized": True,
        }
    finally:
        db.close()


@router.post(
    "/{space_id}/catalog-sync",
    dependencies=[Depends(require_initialized_control_database)],
)
async def sync_data_space_catalog(
    space_id: str,
    request: Request,
) -> dict[str, Any]:
    db = SessionLocal()
    try:
        space = db.get(DataSpace, space_id)
        if space is None:
            raise HTTPException(status_code=404, detail="数据空间不存在")
        caller = getattr(request.state, "caller", None)
        access_token = getattr(caller, "access_token", "") if caller else ""
        if not access_token:
            authorization = request.headers.get("authorization", "")
            if authorization.startswith("Bearer "):
                access_token = authorization[7:].strip()
        try:
            return await sync_space_catalog(
                space,
                access_token=access_token,
            )
        except CatalogSyncError as error:
            raise HTTPException(status_code=502, detail=str(error)) from error
    finally:
        db.close()
