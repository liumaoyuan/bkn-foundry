from __future__ import annotations

import io
import json
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import Response

from .auth import CallerIdentity
from .database import SessionLocal, resolve_data_space, session_for_space
from .instance_mount_service import (
    create_instance_mount,
    list_instance_mounts_by_instance,
    list_instance_mounts_by_object_type,
    list_instance_mounts_by_record,
    remove_instance_mount,
)
from .models import Dataset, InstanceMount
from .schemas import InstanceMountCreate, InstanceMountOut
from .storage import storage


router = APIRouter(prefix="/api/instance-mounts", tags=["instance-mounts"])


def _actor(request: Request) -> str:
    caller = getattr(request.state, "caller", None)
    if isinstance(caller, CallerIdentity):
        return caller.subject
    return "system"


def _parse_instance_key(value: str) -> dict[str, Any]:
    try:
        parsed = json.loads(value)
    except (TypeError, ValueError, json.JSONDecodeError) as error:
        raise HTTPException(status_code=400, detail="实例主键不是合法 JSON") from error
    if not isinstance(parsed, dict):
        raise HTTPException(status_code=400, detail="实例主键必须是对象")
    return parsed


def _mount_or_404(db, mount_id: str) -> InstanceMount:
    mount = db.get(InstanceMount, mount_id)
    if mount is None or mount.status == "removed":
        raise HTTPException(status_code=404, detail="实例挂载不存在")
    return mount


@router.post("", response_model=InstanceMountOut)
def mount_instance(
    payload: InstanceMountCreate,
    request: Request,
) -> InstanceMount:
    try:
        resolve_data_space(payload.source_space_id)
    except LookupError as error:
        raise HTTPException(status_code=404, detail="数据空间不存在") from error

    db = SessionLocal()
    space_db = None
    try:
        try:
            space_db = session_for_space(payload.source_space_id)
            dataset = space_db.get(Dataset, payload.dataset_id)
        except Exception as error:
            raise HTTPException(status_code=503, detail="数据空间数据库不可用") from error
        if dataset is None:
            raise HTTPException(status_code=404, detail="数据集不存在")
        try:
            return create_instance_mount(
                db,
                payload,
                created_by=_actor(request),
            )
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
    finally:
        if space_db is not None:
            space_db.close()
        db.close()


@router.get("/by-record", response_model=list[InstanceMountOut])
def mounts_by_record(
    source_space_id: str = Query(min_length=1),
    dataset_id: str = Query(min_length=1),
    record_id: str = "",
    stable_record_id: str = "",
) -> list[InstanceMount]:
    if not record_id and not stable_record_id:
        raise HTTPException(status_code=400, detail="缺少记录 ID")
    db = SessionLocal()
    try:
        return list_instance_mounts_by_record(
            db,
            source_space_id=source_space_id,
            dataset_id=dataset_id,
            record_id=record_id,
            stable_record_id=stable_record_id,
        )
    finally:
        db.close()


@router.get("/by-instance", response_model=list[InstanceMountOut])
def mounts_by_instance(
    target_kn_id: str = Query(min_length=1),
    target_object_type_id: str = Query(min_length=1),
    target_instance_key: str = Query(min_length=2),
) -> list[InstanceMount]:
    identity = _parse_instance_key(target_instance_key)
    db = SessionLocal()
    try:
        try:
            return list_instance_mounts_by_instance(
                db,
                target_kn_id=target_kn_id,
                target_object_type_id=target_object_type_id,
                target_instance_key=identity,
            )
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
    finally:
        db.close()


@router.get("/by-object-type", response_model=list[InstanceMountOut])
def mounts_by_object_type(
    target_kn_id: str = Query(min_length=1),
    target_object_type_id: str = Query(min_length=1),
) -> list[InstanceMount]:
    db = SessionLocal()
    try:
        return list_instance_mounts_by_object_type(
            db,
            target_kn_id=target_kn_id,
            target_object_type_id=target_object_type_id,
        )
    finally:
        db.close()


@router.delete("/{mount_id}")
def unmount_instance(mount_id: str, request: Request) -> dict[str, bool]:
    db = SessionLocal()
    try:
        mount = _mount_or_404(db, mount_id)
        remove_instance_mount(db, mount, actor=_actor(request))
        return {"deleted": True}
    finally:
        db.close()


def _read_mount_asset(mount: InstanceMount) -> bytes:
    if not mount.asset_path or not storage.exists(mount.asset_path):
        raise HTTPException(status_code=404, detail="关联文件不存在")
    try:
        content = storage.read_bytes(mount.asset_path)
    except Exception as error:
        raise HTTPException(status_code=404, detail="关联文件已丢失") from error
    if not content:
        raise HTTPException(status_code=404, detail="关联文件已丢失")
    return content


@router.get("/{mount_id}/asset")
def download_instance_mount_asset(mount_id: str) -> Response:
    db = SessionLocal()
    try:
        mount = _mount_or_404(db, mount_id)
        content = _read_mount_asset(mount)
        filename = quote(mount.source_title or "asset")
        return Response(
            content=content,
            media_type=mount.media_type or "application/octet-stream",
            headers={
                "Content-Disposition": f"attachment; filename*=UTF-8''{filename}",
            },
        )
    finally:
        db.close()


@router.get("/{mount_id}/asset/preview")
def preview_instance_mount_asset(mount_id: str) -> Response:
    db = SessionLocal()
    try:
        mount = _mount_or_404(db, mount_id)
        if not mount.media_type.startswith("image/"):
            raise HTTPException(status_code=415, detail="当前关联文件不是图片")
        content = _read_mount_asset(mount)
        try:
            from PIL import Image, ImageOps

            with Image.open(io.BytesIO(content)) as source:
                image = ImageOps.exif_transpose(source)
                image.seek(0)
                image.thumbnail((1600, 1600))
                if image.mode in {"RGBA", "LA"} or (
                    image.mode == "P" and "transparency" in image.info
                ):
                    converted = image.convert("RGBA")
                    background = Image.new("RGB", converted.size, "white")
                    background.paste(converted, mask=converted.getchannel("A"))
                    preview = background
                else:
                    preview = image.convert("RGB")
                output = io.BytesIO()
                preview.save(output, format="JPEG", quality=88, optimize=True)
        except Exception as error:
            raise HTTPException(status_code=422, detail="图片预览生成失败") from error
        return Response(
            content=output.getvalue(),
            media_type="image/jpeg",
            headers={"Cache-Control": "private, max-age=3600"},
        )
    finally:
        db.close()
