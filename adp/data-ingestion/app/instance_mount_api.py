from __future__ import annotations

import io
import json
import mimetypes
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import Response
from sqlalchemy import select

from .auth import CallerIdentity
from .config import INSTANCE_MOUNT_TARGET_VALIDATION_ENABLED
from .database import SessionLocal, resolve_data_space, session_for_space
from .instance_mount_service import (
    create_instance_mount,
    list_instance_mounts_by_instance,
    list_instance_mounts_by_object_type,
    list_instance_mounts_by_record,
    remove_instance_mount,
    update_instance_mount_status,
)
from .instance_mount_target import TargetCheck, verify_mount_target
from .instance_mount_validation import source_record_matches
from .models import Dataset, InstanceMount
from .schemas import (
    InstanceMountCreate,
    InstanceMountOut,
    InstanceMountReconcileIssue,
    InstanceMountReconcileOut,
    InstanceMountReconcileRequest,
)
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


def _resolved_media_type(mount_name: str, media_type: str) -> str:
    if media_type:
        return media_type
    guessed, _ = mimetypes.guess_type(mount_name)
    return guessed or ""


def _check_mount_target(
    mount: InstanceMount,
    request: Request,
) -> TargetCheck:
    if not INSTANCE_MOUNT_TARGET_VALIDATION_ENABLED:
        return TargetCheck(None, "挂载目标校验已关闭")
    return verify_mount_target(
        target_kn_id=mount.target_kn_id,
        target_object_type_id=mount.target_object_type_id,
        target_scope=mount.target_scope,
        target_instance_key=mount.target_instance_key,
        request_headers=request.headers,
    )


@router.post("", response_model=InstanceMountOut)
def mount_instance(
    payload: InstanceMountCreate,
    request: Request,
) -> InstanceMount:
    payload = payload.model_copy(
        update={
            "media_type": _resolved_media_type(
                payload.source_title or payload.source_object,
                payload.media_type,
            )
        }
    )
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
        if not source_record_matches(
            space_db,
            dataset,
            record_id=payload.record_id,
            stable_record_id_value=payload.stable_record_id,
        ):
            raise HTTPException(
                status_code=400,
                detail="数据记录不存在、已失效或不属于该数据集",
            )
        target_check = _check_mount_target(
            InstanceMount(
                source_space_id=payload.source_space_id,
                dataset_id=payload.dataset_id,
                record_id=payload.record_id,
                stable_record_id=payload.stable_record_id,
                target_kn_id=payload.target_kn_id,
                target_object_type_id=payload.target_object_type_id,
                target_scope=payload.target_scope,
                target_instance_key=payload.target_instance_key,
                target_instance_uk="",
                mount_kind=payload.mount_kind,
            ),
            request,
        )
        if target_check.exists is False:
            raise HTTPException(status_code=400, detail=target_check.message)
        if target_check.exists is None:
            raise HTTPException(status_code=503, detail=target_check.message)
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
    include_unhealthy: bool = False,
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
            include_unhealthy=include_unhealthy,
        )
    finally:
        db.close()


@router.get("/by-instance", response_model=list[InstanceMountOut])
def mounts_by_instance(
    target_kn_id: str = Query(min_length=1),
    target_object_type_id: str = Query(min_length=1),
    target_instance_key: str = Query(min_length=2),
    include_unhealthy: bool = False,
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
                include_unhealthy=include_unhealthy,
            )
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
    finally:
        db.close()


@router.get("/by-object-type", response_model=list[InstanceMountOut])
def mounts_by_object_type(
    target_kn_id: str = Query(min_length=1),
    target_object_type_id: str = Query(min_length=1),
    include_unhealthy: bool = False,
) -> list[InstanceMount]:
    db = SessionLocal()
    try:
        return list_instance_mounts_by_object_type(
            db,
            target_kn_id=target_kn_id,
            target_object_type_id=target_object_type_id,
            include_unhealthy=include_unhealthy,
        )
    finally:
        db.close()


@router.post("/reconcile", response_model=InstanceMountReconcileOut)
def reconcile_mounts(
    payload: InstanceMountReconcileRequest,
    request: Request,
) -> InstanceMountReconcileOut:
    db = SessionLocal()
    space_sessions = {}
    datasets = {}
    target_cache: dict[tuple[str, str, str, str], TargetCheck] = {}
    counts = {"active": 0, "stale": 0, "orphaned": 0, "skipped": 0}
    issues: list[InstanceMountReconcileIssue] = []
    try:
        statement = select(InstanceMount).where(
            InstanceMount.status != "removed"
        )
        requested_ids = list(dict.fromkeys(payload.mount_ids))
        if requested_ids:
            statement = statement.where(InstanceMount.id.in_(requested_ids))
        mounts = list(
            db.scalars(
                statement.order_by(InstanceMount.created_at.asc())
                .limit(500)
            ).all()
        )
        actor = _actor(request)
        for mount in mounts:
            try:
                space_db = space_sessions.get(mount.source_space_id)
                if space_db is None:
                    space_db = session_for_space(mount.source_space_id)
                    space_sessions[mount.source_space_id] = space_db
                dataset_key = (mount.source_space_id, mount.dataset_id)
                dataset = datasets.get(dataset_key)
                if dataset is None:
                    dataset = space_db.get(Dataset, mount.dataset_id)
                    datasets[dataset_key] = dataset
                source_exists = (
                    dataset is not None
                    and source_record_matches(
                        space_db,
                        dataset,
                        record_id=mount.record_id,
                        stable_record_id_value=mount.stable_record_id,
                    )
                )
            except Exception as error:
                counts["skipped"] += 1
                issues.append(
                    InstanceMountReconcileIssue(
                        mount_id=mount.id,
                        status="skipped",
                        message=f"无法检查源记录：{error}",
                    )
                )
                continue

            if not source_exists:
                status = "stale"
            else:
                target_key = (
                    mount.target_kn_id,
                    mount.target_object_type_id,
                    mount.target_scope,
                    mount.target_instance_uk,
                )
                target_check = target_cache.get(target_key)
                if target_check is None:
                    target_check = _check_mount_target(mount, request)
                    target_cache[target_key] = target_check
                if target_check.exists is None:
                    counts["skipped"] += 1
                    issues.append(
                        InstanceMountReconcileIssue(
                            mount_id=mount.id,
                            status="skipped",
                            message=target_check.message,
                        )
                    )
                    continue
                status = "active" if target_check.exists else "orphaned"

            update_instance_mount_status(
                db,
                mount,
                status=status,
                actor=actor,
            )
            counts[status] += 1
        db.commit()
        return InstanceMountReconcileOut(
            checked=len(mounts),
            active=counts["active"],
            stale=counts["stale"],
            orphaned=counts["orphaned"],
            skipped=counts["skipped"],
            issues=issues[:50],
        )
    finally:
        db.close()
        for space_db in space_sessions.values():
            space_db.close()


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
            media_type=_resolved_media_type(
                mount.source_title or mount.source_object,
                mount.media_type,
            )
            or "application/octet-stream",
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
        media_type = _resolved_media_type(
            mount.source_title or mount.source_object,
            mount.media_type,
        )
        if not media_type.startswith("image/"):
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
