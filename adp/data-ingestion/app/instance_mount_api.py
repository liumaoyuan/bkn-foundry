from __future__ import annotations

from datetime import UTC, datetime, timedelta
import io
import json
import mimetypes
from typing import Any
from urllib.parse import quote

import httpx
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import Response
from sqlalchemy import select

from .auth import CallerIdentity
from .config import (
    BKN_GATEWAY_URL,
    VEGA_INTERNAL_URL,
    INSTANCE_MOUNT_TARGET_VALIDATION_ENABLED,
    MEDIA_EVIDENCE_SYNC_ENABLED,
    TEXT_PREVIEW_MAX_CHARS,
)
from .database import SessionLocal, resolve_data_space, session_for_space
from .instance_mount_service import (
    canonical_instance_key,
    create_instance_mount,
    instance_identity_uk,
    list_instance_mounts_by_instance,
    list_instance_mounts_by_object_type,
    list_instance_mounts_by_record,
    page_instance_mounts_by_media_evidence,
    page_instance_mounts_by_record,
    page_instance_mounts_by_target,
    remove_instance_mount,
    update_instance_mount_status,
)
from .instance_mount_target import (
    TargetCheck,
    forwarded_identity_headers,
    verify_mount_target,
    verify_mount_targets_same_object_type,
)
from .instance_mount_validation import (
    SourceRecordSnapshot,
    load_source_record_snapshot,
)
from .ingestion_service import media_validation_failed
from .media_evidence_service import (
    MediaEvidenceSyncResult,
    delete_media_evidence,
    remove_deleted_instance_media,
    media_relation_type_id,
    sync_media_evidence,
)
from .models import DataAsset, Dataset, IngestionRun, InstanceMount, utc_now
from .report_graph.instance_mount import (
    load_report_graph_record_snapshot,
    report_graph_record_type,
)
from .schemas import (
    InstanceDeleteOut,
    InstanceCleanupRequest,
    InstanceDeleteRequest,
    InstanceMountCreate,
    InstanceMountBatchCreate,
    InstanceMountBatchItemOut,
    InstanceMountBatchOut,
    InstanceMountOut,
    InstanceMountPageOut,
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


def _string_payload_value(
    payload: dict[str, Any],
    key: str,
) -> str:
    value = payload.get(key)
    return str(value) if isinstance(value, str) else ""


def _source_title(source: SourceRecordSnapshot, source_name: str) -> str:
    value = (
        _string_payload_value(source.payload, "filename")
        or source.source_object
        or source.stable_record_id
        or source_name
    )
    return value[:255]


def _load_mount_source(
    space_db,
    *,
    source_space_id: str,
    source_kind: str,
    container_id: str,
    record_id: str,
    stable_record_id_value: str,
    table_id: str = "",
) -> tuple[SourceRecordSnapshot | None, str]:
    record_type = report_graph_record_type(source_kind)
    if record_type is not None:
        if table_id and table_id != record_type:
            return None, ""
        source = load_report_graph_record_snapshot(
            space_db,
            space_id=source_space_id,
            graph_id=container_id,
            record_type=record_type,
            record_id=record_id,
            stable_record_id_value=stable_record_id_value,
        )
        source_name = (
            str(source.source_locator.get("graph_name") or container_id)
            if source is not None
            else ""
        )
        return source, source_name[:120]
    dataset = space_db.get(Dataset, container_id)
    if dataset is None:
        return None, ""
    source = load_source_record_snapshot(
        space_db,
        dataset,
        record_id=record_id,
        stable_record_id_value=stable_record_id_value,
        table_id=table_id,
    )
    return source, dataset.name[:120]


def _source_preview(source: SourceRecordSnapshot) -> str:
    for key in ("text_preview", "recognized_text"):
        value = _string_payload_value(source.payload, key)
        if value:
            return value[:TEXT_PREVIEW_MAX_CHARS]
    try:
        return json.dumps(
            source.payload,
            ensure_ascii=False,
            indent=2,
            default=str,
        )[:TEXT_PREVIEW_MAX_CHARS]
    except (TypeError, ValueError):
        return ""


def _source_file_size(source: SourceRecordSnapshot) -> int:
    for key in ("size", "file_size"):
        value = source.payload.get(key)
        if isinstance(value, (int, float)) and value >= 0:
            return int(value)
    return 0


def _ensure_mountable_media(source: SourceRecordSnapshot) -> None:
    if media_validation_failed(
        data_type=source.data_type,
        payload=source.payload,
    ):
        raise HTTPException(
            status_code=409,
            detail="媒体文件未通过真实格式或解码校验，禁止作为证据挂载",
        )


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


def _sync_mount_media(
    db,
    mount: InstanceMount,
    request: Request,
    *,
    sync_to_ontology: bool = True,
) -> InstanceMount:
    if not sync_to_ontology:
        result = MediaEvidenceSyncResult(
            status="disabled",
            media_instance_id=mount.media_instance_id or "",
            media_object_type_id=mount.media_object_type_id or "",
            relation_type_id=mount.media_relation_type_id or "",
            synced_at=mount.media_synced_at,
        )
    elif not MEDIA_EVIDENCE_SYNC_ENABLED:
        result = MediaEvidenceSyncResult(
            status="disabled",
            media_instance_id=mount.media_instance_id,
            media_object_type_id=mount.media_object_type_id,
            relation_type_id=mount.media_relation_type_id,
            synced_at=mount.media_synced_at,
        )
    else:
        try:
            result = sync_media_evidence(mount, request.headers)
        except Exception as error:
            result = MediaEvidenceSyncResult(
                status="failed",
                media_instance_id=mount.media_instance_id,
                media_object_type_id=mount.media_object_type_id,
                relation_type_id=mount.media_relation_type_id,
                error=f"{type(error).__name__}: {error}",
                synced_at=mount.media_synced_at,
            )
    mount.media_instance_id = result.media_instance_id
    mount.media_object_type_id = result.media_object_type_id
    mount.media_relation_type_id = result.relation_type_id
    mount.media_sync_status = result.status
    mount.media_sync_error = result.error[:4000]
    mount.media_synced_at = result.synced_at
    db.add(mount)
    db.commit()
    db.refresh(mount)
    return mount


@router.post("", response_model=InstanceMountOut)
def mount_instance(
    payload: InstanceMountCreate,
    request: Request,
) -> InstanceMount:
    try:
        space = resolve_data_space(payload.source_space_id)
    except LookupError as error:
        raise HTTPException(status_code=404, detail="数据空间不存在") from error

    db = SessionLocal()
    space_db = None
    try:
        try:
            space_db = session_for_space(payload.source_space_id)
        except Exception as error:
            raise HTTPException(status_code=503, detail="数据空间数据库不可用") from error
        source, source_name = _load_mount_source(
            space_db,
            source_space_id=payload.source_space_id,
            source_kind=payload.source_kind,
            container_id=payload.dataset_id,
            record_id=payload.record_id,
            stable_record_id_value=payload.stable_record_id,
            table_id=payload.table_id,
        )
        if source is None:
            if report_graph_record_type(payload.source_kind) is not None:
                raise HTTPException(
                    status_code=400,
                    detail="报文图谱记录不存在、已失效或不属于该图谱库",
                )
            if space_db.get(Dataset, payload.dataset_id) is None:
                raise HTTPException(status_code=404, detail="数据集不存在")
            raise HTTPException(
                status_code=400,
                detail="数据记录不存在、已失效或不属于该数据集",
            )
        _ensure_mountable_media(source)
        try:
            target_instance_key = (
                canonical_instance_key(payload.target_instance_key)
                if payload.target_scope == "instance"
                else {}
            )
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        if payload.target_scope == "object_type" and payload.target_instance_key:
            raise HTTPException(
                status_code=400,
                detail="对象类型级挂载不能提交实例主键",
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
                target_instance_key=target_instance_key,
                target_instance_uk="",
                mount_kind=payload.mount_kind,
            ),
            request,
        )
        if target_check.exists is False:
            raise HTTPException(status_code=400, detail=target_check.message)
        if INSTANCE_MOUNT_TARGET_VALIDATION_ENABLED and target_check.exists is None:
            raise HTTPException(status_code=503, detail=target_check.message)
        if source.asset_path and not storage.exists(source.asset_path):
            raise HTTPException(status_code=409, detail="源记录关联文件不存在")
        source_title = _source_title(source, source_name)
        authoritative_payload = payload.model_copy(
            update={
                "source_space_name": space.name,
                "dataset_name": source_name,
                "table_id": source.table_id,
                "table_name": source.table_name,
                "record_id": source.record_id,
                "stable_record_id": source.stable_record_id,
                "content_fingerprint": source.content_fingerprint,
                "run_id": source.run_id,
                "source_kind": source.data_type,
                "source_title": source_title,
                "source_object": source.source_object,
                "asset_path": source.asset_path,
                "media_type": _resolved_media_type(
                    source_title,
                    _string_payload_value(source.payload, "media_type"),
                ),
                "file_size": _source_file_size(source),
                "content_preview": _source_preview(source),
                "source_locator": source.source_locator,
                "target_kn_name": target_check.network_name,
                "target_object_type_name": target_check.object_type_name,
                "target_instance_key": target_instance_key,
                "target_instance_display": (
                    target_check.instance_display
                    if payload.target_scope == "instance"
                    else target_check.object_type_name
                ),
            }
        )
        try:
            mount = create_instance_mount(
                db,
                authoritative_payload,
                created_by=_actor(request),
            )
            return _sync_mount_media(
                db,
                mount,
                request,
                sync_to_ontology=payload.sync_media_evidence,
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
    table_id: str = "",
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
            table_id=table_id,
            record_id=record_id,
            stable_record_id=stable_record_id,
            include_unhealthy=include_unhealthy,
        )
    finally:
        db.close()


@router.get("/by-record/page", response_model=InstanceMountPageOut)
def page_mounts_by_record(
    source_space_id: str = Query(min_length=1),
    dataset_id: str = Query(min_length=1),
    table_id: str = "",
    record_id: str = Query(min_length=1),
    stable_record_id: str = "",
    include_unhealthy: bool = False,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
) -> InstanceMountPageOut:
    db = SessionLocal()
    try:
        total, items = page_instance_mounts_by_record(
            db,
            source_space_id=source_space_id,
            dataset_id=dataset_id,
            table_id=table_id,
            record_id=record_id,
            stable_record_id=stable_record_id,
            include_unhealthy=include_unhealthy,
            page=page,
            page_size=page_size,
        )
        return InstanceMountPageOut(
            items=[InstanceMountOut.model_validate(item) for item in items],
            total=total,
            page=page,
            page_size=page_size,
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


@router.get("/by-target/page", response_model=InstanceMountPageOut)
def page_mounts_by_target(
    target_kn_id: str = Query(min_length=1),
    target_object_type_id: str = Query(min_length=1),
    target_instance_key: str = "",
    include_unhealthy: bool = False,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
) -> InstanceMountPageOut:
    identity = _parse_instance_key(target_instance_key) if target_instance_key else None
    db = SessionLocal()
    try:
        total, items = page_instance_mounts_by_target(
            db,
            target_kn_id=target_kn_id,
            target_object_type_id=target_object_type_id,
            target_instance_key=identity,
            include_unhealthy=include_unhealthy,
            page=page,
            page_size=page_size,
        )
        return InstanceMountPageOut(
            items=[InstanceMountOut.model_validate(item) for item in items],
            total=total,
            page=page,
            page_size=page_size,
        )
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
    target_cache: dict[tuple[str, str, str, str], TargetCheck] = {}
    counts = {
        "active": 0,
        "stale": 0,
        "orphaned": 0,
        "missing_asset": 0,
        "skipped": 0,
    }
    issues: list[InstanceMountReconcileIssue] = []
    try:
        statement = select(InstanceMount).where(
            InstanceMount.status != "removed"
        )
        requested_ids = list(dict.fromkeys(payload.mount_ids))
        statement = statement.where(InstanceMount.id.in_(requested_ids))
        mounts = list(
            db.scalars(
                statement.order_by(InstanceMount.created_at.asc())
            ).all()
        )
        actor = _actor(request)
        for mount in mounts:
            target_key = (
                mount.target_kn_id,
                mount.target_object_type_id,
                mount.target_scope,
                mount.target_instance_uk,
            )
            try:
                target_check = target_cache.get(target_key)
                if target_check is None:
                    target_check = _check_mount_target(mount, request)
                    target_cache[target_key] = target_check
            except Exception as error:
                counts["skipped"] += 1
                issues.append(
                    InstanceMountReconcileIssue(
                        mount_id=mount.id,
                        status="skipped",
                        message=f"无法检查挂载目标：{error}",
                    )
                )
                continue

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
            if target_check.exists is False:
                update_instance_mount_status(
                    db,
                    mount,
                    status="orphaned",
                    actor=actor,
                )
                counts["orphaned"] += 1
                continue
            if target_check.network_name:
                mount.target_kn_name = target_check.network_name
            if target_check.object_type_name:
                mount.target_object_type_name = target_check.object_type_name
            if target_check.instance_display:
                mount.target_instance_display = target_check.instance_display

            previous_source = {
                name: getattr(mount, name)
                for name in (
                    "source_title",
                    "source_object",
                    "asset_path",
                    "media_type",
                    "file_size",
                    "content_preview",
                )
            }
            active_sources = []
            has_missing_asset = False
            for source_link in mount.sources:
                if source_link.status == "removed":
                    continue
                try:
                    space_db = space_sessions.get(source_link.source_space_id)
                    if space_db is None:
                        space_db = session_for_space(source_link.source_space_id)
                        space_sessions[source_link.source_space_id] = space_db
                    source, source_name = _load_mount_source(
                        space_db,
                        source_space_id=source_link.source_space_id,
                        source_kind=source_link.source_kind,
                        container_id=source_link.dataset_id,
                        record_id=source_link.record_id,
                        stable_record_id_value=source_link.stable_record_id,
                        table_id=source_link.table_id,
                    )
                except Exception as error:
                    source_link.status = "stale"
                    issues.append(
                        InstanceMountReconcileIssue(
                            mount_id=mount.id,
                            status="skipped",
                            message=f"无法检查来源库 {source_link.source_space_id}：{error}",
                        )
                    )
                    continue
                if source is None:
                    source_link.status = "stale"
                    continue
                if (
                    source_link.content_fingerprint.startswith(
                        ("legacy:", "fallback:")
                    )
                    or report_graph_record_type(source_link.source_kind) is not None
                ):
                    source_link.content_fingerprint = source.content_fingerprint
                    if len(mount.sources) == 1:
                        mount.content_fingerprint = source.content_fingerprint
                elif (
                    source.content_fingerprint
                    != source_link.content_fingerprint
                ):
                    source_link.status = "stale"
                    continue
                refreshed_source = {
                    "source_space_name": space_db.info.get(
                        "data_space_name", source_link.source_space_name
                    ),
                    "dataset_name": source_name,
                    "table_id": source.table_id,
                    "table_name": source.table_name,
                    "run_id": source.run_id,
                    "source_kind": source.data_type,
                    "source_title": _source_title(source, source_name),
                    "source_object": source.source_object,
                    "asset_path": source.asset_path,
                    "media_type": _resolved_media_type(
                        _source_title(source, source_name),
                        _string_payload_value(source.payload, "media_type"),
                    ),
                    "file_size": _source_file_size(source),
                    "content_preview": _source_preview(source),
                }
                for name, value in refreshed_source.items():
                    setattr(source_link, name, value)
                source_link.last_seen_at = utc_now()
                if source_link.asset_path:
                    try:
                        asset_exists = storage.exists(source_link.asset_path)
                    except Exception as error:
                        source_link.status = "asset_missing"
                        has_missing_asset = True
                        issues.append(
                            InstanceMountReconcileIssue(
                                mount_id=mount.id,
                                status="skipped",
                                message=f"无法检查关联文件：{error}",
                            )
                        )
                        continue
                    if not asset_exists:
                        source_link.status = "asset_missing"
                        has_missing_asset = True
                        continue
                source_link.status = "active"
                active_sources.append(source_link)

            if active_sources:
                primary = active_sources[0]
                for name in (
                    "source_space_id",
                    "source_space_name",
                    "dataset_id",
                    "dataset_name",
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
                ):
                    setattr(mount, name, getattr(primary, name))
                status = "active"
            else:
                status = "missing_asset" if has_missing_asset else "stale"

            media_snapshot_changed = any(
                previous_source[name] != getattr(mount, name)
                for name in previous_source
            )
            expected_relation_type_id = (
                media_relation_type_id(
                    mount.target_object_type_id,
                    tuple(mount.target_instance_key),
                )
                if (
                    mount.target_scope == "instance"
                    and mount.target_instance_key
                )
                else ""
            )
            media_relation_outdated = bool(
                mount.media_instance_id
                and mount.media_relation_type_id
                and expected_relation_type_id
                and mount.media_relation_type_id != expected_relation_type_id
            )
            if (
                status == "active"
                and mount.asset_path
                and mount.media_instance_id
                and (media_snapshot_changed or media_relation_outdated)
            ):
                mount.media_sync_status = "partial"
                mount.media_sync_error = "源数据或媒体关系定义已更新，请重新同步媒体证据"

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
            missing_asset=counts["missing_asset"],
            skipped=counts["skipped"],
            issues=issues[:50],
        )
    finally:
        db.close()
        for space_db in space_sessions.values():
            space_db.close()


@router.post("/instances/cleanup", include_in_schema=False)
def cleanup_deleted_instance(payload: InstanceCleanupRequest, request: Request) -> dict[str, int]:
    """Consume a confirmed BKN deletion, never delete the business instance again."""
    if not getattr(request.state, "internal_service_call", False):
        raise HTTPException(status_code=403, detail="Internal service only")
    actor = request.headers.get("x-data-ingestion-actor-subject", "").strip()
    account_type = request.headers.get("x-data-ingestion-actor-type", "").strip()
    if not actor or not account_type:
        raise HTTPException(status_code=400, detail="Missing original actor")
    try:
        identity = instance_identity_uk(payload.target_instance_key)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    # A retry must not remove a new mount created after the primary key was reused.
    cutoff = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=payload.deleted_at_ms)
    removed = 0
    with SessionLocal() as db, httpx.Client(
        base_url=VEGA_INTERNAL_URL,
        headers={"x-account-id": actor, "x-account-type": account_type},
        timeout=httpx.Timeout(10, connect=3),
        follow_redirects=False,
    ) as client:
        mounts = db.scalars(
            select(InstanceMount).where(
                InstanceMount.target_kn_id == payload.target_kn_id,
                InstanceMount.target_object_type_id == payload.target_object_type_id,
                InstanceMount.target_scope == "instance",
                InstanceMount.target_instance_uk == identity,
                InstanceMount.status != "removed",
                InstanceMount.updated_at <= cutoff,
            ).with_for_update()
        ).all()
        for mount in mounts:
            try:
                remove_deleted_instance_media(mount, client)
            except Exception as exc:
                raise HTTPException(status_code=502, detail="Media cleanup failed") from exc
            mount.status = "removed"
            mount.verified_by = actor
            mount.updated_at = utc_now()
            removed += 1
        db.commit()
    return {"mounts_removed": removed}


@router.post("/instances/delete", response_model=InstanceDeleteOut)
def delete_object_instances(
    payload: InstanceDeleteRequest,
    request: Request,
) -> InstanceDeleteOut:
    if len(payload.instance_ids) != len(payload.target_instance_keys):
        raise HTTPException(
            status_code=400,
            detail="实例 ID 与实例主键数量不一致",
        )
    try:
        target_identities = [
            canonical_instance_key(identity)
            for identity in payload.target_instance_keys
        ]
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    instance_ids = list(
        dict.fromkeys(
            instance_id.strip()
            for instance_id in payload.instance_ids
            if instance_id.strip()
        )
    )
    if not instance_ids:
        raise HTTPException(status_code=400, detail="没有可删除的实例")
    target_instance_uks = list(
        dict.fromkeys(
            instance_identity_uk(identity)
            for identity in target_identities
        )
    )

    resource_id = quote(payload.resource_id, safe="")
    with httpx.Client(
        base_url=BKN_GATEWAY_URL,
        headers=forwarded_identity_headers(request.headers),
        timeout=httpx.Timeout(20, connect=5),
        follow_redirects=True,
    ) as client:
        response = client.post(
            f"/api/vega-backend/v1/resources/{resource_id}/data",
            headers={"x-http-method-override": "DELETE"},
            json={
                "filter_condition": {
                    "field": "id",
                    "operation": "in",
                    "value": instance_ids,
                }
            },
        )
    if response.status_code in {401, 403}:
        raise HTTPException(status_code=403, detail="无权删除该对象类实例")
    if response.status_code == 404:
        raise HTTPException(status_code=404, detail="对象类数据资源不存在")
    if response.status_code not in {200, 202, 204}:
        raise HTTPException(
            status_code=502,
            detail=(
                "删除对象类实例失败"
                f"（HTTP {response.status_code}）：{response.text[:300]}"
            ),
        )

    db = SessionLocal()
    try:
        mounts = list(
            db.scalars(
                select(InstanceMount).where(
                    InstanceMount.target_kn_id == payload.target_kn_id,
                    InstanceMount.target_object_type_id
                    == payload.target_object_type_id,
                    InstanceMount.target_instance_uk.in_(target_instance_uks),
                    InstanceMount.status != "removed",
                )
            ).all()
        )
        media_cleanup_errors: list[str] = []
        for mount in mounts:
            if mount.media_instance_id:
                try:
                    delete_media_evidence(mount, request.headers)
                except Exception as error:
                    media_cleanup_errors.append(
                        f"{mount.id}: {type(error).__name__}: {error}"[:500]
                    )
            mount.status = "removed"
            mount.verified_by = _actor(request)
            mount.updated_at = utc_now()
        db.commit()
        return InstanceDeleteOut(
            deleted=len(instance_ids),
            mounts_removed=len(mounts),
            media_cleanup_errors=media_cleanup_errors[:20],
        )
    finally:
        db.close()


@router.post("/batch", response_model=InstanceMountBatchOut)
def mount_instances_batch(
    payload: InstanceMountBatchCreate,
    request: Request,
) -> InstanceMountBatchOut:
    first = payload.mounts[0]
    results = [
        InstanceMountBatchItemOut(index=index)
        for index in range(len(payload.mounts))
    ]
    valid_indexes: list[int] = []
    target_keys: dict[str, dict[str, Any]] = {}
    for index, item in enumerate(payload.mounts):
        if (
            item.source_space_id != first.source_space_id
            or item.dataset_id != first.dataset_id
            or item.target_kn_id != first.target_kn_id
            or item.target_object_type_id != first.target_object_type_id
            or item.target_scope != first.target_scope
        ):
            results[index].error = "批量挂载的记录必须属于同一数据集和本体目标"
            continue
        try:
            identity = (
                canonical_instance_key(item.target_instance_key)
                if item.target_scope == "instance"
                else {}
            )
        except ValueError as error:
            results[index].error = str(error)
            continue
        if item.target_scope == "object_type" and item.target_instance_key:
            results[index].error = "对象类型级挂载不能提交实例主键"
            continue
        valid_indexes.append(index)
        target_keys[str(index)] = identity

    target_checks: dict[str, TargetCheck] = {}
    if valid_indexes:
        if INSTANCE_MOUNT_TARGET_VALIDATION_ENABLED:
            target_checks = verify_mount_targets_same_object_type(
                target_kn_id=first.target_kn_id,
                target_object_type_id=first.target_object_type_id,
                target_scope=first.target_scope,
                target_instance_keys=target_keys,
                request_headers=request.headers,
            )
        else:
            target_checks = {
                key: TargetCheck(None, "挂载目标校验已关闭")
                for key in target_keys
            }

    db = SessionLocal()
    space_sessions: dict[str, Any] = {}
    try:
        for index in valid_indexes:
            item = payload.mounts[index]
            result_key = str(index)
            target_check = target_checks.get(
                result_key,
                TargetCheck(None, "未返回目标校验结果"),
            )
            if target_check.exists is False:
                results[index].error = target_check.message
                continue
            if (
                INSTANCE_MOUNT_TARGET_VALIDATION_ENABLED
                and target_check.exists is None
            ):
                results[index].error = target_check.message
                continue
            try:
                space = resolve_data_space(item.source_space_id)
                space_db = space_sessions.get(item.source_space_id)
                if space_db is None:
                    space_db = session_for_space(item.source_space_id)
                    space_sessions[item.source_space_id] = space_db
                source, source_name = _load_mount_source(
                    space_db,
                    source_space_id=item.source_space_id,
                    source_kind=item.source_kind,
                    container_id=item.dataset_id,
                    record_id=item.record_id,
                    stable_record_id_value=item.stable_record_id,
                    table_id=item.table_id,
                )
                if source is None:
                    results[index].error = (
                        "报文图谱记录不存在、已失效或不属于该图谱库"
                        if report_graph_record_type(item.source_kind) is not None
                        else (
                            "数据集不存在"
                            if space_db.get(Dataset, item.dataset_id) is None
                            else "数据记录不存在、已失效或不属于该数据集"
                        )
                    )
                    continue
                _ensure_mountable_media(source)
                if source.asset_path and not storage.exists(source.asset_path):
                    results[index].error = "源记录关联文件不存在"
                    continue
                source_title = _source_title(source, source_name)
                authoritative = item.model_copy(
                    update={
                        "source_space_name": space.name,
                        "dataset_name": source_name,
                        "table_id": source.table_id,
                        "table_name": source.table_name,
                        "record_id": source.record_id,
                        "stable_record_id": source.stable_record_id,
                        "content_fingerprint": source.content_fingerprint,
                        "run_id": source.run_id,
                        "source_kind": source.data_type,
                        "source_title": source_title,
                        "source_object": source.source_object,
                        "asset_path": source.asset_path,
                        "media_type": _resolved_media_type(
                            source_title,
                            _string_payload_value(source.payload, "media_type"),
                        ),
                        "file_size": _source_file_size(source),
                        "content_preview": _source_preview(source),
                        "source_locator": source.source_locator,
                        "target_kn_name": target_check.network_name,
                        "target_object_type_name": target_check.object_type_name,
                        "target_instance_key": target_keys[result_key],
                        "target_instance_display": (
                            target_check.instance_display
                            if item.target_scope == "instance"
                            else target_check.object_type_name
                        ),
                    }
                )
                mount = create_instance_mount(
                    db,
                    authoritative,
                    created_by=_actor(request),
                )
                results[index].mount = InstanceMountOut.model_validate(
                    _sync_mount_media(
                        db,
                        mount,
                        request,
                        sync_to_ontology=item.sync_media_evidence,
                    )
                )
            except HTTPException as error:
                results[index].error = str(error.detail)
            except Exception as error:
                results[index].error = f"{type(error).__name__}: {error}"
        succeeded = sum(1 for item in results if item.mount is not None)
        return InstanceMountBatchOut(
            items=results,
            succeeded=succeeded,
            failed=len(results) - succeeded,
        )
    finally:
        db.close()
        for space_db in space_sessions.values():
            space_db.close()


@router.get("/media-evidence/page", response_model=InstanceMountPageOut)
def page_media_evidence_mounts(
    target_kn_id: str = Query(min_length=1),
    include_unhealthy: bool = True,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
) -> InstanceMountPageOut:
    db = SessionLocal()
    try:
        total, items = page_instance_mounts_by_media_evidence(
            db,
            target_kn_id=target_kn_id,
            include_unhealthy=include_unhealthy,
            page=page,
            page_size=page_size,
        )
        return InstanceMountPageOut(
            items=[InstanceMountOut.model_validate(item) for item in items],
            total=total,
            page=page,
            page_size=page_size,
        )
    finally:
        db.close()


@router.get("/{mount_id}", response_model=InstanceMountOut)
def get_instance_mount(mount_id: str) -> InstanceMount:
    db = SessionLocal()
    try:
        return _mount_or_404(db, mount_id)
    finally:
        db.close()


@router.post("/{mount_id}/media-evidence/sync", response_model=InstanceMountOut)
def retry_media_evidence_sync(
    mount_id: str,
    request: Request,
) -> InstanceMount:
    db = SessionLocal()
    try:
        mount = _mount_or_404(db, mount_id)
        return _sync_mount_media(db, mount, request)
    finally:
        db.close()


@router.delete("/{mount_id}")
def unmount_instance(mount_id: str, request: Request) -> dict[str, bool]:
    db = SessionLocal()
    try:
        mount = _mount_or_404(db, mount_id)
        try:
            delete_media_evidence(mount, request.headers)
        except Exception as error:
            mount.media_sync_status = "delete_failed"
            mount.media_sync_error = f"{type(error).__name__}: {error}"[:4000]
            db.add(mount)
            db.commit()
            raise HTTPException(
                status_code=409,
                detail="媒体实例清理失败，挂载关系已保留，请稍后重试",
            ) from error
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


@router.get("/{mount_id}/asset/stream")
def stream_instance_mount_video(mount_id: str) -> Response:
    db = SessionLocal()
    space_db = None
    try:
        mount = _mount_or_404(db, mount_id)
        if not (
            _resolved_media_type(
                mount.source_title or mount.source_object,
                mount.media_type,
            ).startswith("video/")
        ):
            raise HTTPException(status_code=415, detail="当前挂载不是视频")
        try:
            space_db = session_for_space(mount.source_space_id)
            run = (
                space_db.get(IngestionRun, mount.run_id)
                if mount.run_id
                else None
            )
            asset = (
                space_db.scalar(
                    select(DataAsset)
                    .where(DataAsset.run_id == mount.run_id)
                    .order_by(DataAsset.created_at.desc())
                    .limit(1)
                )
                if mount.run_id
                else None
            )
        except Exception as error:
            raise HTTPException(status_code=503, detail="数据空间不可用") from error
        metadata = (
            (run.quality_metadata or {}).get("metadata")
            if run is not None and isinstance(run.quality_metadata, dict)
            else {}
        )
        if (
            isinstance(metadata, dict)
            and str(metadata.get("validation_status") or "").lower() == "failed"
        ):
            raise HTTPException(
                status_code=409,
                detail="视频未通过真实解码校验，禁止预览",
            )
        if (
            asset is not None
            and asset.preview_path
            and storage.exists(asset.preview_path)
        ):
            return Response(
                content=storage.read_bytes(asset.preview_path),
                media_type="video/mp4",
                headers={"Cache-Control": "private, max-age=3600"},
            )
        content = _read_mount_asset(mount)
        if isinstance(metadata, dict) and metadata.get(
            "browser_preview_supported"
        ):
            media_type = mount.media_type or "video/mp4"
        else:
            from .media_inspection import video_browser_preview

            try:
                content = video_browser_preview(content)
                media_type = "video/mp4"
            except Exception as error:
                raise HTTPException(
                    status_code=422,
                    detail=(
                        "浏览器兼容预览生成失败："
                        f"{type(error).__name__}: {error}"
                    ),
                ) from error
        return Response(
            content=content,
            media_type=media_type,
            headers={"Cache-Control": "private, max-age=3600"},
        )
    finally:
        if space_db is not None:
            space_db.close()
        db.close()
