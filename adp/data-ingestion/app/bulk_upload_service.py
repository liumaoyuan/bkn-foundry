from __future__ import annotations

import hashlib
import os
from pathlib import Path
import shutil
import threading
import time
from typing import BinaryIO
from uuid import uuid4

from fastapi import HTTPException

from .config import (
    BULK_BATCH_STAGING_GLOBAL_BYTES,
    BULK_BATCH_STAGING_MAX_BYTES,
    BULK_BATCH_STAGING_RETENTION_HOURS,
    MAX_UPLOAD_BYTES,
    STORAGE_DIR,
)
from .upload_names import safe_upload_filename

STAGING_ROOT = (STORAGE_DIR / "bulk-staging").resolve()
UPLOAD_CHUNK_SIZE = 1024 * 1024
_capacity_lock = threading.Lock()


def staging_root() -> Path:
    STAGING_ROOT.mkdir(parents=True, exist_ok=True)
    return STAGING_ROOT


def staging_usage_bytes(root: Path | None = None) -> int:
    base = root or staging_root()
    total = 0
    for item in base.rglob("*"):
        try:
            if item.is_file():
                total += item.stat().st_size
        except OSError:
            continue
    return total


def _batch_staging_bytes(batch_id: str) -> int:
    root = staging_root() / batch_id
    if not root.is_dir():
        return 0
    return sum(
        item.stat().st_size
        for item in root.rglob("*")
        if item.is_file()
    )


def ensure_staging_capacity(*, batch_id: str, incoming: int = 0) -> None:
    incoming = max(0, int(incoming or 0))
    if incoming > MAX_UPLOAD_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"单文件超过上限 {MAX_UPLOAD_BYTES} 字节",
        )
    root = staging_root()
    if _batch_staging_bytes(batch_id) + incoming > BULK_BATCH_STAGING_MAX_BYTES:
        raise HTTPException(
            status_code=507,
            detail="当前批次暂存配额不足，请等待运行项清理或减少本批文件",
        )
    if staging_usage_bytes(root) + incoming > BULK_BATCH_STAGING_GLOBAL_BYTES:
        raise HTTPException(
            status_code=507,
            detail="全局暂存配额不足，请等待后台容量释放",
        )
    free = shutil.disk_usage(root).free
    if free - incoming < max(64 * 1024 * 1024, free // 10):
        raise HTTPException(
            status_code=507,
            detail="暂存盘可用空间不足，已拒绝新的上传",
        )


async def stage_upload(
    upload_file: BinaryIO,
    *,
    space_id: str,
    batch_id: str,
    item_id: str,
    filename: str,
    max_bytes: int = MAX_UPLOAD_BYTES,
) -> tuple[str, int, str]:
    """Stream one upload to a local bounded file and return path, size, SHA-256."""

    safe_name = safe_upload_filename(filename, f"{item_id}.bin")
    batch_root = (staging_root() / batch_id).resolve()
    if not batch_root.is_relative_to(staging_root()):
        raise HTTPException(status_code=400, detail="非法暂存批次路径")
    batch_root.mkdir(parents=True, exist_ok=True)
    final_path = batch_root / f"{item_id}-{safe_name}"
    temp_path = batch_root / f".{item_id}-{uuid4().hex}.uploading"
    final_path.unlink(missing_ok=True)
    with _capacity_lock:
        batch_usage = _batch_staging_bytes(batch_id)
        global_usage = staging_usage_bytes()
        free_bytes = shutil.disk_usage(staging_root()).free
        if batch_usage > BULK_BATCH_STAGING_MAX_BYTES:
            raise HTTPException(
                status_code=507,
                detail="当前批次暂存配额不足，请等待运行项清理或减少本批文件",
            )
        if global_usage > BULK_BATCH_STAGING_GLOBAL_BYTES:
            raise HTTPException(
                status_code=507,
                detail="全局暂存配额不足，请等待后台容量释放",
            )
        if free_bytes < max(64 * 1024 * 1024, free_bytes // 10):
            raise HTTPException(
                status_code=507,
                detail="暂存盘可用空间不足，已拒绝新的上传",
            )
    digest = hashlib.sha256()
    total = 0
    try:
        with temp_path.open("wb") as handle:
            while True:
                chunk = await upload_file.read(UPLOAD_CHUNK_SIZE)
                if not chunk:
                    break
                total += len(chunk)
                if total > max_bytes:
                    raise HTTPException(
                        status_code=413,
                        detail=f"文件超过单文件上限 {max_bytes} 字节",
                    )
                if batch_usage + total > BULK_BATCH_STAGING_MAX_BYTES:
                    raise HTTPException(
                        status_code=507,
                        detail="当前批次暂存配额不足，请等待运行项清理或减少本批文件",
                    )
                if global_usage + total > BULK_BATCH_STAGING_GLOBAL_BYTES:
                    raise HTTPException(
                        status_code=507,
                        detail="全局暂存配额不足，请等待后台容量释放",
                    )
                if free_bytes - total < max(64 * 1024 * 1024, free_bytes // 10):
                    raise HTTPException(
                        status_code=507,
                        detail="暂存盘可用空间不足，已拒绝新的上传",
                    )
                digest.update(chunk)
                handle.write(chunk)
            handle.flush()
            os.fsync(handle.fileno())
        if total == 0:
            raise HTTPException(status_code=400, detail="上传文件为空")
        temp_path.replace(final_path)
        return str(final_path), total, digest.hexdigest()
    except Exception:
        temp_path.unlink(missing_ok=True)
        final_path.unlink(missing_ok=True)
        raise


def cleanup_bulk_staging(
    *,
    active_batch_ids: set[str] | None = None,
    active_paths: set[str] | None = None,
) -> int:
    """Remove abandoned uploads and expired terminal-batch staging files."""

    root = staging_root()
    cutoff = time.time() - BULK_BATCH_STAGING_RETENTION_HOURS * 3600
    active_batch_ids = active_batch_ids or set()
    active_paths = active_paths or set()
    removed = 0
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        resolved = str(path.resolve())
        try:
            modified = path.stat().st_mtime
        except OSError:
            continue
        is_uploading = path.name.endswith(".uploading")
        batch_id = path.parent.name
        if resolved in active_paths:
            continue
        if is_uploading and modified < time.time() - 3600:
            path.unlink(missing_ok=True)
            removed += 1
            continue
        if batch_id not in active_batch_ids and modified < cutoff:
            path.unlink(missing_ok=True)
            removed += 1
    for directory in sorted(root.rglob("*"), reverse=True):
        if directory.is_dir():
            try:
                directory.rmdir()
            except OSError:
                pass
    return removed
