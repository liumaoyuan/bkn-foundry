from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from .database import load_pipeline_template
from .file_inspector import inspect_file
from .models import Dataset, IngestionRun, StageRun
from .storage import storage


def content_fingerprint(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def ingestion_dedupe_fingerprint(
    content: bytes,
    *,
    parse_plans: list[dict[str, Any]] | dict[str, Any] | None = None,
    source_identity: str = "",
) -> str:
    """Return an identity that changes with content, parse plan, and source scope."""
    normalized_plans: list[dict[str, Any]] = []
    if isinstance(parse_plans, dict):
        normalized_plans = [parse_plans]
    elif isinstance(parse_plans, list):
        normalized_plans = [
            item for item in parse_plans if isinstance(item, dict)
        ]
    normalized_plans.sort(
        key=lambda item: json.dumps(
            item,
            ensure_ascii=False,
            sort_keys=True,
            default=str,
        )
    )
    payload = {
        "content_sha256": content_fingerprint(content),
        "parse_plans": normalized_plans,
        "source_identity": source_identity.strip(),
    }
    return hashlib.sha256(
        json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        ).encode("utf-8")
    ).hexdigest()


def media_validation_failed(
    *,
    data_type: str,
    payload: dict[str, Any],
) -> bool:
    if data_type not in {"image", "video"}:
        return False
    metadata = (
        payload.get("metadata")
        if isinstance(payload.get("metadata"), dict)
        else {}
    )
    status = str(
        metadata.get("validation_status")
        or payload.get("validation_status")
        or ""
    ).strip().lower()
    return status in {"failed", "invalid"}


def find_duplicate_ingestion_run(
    db: Session,
    *,
    dataset_id: str,
    fingerprint: str,
    source_id: str | None = None,
    source_object: str | None = None,
    dedupe_fingerprint: str | None = None,
) -> IngestionRun | None:
    effective_fingerprint = (dedupe_fingerprint or fingerprint).strip()
    if not effective_fingerprint:
        return None
    fingerprint_match = IngestionRun.dedupe_fingerprint == effective_fingerprint
    if not dedupe_fingerprint:
        # A content-hash lookup intentionally ignores the parse plan. This
        # keeps callers that only know the raw file hash working across both
        # legacy runs and new header-aware runs.
        fingerprint_match = or_(
            fingerprint_match,
            IngestionRun.fingerprint == effective_fingerprint,
        )
    statement = select(IngestionRun).where(
        IngestionRun.dataset_id == dataset_id,
        fingerprint_match,
        IngestionRun.status.in_(["queued", "running", "success"]),
    )
    if source_id is not None:
        statement = statement.where(IngestionRun.source_id == source_id)
    if source_object is not None:
        statement = statement.where(
            IngestionRun.source_object == source_object
        )
    return db.scalar(
        statement
        .order_by(IngestionRun.created_at.desc())
        .limit(1)
    )


class IngestionValidationError(RuntimeError):
    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code


def create_ingestion_run(
    db: Session,
    *,
    filename: str,
    content: bytes,
    dataset_id: str,
    template_code: str,
    source_id: str | None = None,
    space_id: str = "default",
    source_object: str = "",
    source_context: dict[str, Any] | None = None,
    inspection_override: dict[str, Any] | None = None,
    source_path_override: str = "",
    dedupe_fingerprint: str = "",
) -> IngestionRun:
    dataset = db.get(Dataset, dataset_id)
    if dataset is None:
        raise IngestionValidationError(404, "目标数据集不存在")
    if not content:
        raise IngestionValidationError(400, "上传文件为空")
    if inspection_override is not None:
        inspection = inspection_override
    else:
        try:
            inspection = inspect_file(filename, content)
        except Exception as error:
            raise IngestionValidationError(
                422,
                f"文件无法识别：{type(error).__name__}: {error}",
            ) from error

    template = load_pipeline_template(template_code, enabled_only=True)
    if template is None:
        raise IngestionValidationError(404, "入库管线不存在或已停用")
    if inspection["file_type"] not in template.supported_types:
        labels = {
            "csv": "CSV",
            "excel": "Excel",
            "pdf": "PDF",
            "document": "DOCX",
            "image": "图片",
            "video": "视频",
        }
        supported = "、".join(labels.get(item, item) for item in template.supported_types)
        raise IngestionValidationError(
            400,
            f"{inspection['file_type']} 文件不能使用 {template.name}，"
            f"请选择 {supported} 支持的管线",
        )

    safe_filename = Path(filename).name
    fingerprint = content_fingerprint(content)
    run = IngestionRun(
        dataset_id=dataset_id,
        source_id=source_id,
        template_code=template_code,
        status="queued",
        original_name=safe_filename,
        fingerprint=fingerprint,
        dedupe_fingerprint=dedupe_fingerprint or fingerprint,
        source_object=source_object or safe_filename,
        source_context=source_context or {},
        file_type=inspection["file_type"],
        media_type=inspection["media_type"],
        file_size=len(content),
    )
    db.add(run)
    db.flush()
    run.source_path = (
        source_path_override
        if source_path_override
        else storage.save_bytes(
            "raw",
            run.id,
            safe_filename,
            content,
            space_id=space_id,
        )
    )
    for sequence, step in enumerate(template.steps, start=1):
        db.add(
            StageRun(
                run_id=run.id,
                sequence=sequence,
                stage_key=step["key"],
                name=(
                    str(step.get("name") or "").strip()
                    or str(step.get("tool_name") or "").strip()
                    or step["key"]
                ),
                status="pending",
            )
        )
    db.commit()
    db.refresh(run)
    return run
