from __future__ import annotations

import fnmatch
import posixpath
import stat
from ftplib import FTP, FTP_TLS
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from .config import MCP_ALLOWED_ROOTS
from .data_source_service import resolved_source_config
from .database import load_pipeline_template
from .dataset_naming import data_type_group_for_dataset, data_type_group_for_file
from .dataset_service import resolve_dataset_reference
from .dataset_table_service import tables_for_dataset
from .models import DataSource, DataSourceRoute, Dataset, DatasetTable
from .query_safety import ordered_models
from .source_connectors import inspect_database_catalog, load_sftp_private_key


MATCH_KEYS = {"file_type", "source_kind", "filename_pattern", "table_name"}
FILE_TYPES = {
    "csv",
    "excel",
    "pdf",
    "document",
    "image",
    "video",
    "structured",
    "tabular_group",
    "document_group",
    "media_group",
}
FILE_TYPE_LABELS = {
    "csv": "CSV",
    "excel": "Excel",
    "pdf": "PDF",
    "document": "DOCX",
    "image": "图片",
    "video": "视频",
    "structured": "结构化数据",
}
AUTO_TEMPLATE_BY_FILE_TYPE = {
    "csv": "tabular_standard",
    "excel": "tabular_standard",
    "pdf": "document_standard",
    "document": "document_standard",
    "image": "media_standard",
    "video": "media_standard",
    "structured": "structured_standard",
}
STANDARD_TEMPLATE_SUPPORT = {
    "tabular_standard": {"csv", "excel"},
    "document_standard": {"pdf", "document"},
    "media_standard": {"image", "video"},
    "structured_standard": {"structured"},
    "ocr_standard": {"image", "pdf"},
}
STANDARD_TEMPLATE_NAMES = {
    "tabular_standard": "结构化表格入库",
    "document_standard": "文档正文与表格入库",
    "media_standard": "影像资产入库",
    "structured_standard": "结构化数据入库",
    "ocr_standard": "OCR 识别入库",
}


def route_signature(match: dict[str, Any]) -> str:
    return "|".join(
        f"{key}={str(match[key]).strip().casefold()}"
        for key in sorted(match)
        if str(match[key]).strip()
    )


def validate_route_match(match: dict[str, Any]) -> dict[str, Any]:
    normalized = {
        str(key).strip(): str(value).strip()
        for key, value in (match or {}).items()
        if str(key).strip() and str(value).strip()
    }
    unknown = set(normalized) - MATCH_KEYS
    if unknown:
        raise ValueError("不支持的匹配字段：" + "、".join(sorted(unknown)))
    if not normalized:
        raise ValueError("路由必须至少包含一个匹配条件")
    file_type = normalized.get("file_type", "").casefold()
    if file_type and file_type not in FILE_TYPES:
        raise ValueError(f"不支持的文件类型匹配条件：{file_type}")
    if file_type:
        normalized["file_type"] = file_type
    return normalized


def _resolve_route_template(
    template_code: str,
    *,
    file_type: str = "",
) -> str:
    requested = template_code.strip() or "auto"
    if requested == "auto":
        requested = AUTO_TEMPLATE_BY_FILE_TYPE.get(file_type, "auto")
    if requested == "auto":
        return requested
    standard_types = STANDARD_TEMPLATE_SUPPORT.get(requested)
    if standard_types is None:
        template = load_pipeline_template(requested, enabled_only=True)
        if template is None:
            raise ValueError(f"路由使用的入库管线不存在或已停用：{requested}")
        template_name = template.name
        template_types = set(template.supported_types)
    else:
        template_name = requested
        template_types = standard_types
    if file_type:
        allowed = (
            {
                "csv",
                "excel",
            }
            if file_type == "tabular_group"
            else {
                "pdf",
                "document",
            }
            if file_type == "document_group"
            else {
                "image",
                "video",
            }
            if file_type == "media_group"
            else {file_type}
        )
        if not allowed.intersection(template_types):
            supported = "、".join(
                FILE_TYPE_LABELS.get(item, item)
                for item in template_types
            )
            raise ValueError(
                f"路由文件类型 {file_type} 不能使用 {template_name}，"
                f"该管线支持 {supported}"
            )
    return requested


def route_template_details(
    template_code: str,
    *,
    file_type: str = "",
    dataset: Dataset | None = None,
) -> dict[str, Any]:
    """Describe a route pipeline without mutating or executing it."""
    requested = str(template_code or "").strip() or "auto"
    resolved = (
        AUTO_TEMPLATE_BY_FILE_TYPE.get(file_type, "auto")
        if requested == "auto"
        else requested
    )
    status = "unknown"
    message = ""
    name = resolved
    supported_types: set[str] = set()
    if resolved == "auto":
        message = "设置文件类型后才能判断自动管线的兼容性"
    else:
        standard_types = STANDARD_TEMPLATE_SUPPORT.get(resolved)
        if standard_types is not None:
            supported_types = set(standard_types)
            name = STANDARD_TEMPLATE_NAMES[resolved]
        else:
            template = load_pipeline_template(resolved, enabled_only=False)
            if template is None:
                status = "missing"
                message = f"入库管线不存在：{resolved}"
            elif not template.enabled:
                status = "disabled"
                message = f"入库管线已停用：{template.name}"
            else:
                name = template.name
                supported_types = set(template.supported_types)
                status = "compatible"
    if resolved != "auto" and status not in {"missing", "disabled"}:
        status = "compatible"
        if file_type:
            allowed = (
                {"csv", "excel"}
                if file_type == "tabular_group"
                else {"pdf", "document"}
                if file_type == "document_group"
                else {"image", "video"}
                if file_type == "media_group"
                else {file_type}
            )
            if not allowed.intersection(supported_types):
                status = "incompatible"
                supported = "、".join(
                    FILE_TYPE_LABELS.get(item, item)
                    for item in sorted(supported_types)
                )
                message = (
                    f"路由文件类型 {FILE_TYPE_LABELS.get(file_type, file_type)} "
                    f"不能使用 {name}，该管线支持 {supported}"
                )
    dataset_status = "not_checked"
    dataset_message = ""
    if dataset is not None and file_type and resolved != "auto":
        if dataset.data_type == "ocr":
            if resolved == "ocr_standard" and file_type in {"image", "pdf"}:
                dataset_status = "compatible"
            else:
                dataset_status = "warning"
                dataset_message = (
                    f"目标数据集 {dataset.name} 是 OCR 识别数据，"
                    "只能使用 OCR 识别入库管线处理图片或扫描 PDF"
                )
        elif data_type_group_for_dataset(dataset.data_type) == "mixed_group":
            dataset_status = "mixed"
            dataset_message = f"目标数据集 {dataset.name} 接受混合数据类型"
        elif data_type_group_for_file(file_type) in {
            data_type_group_for_dataset(dataset.data_type),
            "unknown",
        }:
            dataset_status = "compatible"
        else:
            dataset_status = "warning"
            dataset_message = (
                f"路由文件类型与数据集 {dataset.name} "
                f"({dataset.data_type}) 可能不兼容"
            )
    return {
        "template_code": resolved,
        "template_name": name,
        "supported_types": sorted(supported_types),
        "compatibility_status": status,
        "compatibility_message": message,
        "dataset_compatibility_status": dataset_status,
        "dataset_compatibility_message": dataset_message,
    }


def plan_source_routes(
    db: Session,
    *,
    source: DataSource,
    routes: list[Any],
) -> dict[str, Any]:
    planned: list[dict[str, Any]] = []
    warnings: list[str] = []
    signatures: set[str] = set()
    for route in routes:
        match = validate_route_match(
            route.match.model_dump(exclude_none=True)
            if hasattr(route.match, "model_dump")
            else dict(route.match)
        )
        signature = route_signature(match)
        if signature in signatures:
            raise ValueError(f"存在重复路由条件：{signature}")
        signatures.add(signature)
        reference = route.target_dataset_id.strip() or route.target_dataset_ref.strip()
        if not reference:
            raise ValueError("路由必须明确指定目标数据集 ID 或名称")
        resolved = resolve_dataset_reference(db, reference)
        if resolved["status"] == "ambiguous":
            raise ValueError("路由目标数据集名称存在多个候选，请改用数据集 ID")
        if resolved["status"] != "resolved":
            raise ValueError(f"路由目标数据集不存在：{reference}")
        dataset: Dataset = resolved["dataset"]
        target_table_id = str(
            getattr(route, "target_table_id", "") or ""
        ).strip()
        matching_strategy = str(
            getattr(route, "matching_strategy", "") or "schema_match"
        ).strip()
        if matching_strategy not in {"fixed", "schema_match"}:
            raise ValueError("路由表匹配策略只支持 fixed 或 schema_match")
        if matching_strategy == "fixed" and not target_table_id:
            raise ValueError("fixed 匹配策略必须指定目标表")
        target_table: DatasetTable | None = None
        if target_table_id:
            target_table = next(
                (
                    item
                    for item in tables_for_dataset(db, dataset.id)
                    if item.id == target_table_id
                ),
                None,
            )
            if target_table is None:
                raise ValueError(
                    f"路由目标表不存在或不属于数据集：{target_table_id}"
                )
            matching_strategy = "fixed"
        match_file_type = str(match.get("file_type") or "")
        route_template = str(
            getattr(route, "template_code", "") or "auto"
        ).strip() or "auto"
        if dataset.data_type == "ocr" and match_file_type and (
            match_file_type not in {"image", "pdf"}
            or route_template not in {"auto", "ocr_standard"}
        ):
            warnings.append(
                f"{signature} 的 OCR 识别数据集 {dataset.name} "
                "只能使用 ocr_standard 处理图片或扫描 PDF"
            )
        elif (
            match_file_type
            and data_type_group_for_file(match_file_type) != "unknown"
            and dataset.data_type
            and data_type_group_for_file(match_file_type)
            not in {
                data_type_group_for_dataset(dataset.data_type),
                "mixed_group",
            }
        ):
            warnings.append(
                f"{signature} 的文件类型与数据集 {dataset.name} "
                f"({dataset.data_type}) 可能不兼容"
            )
        template_details = route_template_details(
            route.template_code,
            file_type=str(match.get("file_type") or ""),
            dataset=dataset,
        )
        if template_details["compatibility_status"] in {
            "missing",
            "disabled",
            "incompatible",
        }:
            raise ValueError(template_details["compatibility_message"])
        structured_profile_id = str(
            getattr(route, "structured_profile_id", "") or ""
        ).strip()
        structured_profile_version = int(
            getattr(route, "structured_profile_version", 0) or 0
        )
        structured_profile_snapshot: dict[str, Any] = {}
        structured_file_match = str(
            match.get("file_type") or ""
        ).strip().lower() in {
            "structured",
            "xml",
            "json",
            "jsonl",
            "ndjson",
            "yaml",
            "yml",
            "tsv",
        }
        if (
            structured_profile_id
            or structured_file_match
            or template_details["template_code"] == "structured_standard"
        ):
            from .structured_profile_service import (
                profile_snapshot_payload,
                resolve_structured_profile,
            )

            (
                resolved_profile_id,
                resolved_profile_version,
                checksum,
                spec,
            ) = resolve_structured_profile(
                db,
                profile_id=structured_profile_id,
                version=structured_profile_version,
            )
            structured_profile_id = resolved_profile_id
            structured_profile_version = resolved_profile_version
            structured_profile_snapshot = {
                **profile_snapshot_payload(
                    profile_id=resolved_profile_id,
                    profile_version=resolved_profile_version,
                    checksum=checksum,
                    spec=spec,
                ),
                "schema_snapshot": {},
            }
        planned.append(
            {
                "source_id": source.id,
                "match": match,
                "signature": signature,
                "target_dataset_id": dataset.id,
                "target_dataset_name": dataset.name,
                "target_dataset_type": dataset.data_type,
                "target_table_id": target_table.id if target_table else "",
                "target_table_name": (
                    target_table.display_name if target_table else ""
                ),
                "matching_strategy": matching_strategy,
                "structured_profile_id": structured_profile_id,
                "structured_profile_version": structured_profile_version,
                "schema_snapshot": structured_profile_snapshot,
                **template_details,
                "enabled": bool(route.enabled),
            }
        )
    return {
        "source_id": source.id,
        "routes": planned,
        "warnings": warnings,
        "summary": {
            "total": len(planned),
            "covered": sum(bool(item["enabled"]) for item in planned),
            "uncovered": sum(not bool(item["enabled"]) for item in planned),
            "skipped": sum(not bool(item["enabled"]) for item in planned),
            "failed": 0,
        },
    }


def create_source_routes(
    db: Session,
    *,
    source: DataSource,
    routes: list[Any],
) -> list[DataSourceRoute]:
    plan = plan_source_routes(db, source=source, routes=routes)
    created: list[DataSourceRoute] = []
    for planned in plan["routes"]:
        existing = db.scalar(
            select(DataSourceRoute).where(
                DataSourceRoute.source_id == source.id,
                DataSourceRoute.signature == planned["signature"],
            )
        )
        if existing is not None:
            existing.match = planned["match"]
            existing.target_dataset_id = planned["target_dataset_id"]
            existing.target_table_id = planned["target_table_id"] or None
            existing.matching_strategy = planned["matching_strategy"]
            existing.template_code = planned["template_code"]
            existing.structured_profile_id = planned["structured_profile_id"]
            existing.structured_profile_version = int(
                planned["structured_profile_version"] or 0
            )
            existing.schema_snapshot = dict(
                planned.get("schema_snapshot") or {}
            )
            existing.enabled = planned["enabled"]
            created.append(existing)
            continue
        route = DataSourceRoute(
            source_id=source.id,
            match=planned["match"],
            signature=planned["signature"],
            target_dataset_id=planned["target_dataset_id"],
            target_table_id=planned["target_table_id"] or None,
            matching_strategy=planned["matching_strategy"],
            template_code=planned["template_code"],
            structured_profile_id=planned["structured_profile_id"],
            structured_profile_version=int(
                planned["structured_profile_version"] or 0
            ),
            schema_snapshot=dict(planned.get("schema_snapshot") or {}),
            enabled=planned["enabled"],
        )
        db.add(route)
        created.append(route)
    db.commit()
    for route in created:
        db.refresh(route)
    return created


def source_routes(db: Session, source_id: str) -> list[DataSourceRoute]:
    return ordered_models(
        db,
        select(DataSourceRoute).where(
            DataSourceRoute.source_id == source_id
        ),
        model=DataSourceRoute,
        order_by=(DataSourceRoute.created_at.asc(),),
    )


def resolve_route(
    db: Session,
    *,
    source_id: str,
    file_type: str,
    filename: str = "",
    source_kind: str = "file",
    table_name: str = "",
) -> tuple[DataSourceRoute | None, list[str]]:
    warnings: list[str] = []
    candidates: list[tuple[int, DataSourceRoute]] = []
    group = data_type_group_for_file(file_type)
    for route in source_routes(db, source_id):
        if not route.enabled:
            continue
        match = route.match or {}
        if match.get("file_type") and match["file_type"] not in {file_type, group}:
            continue
        if (
            match.get("source_kind")
            and match["source_kind"].casefold() != source_kind.casefold()
        ):
            continue
        if (
            match.get("filename_pattern")
            and not fnmatch.fnmatch(filename, match["filename_pattern"])
        ):
            continue
        if match.get("table_name") and match["table_name"] != table_name:
            continue
        candidates.append((len(match), route))
    if not candidates:
        return None, warnings
    candidates.sort(key=lambda item: item[0], reverse=True)
    if len(candidates) > 1 and candidates[0][0] == candidates[1][0]:
        warnings.append("多个路由具有相同优先级，已按创建顺序选择第一条")
    return candidates[0][1], warnings


def resolve_scan_target(
    db: Session,
    *,
    job: Any,
    file_type: str,
    filename: str,
    table_name: str = "",
) -> dict[str, str]:
    if job.routing_mode != "routes":
        if not job.dataset_id:
            raise ValueError("扫描任务缺少目标数据集")
        dataset = (
            db.get(Dataset, job.dataset_id)
            if hasattr(db, "get")
            else None
        )
        if hasattr(db, "get") and dataset is None:
            raise ValueError("扫描任务目标数据集不存在")
        target_table_id = str(getattr(job, "target_table_id", "") or "")
        if target_table_id and hasattr(db, "get"):
            table = next(
                (
                    item
                    for item in tables_for_dataset(
                        db,
                        dataset.id,
                        create_default=False,
                    )
                    if item.id == target_table_id
                ),
                None,
            )
            if table is None:
                raise ValueError("扫描任务固定目标表不存在或不属于当前数据集")
        template_code = (
            job.template_code
            if job.template_code != "auto"
            else {
                "csv": "tabular_standard",
                "excel": "tabular_standard",
                "structured": "structured_standard",
                "pdf": "document_standard",
                "document": "document_standard",
                "image": "media_standard",
                "video": "media_standard",
            }.get(file_type, "document_standard")
        )
        return {
            "dataset_id": (
                dataset.id if dataset is not None else job.dataset_id
            ),
            "template_code": template_code,
            "target_table_id": target_table_id,
            "structured_profile_id": str(
                getattr(job, "structured_profile_id", "") or ""
            ),
            "structured_profile_version": int(
                getattr(job, "structured_profile_version", 0) or 0
            ),
            "schema_snapshot": dict(
                getattr(job, "schema_snapshot", {}) or {}
            ),
            "matching_strategy": (
                "fixed" if target_table_id else "schema_match"
            ),
            "reason": "固定目标表" if target_table_id else "按字段结构匹配",
        }
    route, warnings = resolve_route(
        db,
        source_id=job.source_id,
        file_type=file_type,
        filename=filename,
        source_kind=job.scan_type,
        table_name=table_name,
    )
    if route is None:
        raise ValueError(
            f"混合类型扫描没有匹配路由：{filename or file_type}；"
            "请先配置数据源路由"
        )
    if warnings:
        job.last_error = "；".join(warnings)
    target_table_id = str(route.target_table_id or "")
    if target_table_id:
        table = next(
            (
                item
                for item in tables_for_dataset(
                    db,
                    route.target_dataset_id,
                    create_default=False,
                )
                if item.id == target_table_id
            ),
            None,
        )
        if table is None:
            raise ValueError("路由目标表不存在或不属于目标数据集")
    return {
        "route_id": route.id,
        "dataset_id": route.target_dataset_id,
        "template_code": _resolve_route_template(
            route.template_code,
            file_type=file_type,
        ),
        "target_table_id": target_table_id,
        "structured_profile_id": str(
            route.structured_profile_id or ""
        ),
        "structured_profile_version": int(
            route.structured_profile_version or 0
        ),
        "schema_snapshot": dict(route.schema_snapshot or {}),
        "matching_strategy": (
            "fixed"
            if target_table_id
            else str(route.matching_strategy or "schema_match")
        ),
        "reason": "路由指定目标表" if target_table_id else "路由按字段结构匹配",
    }


def route_scan_file(
    db: Session,
    *,
    job: Any,
    file_type: str,
    filename: str,
    table_name: str = "",
) -> tuple[str, str]:
    target = resolve_scan_target(
        db,
        job=job,
        file_type=file_type,
        filename=filename,
        table_name=table_name,
    )
    return target["dataset_id"], target["template_code"]


def _catalog_page(
    entries: list[dict[str, Any]],
    *,
    key: str,
    page: int,
    page_size: int,
    query: str,
    kind: str,
) -> dict[str, Any]:
    normalized_query = query.strip().casefold()
    normalized_kind = kind.strip().casefold()
    filtered = []
    for entry in entries:
        if normalized_kind:
            entry_kind = str(
                entry.get("kind")
                or (
                    "directory"
                    if entry.get("is_directory")
                    else "file"
                )
            ).casefold()
            if entry_kind != normalized_kind:
                continue
        if normalized_query:
            haystack = " ".join(
                str(entry.get(field) or "")
                for field in ("name", "path", "kind", "type")
            ).casefold()
            if normalized_query not in haystack:
                continue
        filtered.append(entry)
    total = len(filtered)
    start = max(0, (page - 1) * page_size)
    selected = filtered[start : start + page_size]
    has_more = start + len(selected) < total
    return {
        key: selected,
        "total": total,
        "page": page,
        "page_size": page_size,
        "has_more": has_more,
        "next_page": page + 1 if has_more else None,
        "truncated": has_more,
    }


def inspect_source_catalog(
    source: DataSource,
    *,
    page: int = 1,
    page_size: int = 100,
    q: str = "",
    kind: str = "",
) -> dict[str, Any]:
    page = max(1, int(page or 1))
    page_size = max(1, min(500, int(page_size or 100)))
    config = resolved_source_config(source)
    if source.source_type in {"mysql", "postgres", "postgresql"}:
        catalog = inspect_database_catalog(
            source.source_type,
            config,
        )
        tables = list(catalog.get("tables") or [])
        return {
            "source_id": source.id,
            "source_type": source.source_type,
            "schema_name": catalog.get("schema_name") or "",
            **_catalog_page(
                tables,
                key="tables",
                page=page,
                page_size=page_size,
                query=q,
                kind=kind,
            ),
        }
    if source.source_type == "local_dir":
        raw_path = str(config.get("path") or "").strip()
        if not raw_path:
            raise ValueError("本地目录数据源缺少 path")
        root = Path(raw_path).expanduser().resolve()
        allowed = [
            Path(item).expanduser().resolve()
            for item in MCP_ALLOWED_ROOTS
            if str(item).strip()
        ]
        if not any(root.is_relative_to(item) for item in allowed):
            raise PermissionError("本地目录不在允许根目录内")
        if not root.is_dir():
            raise FileNotFoundError(f"本地目录不存在：{root}")
        files = [
            {
                "name": item.name,
                "path": str(item),
                "is_directory": item.is_dir(),
                "size": item.stat().st_size if item.is_file() else 0,
            }
            for item in sorted(root.iterdir(), key=lambda value: value.name)
            if not item.name.startswith(".") and not item.is_symlink()
        ]
        return {
            "source_id": source.id,
            "source_type": source.source_type,
            **_catalog_page(
                files,
                key="files",
                page=page,
                page_size=page_size,
                query=q,
                kind=kind,
            ),
        }
    if source.source_type in {"ftp", "sftp"}:
        config = resolved_source_config(source)
        host = str(config.get("host") or "").strip()
        if not host:
            raise ValueError("FTP/SFTP 数据源缺少主机地址")
        remote_path = str(config.get("path") or ".").strip() or "."
        port = int(
            config.get("port") or (22 if source.source_type == "sftp" else 21)
        )
        entries: list[dict[str, Any]] = []
        if source.source_type == "sftp":
            try:
                import paramiko
            except ImportError as error:
                raise RuntimeError("SFTP 目录读取需要 paramiko") from error
            private_key = str(config.get("private_key") or "")
            transport = paramiko.Transport((host, port))
            try:
                transport.connect(
                    username=str(config.get("username") or ""),
                    password=(
                        None
                        if private_key
                        else str(config.get("password") or "")
                    ),
                    pkey=load_sftp_private_key(private_key)
                    if private_key
                    else None,
                )
                client = paramiko.SFTPClient.from_transport(transport)
                try:
                    for attr in client.listdir_attr(remote_path):
                        entries.append(
                            {
                                "name": attr.filename,
                                "path": posixpath.join(remote_path, attr.filename),
                                "is_directory": bool(
                                    attr.st_mode
                                    and stat.S_ISDIR(attr.st_mode)
                                ),
                                "size": int(attr.st_size or 0),
                            }
                        )
                finally:
                    client.close()
            finally:
                transport.close()
        else:
            client = (
                FTP_TLS()
                if config.get("use_tls")
                else FTP()
            )
            client.connect(host, port, timeout=30)
            client.login(
                str(config.get("username") or "anonymous"),
                str(config.get("password") or ""),
            )
            if isinstance(client, FTP_TLS):
                client.prot_p()
            try:
                for name in client.nlst(remote_path):
                    basename = posixpath.basename(name)
                    if basename in {".", ".."}:
                        continue
                    entries.append(
                        {
                            "name": basename,
                            "path": name,
                            "is_directory": False,
                            "size": 0,
                        }
                    )
            finally:
                client.quit()
        return {
            "source_id": source.id,
            "source_type": source.source_type,
            "path": remote_path,
            **_catalog_page(
                entries,
                key="entries",
                page=page,
                page_size=page_size,
                query=q,
                kind=kind,
            ),
        }
    if source.source_type == "api":
        config = resolved_source_config(source)
        return {
            "source_id": source.id,
            "source_type": "api",
            "method": str(config.get("method") or "GET"),
            "record_path": str(config.get("record_path") or ""),
            "pagination_type": str(
                config.get("pagination_type") or "none"
            ),
            "page_size": int(config.get("page_size") or 100),
            "max_pages": int(config.get("max_pages") or 1),
            "configured": bool(config.get("url")),
            "total": 0,
            "page": 1,
            "page_size": page_size,
            "has_more": False,
            "next_page": None,
            "truncated": False,
        }
    if source.source_type == "upload":
        return {
            "source_id": source.id,
            "source_type": "upload",
            "entries": [],
            "total": 0,
            "page": 1,
            "page_size": page_size,
            "has_more": False,
            "next_page": None,
            "truncated": False,
        }
    raise ValueError(f"{source.source_type} 数据源暂不支持目录或表枚举")
