from __future__ import annotations

import hashlib
import io
import json
import logging
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Callable

from sqlalchemy import func, select

from .config import (
    DATA_DIR,
    INGESTION_INSERT_BATCH_SIZE,
    MAX_DOCUMENT_TEXT_CHARS,
    MAX_TABULAR_ROWS,
)
from .database import session_for_space
from .document_extraction import extract_document_content
from .errors import IngestionCancelled
from .file_inspector import (
    READ_ONLY_EXCEL_THRESHOLD_BYTES,
    decode_text,
    inspect_file,
    read_csv_rows,
)
from .ingestion_service import activate_dataset_version
from .tabular_plan import SheetParsePlan, parse_tabular_rows
from .database import load_pipeline_template
from .models import (
    DataAsset,
    Dataset,
    DatasetRecord,
    IngestionRun,
    PipelineTemplate,
    StageRun,
)
from .record_storage import (
    business_record_key,
    count_dedicated_records,
    insert_dedicated_records,
    lock_dataset_for_write,
    persist_shared_records,
    prepare_dataset_storage,
    scope_record_key,
    upsert_dedicated_records,
)
from .seed import TEMPLATES
from .storage import storage
from .media_inspection import image_previews, video_browser_preview, video_cover_frame
from .runtime_metrics import (
    increment,
    observe_ms,
    observe_throughput,
    timed_metric,
)


logger = logging.getLogger(__name__)
STAGE_BY_TEMPLATE = {item["code"]: item["steps"] for item in TEMPLATES}


def _raise_if_cancelled(db, run: IngestionRun) -> None:
    db.expire(run, ["status", "cancel_requested"])
    db.refresh(run, ["status", "cancel_requested"])
    if run.cancel_requested or run.status == "cancelled":
        raise IngestionCancelled("入库任务已取消")


def utc_now() -> datetime:
    return datetime.now(UTC)


def sha256_bytes(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def payload_fingerprint(
    data_type: str,
    payload: dict[str, Any],
    *,
    source_object: str = "",
) -> str:
    canonical = json.dumps(
        {
            "data_type": data_type,
            "payload": payload,
            "source_object": source_object,
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_document_payload(
    *,
    filename: str,
    file_type: str,
    media_type: str,
    size: int,
    metadata: dict[str, Any],
    recognized_text: str,
    artifact_path: str,
    sha256: str = "",
) -> dict[str, Any]:
    saved_text = recognized_text[:MAX_DOCUMENT_TEXT_CHARS]
    return {
        "filename": filename,
        "file_type": file_type,
        "media_type": media_type,
        "size": size,
        "sha256": sha256,
        "metadata": metadata,
        "extraction_status": metadata.get("extraction_status", "success"),
        "warnings": list(metadata.get("warnings") or []),
        "recognized_text": saved_text,
        "text_length": len(recognized_text),
        "text_truncated": len(recognized_text) > MAX_DOCUMENT_TEXT_CHARS,
        "text_preview": recognized_text[:4000],
        "artifact_path": artifact_path,
    }


def record_source_locator(
    run: IngestionRun,
    dataset: Dataset | None,
    payload: dict[str, Any],
    index: int,
) -> dict[str, Any]:
    context = run.source_context or {}
    source_object = run.source_object or run.original_name
    if str(context.get("kind") or "") == "database":
        primary_key_fields = list(
            context.get("primary_key_fields")
            or (dataset.upsert_keys if dataset is not None else [])
            or []
        )
        primary_key = {
            field: payload[field]
            for field in primary_key_fields
            if field in payload and payload[field] not in (None, "")
        }
        return {
            "kind": "database",
            "table": source_object,
            "primary_key": primary_key,
            "row_number": index + 1,
        }
    if run.source_path:
        locator = {
            "kind": "file",
            "file": run.original_name,
            "row_number": index + 1,
            "source_uri": run.source_path,
        }
        source_context = run.source_context or {}
        if source_context.get("data_start_row") is not None:
            try:
                locator["row_number"] = int(source_context["data_start_row"]) + index
            except (TypeError, ValueError):
                pass
        if source_context.get("sheet_name") is not None:
            locator["sheet_name"] = source_context["sheet_name"]
        if source_context.get("sheet_index") is not None:
            locator["sheet_index"] = source_context["sheet_index"]
        if source_context.get("header_row") is not None:
            locator["header_row"] = source_context["header_row"]
        if source_context.get("sheet_title"):
            locator["sheet_title"] = source_context["sheet_title"]
        if source_context.get("preamble_text"):
            locator["preamble_text"] = source_context["preamble_text"]
        if payload.get("__sheet_name") is not None:
            locator["sheet_name"] = payload["__sheet_name"]
        if payload.get("__sheet_index") is not None:
            locator["sheet_index"] = payload["__sheet_index"]
        return locator
    return {"kind": "record", "row_number": index + 1}


def _bounded_json(value: Any, limit: int = 12000) -> str:
    try:
        rendered = json.dumps(value, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        rendered = str(value)
    if len(rendered) <= limit:
        return rendered
    return rendered[:limit] + "..."


def _excel_with_selected_sheets(
    content: bytes,
    sheet_names: set[str],
) -> bytes:
    from openpyxl import load_workbook

    source = None
    output = io.BytesIO()
    try:
        source = load_workbook(
            io.BytesIO(content),
            read_only=False,
            data_only=False,
        )
        for sheet in list(source.worksheets):
            if sheet.title not in sheet_names:
                source.remove(sheet)
        if not source.worksheets:
            raise ValueError("选中的工作表不存在或为空")
        source.save(output)
        return output.getvalue()
    finally:
        if source is not None:
            source.close()


def _result_count(value: Any) -> int:
    if isinstance(value, list):
        return len(value)
    if isinstance(value, dict):
        for key in ("inserted_count", "output_count", "record_count"):
            if isinstance(value.get(key), int):
                return int(value[key])
        for key in ("records", "rows", "items", "results"):
            if isinstance(value.get(key), list):
                return len(value[key])
        return 1 if value else 0
    return 1 if value is not None else 0


def _max_result_metric(value: Any, metric: str) -> int:
    if isinstance(value, dict):
        own = value.get(metric)
        own_value = own if isinstance(own, int) else 0
        return max(
            own_value,
            *(_max_result_metric(item, metric) for item in value.values()),
        )
    if isinstance(value, list):
        return max((_max_result_metric(item, metric) for item in value), default=0)
    return 0


def set_stage(
    db,
    stage: StageRun,
    *,
    status: str,
    input_count: int | None = None,
    output_count: int | None = None,
    summary: dict[str, Any] | None = None,
    logs: list[str] | None = None,
) -> None:
    now = utc_now()
    stage.status = status
    if status == "running":
        stage.started_at = stage.started_at or now
    if input_count is not None:
        stage.input_count = input_count
    if output_count is not None:
        stage.output_count = output_count
    if summary is not None:
        stage.summary = summary
    if logs is not None:
        stage.logs = logs
    if status in {"success", "failed", "skipped", "cancelled"}:
        stage.finished_at = now
        if stage.started_at:
            stage.duration_ms = max(
                0,
                int((now - stage.started_at).total_seconds() * 1000),
            )
            observe_ms(
                f"ingestion_stage_{stage.stage_key}_ms",
                stage.duration_ms,
            )
            increment("ingestion_stage_completed")
            logger.info(
                "ingestion stage run_id=%s space_id=%s stage=%s status=%s duration_ms=%s",
                stage.run_id,
                getattr(stage, "space_id", ""),
                stage.stage_key,
                status,
                stage.duration_ms,
            )
    db.commit()


def parse_plan_map(
    source_context: dict[str, Any],
) -> dict[str, SheetParsePlan]:
    raw = source_context.get("sheet_plans")
    if isinstance(raw, dict):
        entries = raw.items()
    elif isinstance(raw, list):
        entries = (
            (str(item.get("sheet_name") or ""), item)
            for item in raw
            if isinstance(item, dict)
        )
    else:
        entries = ()
    return {
        str(name).strip(): SheetParsePlan.from_value(
            value if isinstance(value, dict) else None,
            sheet_name=str(name),
        )
        for name, value in entries
    }


def parse_plan_from_context(
    source_context: dict[str, Any],
) -> SheetParsePlan | None:
    raw = source_context.get("parse_plan")
    if isinstance(raw, dict):
        return SheetParsePlan.from_value(
            raw,
            sheet_name=str(raw.get("sheet_name") or ""),
        )
    plans = parse_plan_map(source_context)
    if len(plans) == 1:
        return next(iter(plans.values()))
    return None


def extract_rows(
    file_type: str,
    content: bytes,
    *,
    source_context: dict[str, Any] | None = None,
    include_sheet_markers: bool = True,
    cancel_check: Callable[[], None] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any], str]:
    source_context = source_context or {}
    sheet_names = {
        str(item) for item in source_context.get("sheet_names", []) if str(item).strip()
    }
    if not sheet_names and source_context.get("sheet_name"):
        sheet_names = {str(source_context["sheet_name"])}
    plan_map = parse_plan_map(source_context)
    if file_type == "csv":
        plan_value = parse_plan_from_context(source_context)
        columns, rows = read_csv_rows(content, plan=plan_value)
        return rows, {"row_count": len(rows), "column_count": len(columns)}, ""

    if file_type == "excel":
        from openpyxl import load_workbook

        workbook = load_workbook(
            io.BytesIO(content),
            read_only=len(content) >= READ_ONLY_EXCEL_THRESHOLD_BYTES,
            data_only=True,
        )
        rows: list[dict[str, Any]] = []
        sheet_summaries: list[dict[str, Any]] = []
        for sheet_index, sheet in enumerate(workbook.worksheets):
            if cancel_check is not None:
                cancel_check()
            if sheet_names and sheet.title not in sheet_names:
                continue
            physical_rows = []
            for row_number, values in enumerate(
                sheet.iter_rows(values_only=True),
                start=1,
            ):
                if any(value is not None and str(value).strip() for value in values):
                    physical_rows.append((row_number, list(values)))
                    if len(physical_rows) > MAX_TABULAR_ROWS:
                        raise ValueError(
                            f"表格数据超过 {MAX_TABULAR_ROWS} 行限制，请拆分文件后分批入库"
                        )
            parsed = parse_tabular_rows(
                physical_rows,
                plan_map.get(sheet.title),
                sheet_name=sheet.title,
                merged_ranges=(
                    [
                        {
                            "min_row": item.min_row,
                            "max_row": item.max_row,
                            "min_col": item.min_col,
                            "max_col": item.max_col,
                        }
                        for item in sheet.merged_cells.ranges
                    ]
                    if hasattr(sheet, "merged_cells")
                    else []
                ),
            )
            columns = parsed["columns"]
            for row in parsed["rows"]:
                if include_sheet_markers:
                    row["__sheet_name"] = sheet.title
                    row["__sheet_index"] = sheet_index
                rows.append(row)
            sheet_row_count = len(parsed["rows"])
            sheet_summaries.append(
                {
                    "name": sheet.title,
                    "index": sheet_index,
                    "state": sheet.sheet_state,
                    "row_count": sheet_row_count,
                    "column_count": len(columns),
                    "header_mode": parsed["header_mode"],
                    "header_row": parsed["header_row"],
                    "data_start_row": parsed["data_start_row"],
                    "sheet_title": parsed["sheet_title"],
                    "preamble_text": parsed["preamble_text"],
                    "parse_plan": parsed["parse_plan"],
                }
            )
        metadata = {
            "sheet_count": len(sheet_summaries),
            "sheets": sheet_summaries,
            "row_count": len(rows),
        }
        workbook.close()
        return rows, metadata, ""

    if file_type == "txt":
        text = decode_text(content)
        return (
            [],
            {
                "character_count": len(text),
                "line_count": len(text.splitlines()),
                "excerpt": text[:1200],
            },
            text,
        )

    if file_type in {"pdf", "document"}:
        extracted = extract_document_content(
            file_type,
            content,
            cancel_check=cancel_check,
        )
        return [], extracted.metadata, extracted.text

    if file_type == "image":
        from PIL import Image

        image = Image.open(io.BytesIO(content))
        return (
            [],
            {
                "format": image.format,
                "width": image.width,
                "height": image.height,
                "mode": image.mode,
            },
            "",
        )

    if file_type == "video":
        return [], {"description": "视频原始文件已接收"}, ""

    return [], {}, ""


def _run_configured_pipeline(
    db,
    run: IngestionRun,
    template: PipelineTemplate,
    content: bytes,
    stages: dict[str, StageRun],
    set_active_stage,
) -> tuple[int, int, int]:
    from .mcp_server import _execute_user_pipeline

    input_dir = DATA_DIR / "pipeline-inputs" / run.id
    input_dir.mkdir(parents=True, exist_ok=True)
    input_path = input_dir / Path(run.original_name).name
    input_path.write_bytes(content)
    dataset = db.get(Dataset, run.dataset_id)
    before_count = (
        count_dedicated_records(db.get_bind(), dataset.physical_table)
        if dataset is not None and dataset.physical_table
        else (
            db.scalar(
                select(func.count(DatasetRecord.id)).where(
                    DatasetRecord.dataset_id == run.dataset_id
                )
            )
            or 0
        )
    )

    def on_step_start(
        step: dict[str, Any],
        arguments: dict[str, Any],
        index: int,
    ) -> None:
        stage = stages.get(str(step.get("key") or f"step-{index}"))
        if stage is None:
            stage = next(
                (item for item in stages.values() if item.sequence == index),
                None,
            )
        set_active_stage(stage)
        if stage is not None:
            set_stage(
                db,
                stage,
                status="running",
                input_count=1,
                summary={
                    "tool_name": step.get("tool_name", ""),
                    "arguments": arguments,
                },
                logs=[f"正在调用 MCP 工具：{step.get('tool_name', '')}"],
            )

    def on_step_result(result: dict[str, Any], _index: int) -> None:
        stage = stages.get(str(result.get("key") or ""))
        if stage is not None:
            set_stage(
                db,
                stage,
                status="success",
                input_count=1,
                output_count=_result_count(result.get("result")),
                summary={
                    "tool_name": result.get("tool_name", ""),
                    "arguments": result.get("arguments", {}),
                    "result_preview": _bounded_json(result.get("result")),
                },
                logs=[f"MCP 工具执行完成：{result.get('tool_name', '')}"],
            )

    try:
        execution_results = _execute_user_pipeline(
            template.code,
            {
                "code": template.code,
                "name": template.name,
                "steps": template.steps,
            },
            inputs={
                "file_path": str(input_path),
                "filename": run.original_name,
                "file_type": run.file_type,
                "media_type": run.media_type,
                "dataset_id": run.dataset_id,
                "source_id": run.source_id or "",
                "run_id": run.id,
                "ingestion_template": "auto",
            },
            step_inputs={},
            on_step_start=on_step_start,
            on_step_result=on_step_result,
        )
    finally:
        shutil.rmtree(input_dir, ignore_errors=True)

    db.expire_all()
    dataset = db.get(Dataset, run.dataset_id)
    after_count = (
        count_dedicated_records(db.get_bind(), dataset.physical_table)
        if dataset is not None and dataset.physical_table
        else (
            db.scalar(
                select(func.count(DatasetRecord.id)).where(
                    DatasetRecord.dataset_id == run.dataset_id
                )
            )
            or 0
        )
    )
    inserted = max(
        max(
            (
                _max_result_metric(item.get("result"), "inserted_count")
                for item in execution_results
            ),
            default=0,
        ),
        after_count - before_count,
    )
    duplicates = max(
        (
            _max_result_metric(item.get("result"), "duplicate_count")
            for item in execution_results
        ),
        default=0,
    )
    updated = max(
        (
            _max_result_metric(item.get("result"), "updated_count")
            for item in execution_results
        ),
        default=0,
    )
    if dataset is not None:
        dataset.record_count = after_count
        if inserted > 0:
            dataset.last_ingested_at = utc_now()
    return inserted, updated, duplicates


def _media_derivatives(
    run: IngestionRun,
    content: bytes,
    metadata: dict[str, Any],
    *,
    space_id: str,
) -> dict[str, str]:
    result = {
        "thumbnail_path": "",
        "preview_path": "",
    }
    if run.file_type == "image":
        try:
            thumbnail, medium = image_previews(content)
            result["thumbnail_path"] = storage.save_bytes(
                "artifacts",
                run.id,
                "thumbnail.jpg",
                thumbnail,
                space_id=space_id,
            )
            result["preview_path"] = storage.save_bytes(
                "artifacts",
                run.id,
                "preview.jpg",
                medium,
                space_id=space_id,
            )
            metadata["thumbnail_status"] = "success"
            metadata["preview_status"] = "success"
        except Exception as error:
            metadata["thumbnail_status"] = "failed"
            metadata["preview_status"] = "failed"
            metadata.setdefault("warnings", []).append(
                f"图片缩略图生成失败：{type(error).__name__}: {error}"
            )
        return result
    if run.file_type != "video":
        return result
    if metadata.get("decode_status") != "success":
        metadata["thumbnail_status"] = "not_created"
        return result
    try:
        cover = video_cover_frame(content)
        result["thumbnail_path"] = storage.save_bytes(
            "artifacts",
            run.id,
            "cover.jpg",
            cover,
            space_id=space_id,
        )
        metadata["thumbnail_status"] = "success"
    except Exception as error:
        metadata["thumbnail_status"] = "failed"
        metadata.setdefault("warnings", []).append(
            f"视频封面帧生成失败：{type(error).__name__}: {error}"
        )
    if metadata.get("browser_preview_supported"):
        result["preview_path"] = run.source_path
        metadata["preview_status"] = "native"
        metadata["transcode_status"] = "not_needed"
    else:
        try:
            compatible = video_browser_preview(content)
            result["preview_path"] = storage.save_bytes(
                "artifacts",
                run.id,
                "browser-preview.mp4",
                compatible,
                space_id=space_id,
            )
            metadata["preview_status"] = "transcoded"
            metadata["transcode_status"] = "success"
        except Exception as error:
            metadata["preview_status"] = "unsupported"
            metadata["transcode_status"] = "failed"
            metadata.setdefault("warnings", []).append(
                f"浏览器兼容预览生成失败，原视频已保留：{type(error).__name__}: {error}"
            )
    return result


def _run_report_graph_pipeline(
    db,
    run: IngestionRun,
    content: bytes,
    stages: dict[str, StageRun],
    *,
    space_id: str,
) -> None:
    from .report_graph.schemas import ReportIngestOptions
    from .report_graph.rules import resolve_rule_profile
    from .report_graph.security import Viewer
    from .report_graph.service import create_report_run, process_extraction_run

    context = run.source_context or {}
    rule_selection = resolve_rule_profile(db, space_id=space_id)

    def parse_time(name: str) -> datetime | None:
        value = context.get(name)
        if not isinstance(value, str) or not value.strip():
            return None
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)

    created = create_report_run(
        db,
        space_id=space_id,
        filename=run.original_name,
        content=content,
        options=ReportIngestOptions(
            title=str(context.get("title") or Path(run.original_name).stem),
            report_type=str(context.get("report_type") or "report"),
            issuer=str(context.get("issuer") or ""),
            receiver=str(context.get("receiver") or ""),
            issued_at=parse_time("issued_at"),
            received_at=parse_time("received_at"),
            classification=str(context.get("classification") or "internal"),
            security_scope=str(context.get("security_scope") or "default"),
            timezone=str(context.get("timezone") or "Asia/Shanghai"),
            extraction_mode="rules",
            model_version="rules-report-extractor-v7",
            rule_profile_id=rule_selection.rule_profile_id,
            rule_source=rule_selection.source,
            rule_mode=rule_selection.rule_mode,
            rule_version=rule_selection.version,
            rule_checksum=rule_selection.checksum,
            rule_format=rule_selection.rule_format,
            rule_adapter=str(rule_selection.metadata.get("adapter") or ""),
            rule_application_mode=str(
                rule_selection.metadata.get("application_mode") or ""
            ),
            rule_fallback_reason=(
                "此管线执行路径没有调用平台模型，已回退到内置规则；"
                "用户自然语言规则未交给模型执行。"
                if rule_selection.source == "user"
                else ""
            ),
            prompt_version=str(
                context.get("prompt_version") or "report-graph-prompt-v1"
            ),
            lexicon_version=str(
                context.get("lexicon_version") or "report-graph-lexicon-v1"
            ),
            ontology_version=str(
                context.get("ontology_version") or "report-graph-ontology-v1"
            ),
        ),
        viewer=Viewer(
            subject=str(context.get("owner_subject") or "system:data-ingestion"),
            is_admin=bool(context.get("owner_is_admin", False)),
        ),
        source_uri=run.source_path,
    )
    from .task_executors import pause_db_slots

    with pause_db_slots():
        result = process_extraction_run(
            db,
            run_id=created.run.id,
            space_id=space_id,
            timezone=str(context.get("timezone") or "Asia/Shanghai"),
        )
    for key, stage in stages.items():
        status = result.run.stage_status.get(key, {})
        if not status:
            status = {
                "status": (
                    "success" if result.run.status.startswith("success") else "failed"
                ),
                "error": result.run.error_message,
            }
        stage.status = str(status.get("status") or "success")
        stage.started_at = stage.started_at or result.run.started_at
        stage.finished_at = result.run.finished_at
        if stage.started_at and stage.finished_at:
            stage.duration_ms = max(
                0,
                int((stage.finished_at - stage.started_at).total_seconds() * 1000),
            )
        stage.summary = {key: value for key, value in status.items() if key != "status"}
    if not result.run.status.startswith("success"):
        raise ValueError(result.run.error_message or "报文图谱抽取失败")
    counts = result.counts or {}
    run.fetched_count = 1
    run.inserted_count = int(counts.get("assertions", 0))
    run.updated_count = 0
    run.duplicate_count = 0
    run.error_count = 0
    run.status = "success"
    run.finished_at = utc_now()
    dataset = db.get(Dataset, run.dataset_id)
    if dataset is not None:
        dataset.record_count += run.inserted_count
        dataset.last_ingested_at = utc_now()
    activate_dataset_version(db, run)
    asset_exists = db.scalar(
        select(DataAsset.id).where(
            DataAsset.run_id == run.id,
            DataAsset.sha256 == run.fingerprint,
        )
    )
    if not asset_exists:
        db.add(
            DataAsset(
                run_id=run.id,
                original_name=run.original_name,
                stored_path=run.source_path,
                media_type=run.media_type,
                size=run.file_size,
                sha256=run.fingerprint,
                kind="source",
            )
        )
    from .task_executors import db_write_slot

    with db_write_slot():
        db.commit()
    observe_throughput("ingestion_files", 1)
    observe_throughput("ingestion_rows", run.inserted_count)


def run_pipeline(
    run_id: str,
    space_id: str,
) -> set[str] | None:
    from .task_executors import db_work_slot

    with db_work_slot():
        return _run_pipeline(run_id, space_id)


def _run_pipeline(
    run_id: str,
    space_id: str,
) -> set[str] | None:
    from .task_executors import db_write_slot, pause_db_slots

    db = session_for_space(space_id)
    active_stage: StageRun | None = None
    snapshot_fingerprints: set[str] | None = None
    committed_count = 0
    try:
        run = db.get(IngestionRun, run_id)
        if run is None:
            return None
        _raise_if_cancelled(db, run)
        run.status = "running"
        run.started_at = utc_now()
        db.commit()

        stages = {stage.stage_key: stage for stage in run.stages}
        file_type = run.file_type
        template = load_pipeline_template(run.template_code)

        def activate_stage(stage: StageRun | None) -> None:
            nonlocal active_stage
            active_stage = stage

        active_stage = stages.get("receive")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="running",
                input_count=1,
                summary={"filename": run.original_name, "phase": "reading"},
            )
        with pause_db_slots():
            content = storage.read_bytes(run.source_path)
        _raise_if_cancelled(db, run)
        source_context = run.source_context or {}
        selected_sheet_names = {
            str(item)
            for item in source_context.get("sheet_names", [])
            if str(item).strip()
        }
        if not selected_sheet_names and source_context.get("sheet_name"):
            selected_sheet_names = {str(source_context["sheet_name"])}
        filtered_sheet_content = content
        if (
            file_type == "excel"
            and selected_sheet_names
            and run.template_code.startswith("user-")
        ):
            filtered_sheet_content = _excel_with_selected_sheets(
                content,
                selected_sheet_names,
            )

        active_stage = stages.get("fingerprint")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="running",
                input_count=1,
                summary={"phase": "hashing"},
            )
        run.fingerprint = sha256_bytes(content)
        db.commit()

        if run.template_code == "report_graph_standard":
            _run_report_graph_pipeline(
                db,
                run,
                content,
                stages,
                space_id=space_id,
            )
            return None

        if run.template_code.startswith("user-"):
            if template is None or not template.enabled:
                raise ValueError("用户管线不存在或已停用")
            inserted, updated, duplicates = _run_configured_pipeline(
                db,
                run,
                template,
                filtered_sheet_content,
                stages,
                activate_stage,
            )
            asset_exists = db.scalar(
                select(DataAsset.id).where(
                    DataAsset.run_id == run.id,
                    DataAsset.sha256 == run.fingerprint,
                )
            )
            if not asset_exists:
                db.add(
                    DataAsset(
                        run_id=run.id,
                        original_name=run.original_name,
                        stored_path=run.source_path,
                        media_type=run.media_type,
                        size=run.file_size,
                        sha256=run.fingerprint,
                        kind="source",
                    )
                )
            run.fetched_count = 1
            run.inserted_count = inserted
            run.updated_count = updated
            run.duplicate_count = duplicates
            run.error_count = 0
            run.status = "success"
            run.finished_at = utc_now()
            activate_dataset_version(db, run)
            with db_write_slot():
                db.commit()
            observe_throughput("ingestion_files", 1)
            observe_throughput("ingestion_rows", inserted)
            return None

        active_stage = stages.get("receive")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="success",
                input_count=1,
                output_count=1,
                summary={
                    "filename": run.original_name,
                    "size": len(content),
                    "media_type": run.media_type,
                    "stored_path": run.source_path,
                },
                logs=["原始文件已进入持久化存储区。"],
            )

        active_stage = stages.get("fingerprint")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="success",
                input_count=1,
                output_count=1,
                summary={"sha256": run.fingerprint},
                logs=["使用 SHA-256 生成内容指纹，用于去重和追溯。"],
            )

        active_stage = stages.get("validate")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="running",
                input_count=1,
                summary={"phase": "validating"},
            )
        with pause_db_slots():
            inspection = inspect_file(
                run.original_name,
                content,
                sheet_plans=source_context.get("sheet_plans"),
                cancel_check=lambda: _raise_if_cancelled(db, run),
            )
        if file_type == "unknown":
            raise ValueError("暂不支持该文件类型，请先扩展解析器。")
        raw_validation_status = (
            str(inspection["metadata"].get("validation_status") or "valid")
            .strip()
            .lower()
        )
        if raw_validation_status == "failed":
            validation_logs = list(
                inspection["warnings"]
                or inspection["metadata"].get("warnings")
                or ["媒体文件无法解码或内容与文件类型不符。"]
            )
            if active_stage:
                set_stage(
                    db,
                    active_stage,
                    status="failed",
                    input_count=1,
                    summary={
                        "file_type": inspection["file_type"],
                        "preview_type": inspection["preview_type"],
                        "metadata": inspection["metadata"],
                        "warnings": validation_logs,
                    },
                    logs=validation_logs,
                )
            raise ValueError("媒体文件校验失败：" + "；".join(validation_logs))
        if inspection["warnings"]:
            validation_status = "warning"
            validation_logs = inspection["warnings"]
        else:
            validation_status = "success"
            validation_logs = ["文件格式与内容校验通过。"]
        if active_stage:
            set_stage(
                db,
                active_stage,
                status=validation_status,
                input_count=1,
                output_count=1,
                summary={
                    "file_type": inspection["file_type"],
                    "preview_type": inspection["preview_type"],
                    "metadata": inspection["metadata"],
                    "warnings": inspection["warnings"],
                },
                logs=validation_logs,
            )

        active_stage = stages.get("extract")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="running",
                input_count=1,
                summary={"phase": "extracting"},
            )
        with pause_db_slots():
            rows, metadata, extracted_text = extract_rows(
                file_type,
                content,
                source_context=source_context,
                include_sheet_markers=not selected_sheet_names,
                cancel_check=lambda: _raise_if_cancelled(db, run),
            )
        if file_type in {"image", "video"}:
            inspection_metadata = (
                inspection.get("metadata")
                if isinstance(inspection.get("metadata"), dict)
                else {}
            )
            metadata = {**inspection_metadata, **metadata}
        extraction_status = str(
            metadata.get("extraction_status")
            or inspection.get("metadata", {}).get("extraction_status")
            or ("warning" if inspection.get("warnings") else "success")
        )
        if extraction_status == "failed":
            raise ValueError(
                "; ".join(
                    str(item)
                    for item in (
                        metadata.get("warnings")
                        or inspection.get("warnings")
                        or ["文档或媒体解析失败"]
                    )
                )
            )
        extracted_count = (
            len(rows)
            if rows
            else (
                1
                if extracted_text.strip()
                or file_type in {"pdf", "document", "image", "video"}
                else 0
            )
        )
        run.fetched_count = extracted_count
        artifact_path = ""
        if extracted_text:
            artifact_path = storage.save_text(
                "artifacts",
                run.id,
                "extracted.txt",
                extracted_text,
                space_id=space_id,
            )
            run.artifact_path = artifact_path
            db.commit()
        if active_stage:
            extracted_table_count = int(metadata.get("table_count") or 0)
            extraction_logs = [f"识别到 {extracted_count} 条可入库单元。"]
            if file_type in {"pdf", "document"}:
                extraction_logs.append(
                    f"已提取 {extracted_table_count} 个表格并转换为 Markdown。"
                    if extracted_table_count
                    else "未检测到可识别的表格，已保留文档正文。"
                )
            if extracted_text:
                extraction_logs.append("正文和表格已写入中间产物。")
            set_stage(
                db,
                active_stage,
                status="success",
                input_count=1,
                output_count=extracted_count,
                summary={
                    "metadata": metadata,
                    "preview": rows[:5] if rows else extracted_text[:800],
                    "artifact_path": artifact_path,
                },
                logs=extraction_logs,
            )

        with pause_db_slots():
            derivative_paths = _media_derivatives(
                run,
                content,
                metadata,
                space_id=space_id,
            )
        run.extraction_status = extraction_status
        run.quality_metadata = {
            "extraction_status": extraction_status,
            "warnings": list(
                metadata.get("warnings") or inspection.get("warnings") or []
            ),
            "metadata": metadata,
        }
        db.commit()

        active_stage = stages.get("normalize")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="running",
                input_count=extracted_count,
                summary={"phase": "normalizing"},
            )
        extracted_row_count = len(rows)
        normalized_count = 0
        with pause_db_slots():
            for index, row in enumerate(rows):
                if index % 1000 == 0:
                    _raise_if_cancelled(db, run)
                cleaned = {}
                for key, value in row.items():
                    cleaned_key = " ".join(str(key).split())
                    cleaned_value = value
                    if isinstance(value, str):
                        cleaned_value = " ".join(value.split())
                        if cleaned_value == "":
                            cleaned_value = None
                    cleaned[cleaned_key] = cleaned_value
                if any(value is not None for value in cleaned.values()):
                    rows[normalized_count] = cleaned
                    normalized_count += 1
            del rows[normalized_count:]
            normalized_rows = rows
            normalized_text = "\n".join(
                " ".join(paragraph.split())
                for paragraph in extracted_text.split("\n")
                if paragraph.strip()
            )
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="success",
                input_count=extracted_count,
                output_count=(
                    len(normalized_rows)
                    if normalized_rows
                    else (
                        1 if normalized_text or file_type in {"image", "video"} else 0
                    )
                ),
                summary={
                    "removed_empty_rows": max(
                        0,
                        extracted_row_count - len(normalized_rows),
                    ),
                    "preview": (
                        normalized_rows[:5]
                        if normalized_rows
                        else normalized_text[:800]
                    ),
                },
                logs=["完成空白行移除、字段名规整与空白字符清洗。"],
            )

        active_stage = stages.get("persist")
        _raise_if_cancelled(db, run)
        inserted = 0
        updated = 0
        duplicates = 0
        fingerprint_scope = str((run.source_context or {}).get("dedupe_scope") or "")
        document_payload = bool(
            not normalized_rows
            and (normalized_text or file_type in {"image", "video", "pdf", "document"})
        )
        total_payload_count = (
            len(normalized_rows) if normalized_rows else (1 if document_payload else 0)
        )

        def iter_payload_batches():
            if normalized_rows:
                for start_index in range(
                    0,
                    len(normalized_rows),
                    INGESTION_INSERT_BATCH_SIZE,
                ):
                    batch_rows = normalized_rows[
                        start_index : start_index + INGESTION_INSERT_BATCH_SIZE
                    ]
                    yield (
                        start_index,
                        [
                            {
                                "data_type": "row",
                                "fingerprint": payload_fingerprint(
                                    "row",
                                    row,
                                    source_object=fingerprint_scope,
                                ),
                                "payload": row,
                            }
                            for row in batch_rows
                        ],
                    )
                return
            if document_payload:
                yield (
                    0,
                    [
                        {
                            "data_type": "document" if normalized_text else file_type,
                            "fingerprint": payload_fingerprint(
                                "document" if normalized_text else file_type,
                                {"sha256": run.fingerprint},
                                source_object=fingerprint_scope,
                            ),
                            "payload": build_document_payload(
                                filename=run.original_name,
                                file_type=file_type,
                                media_type=run.media_type,
                                size=run.file_size,
                                metadata=metadata,
                                recognized_text=normalized_text,
                                artifact_path=artifact_path,
                                sha256=run.fingerprint,
                            ),
                        }
                    ],
                )

        snapshot_fingerprints = set()
        _raise_if_cancelled(db, run)
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="running",
                input_count=total_payload_count,
                summary={
                    "phase": "writing",
                    "total": total_payload_count,
                    "batch_size": INGESTION_INSERT_BATCH_SIZE,
                    "processed": 0,
                },
            )
        with pause_db_slots(), timed_metric("ingestion_dataset_lock_wait_ms"):
            dataset = lock_dataset_for_write(db, run.dataset_id)
        upsert_keys = list(dataset.upsert_keys or []) if dataset is not None else []
        with db_write_slot():
            dedicated_table = (
                prepare_dataset_storage(
                    db,
                    dataset,
                    incoming_count=total_payload_count,
                    at=run.started_at or utc_now(),
                )
                if dataset is not None
                else ""
            )
        processed = 0
        for start_index, payloads in iter_payload_batches():
            _raise_if_cancelled(db, run)
            if upsert_keys:
                for item in payloads:
                    record_key = business_record_key(
                        upsert_keys,
                        item["payload"],
                    )
                    if not record_key:
                        raise ValueError(
                            "配置的业务主键字段在数据中不存在或为空："
                            + ", ".join(upsert_keys)
                        )
                    if fingerprint_scope:
                        record_key = scope_record_key(
                            record_key,
                            fingerprint_scope,
                        )
                    item["record_key"] = record_key
            batch_inserted = 0
            batch_updated = 0
            batch_duplicates = 0
            if dedicated_table:
                now = utc_now()
                dedicated_records = [
                    {
                        "id": f"{run.id[:20]}{start_index + offset:012x}"[:32],
                        "run_id": run.id,
                        "fingerprint": item["fingerprint"],
                        "record_key": item.get("record_key", ""),
                        "data_type": item["data_type"],
                        "asset_path": (
                            run.source_path
                            if item["data_type"] in {"document", "image", "video"}
                            else ""
                        ),
                        "source_id": run.source_id,
                        "source_object": run.source_object or run.original_name,
                        "source_locator": record_source_locator(
                            run,
                            dataset,
                            item["payload"],
                            start_index + offset,
                        ),
                        "row_index": start_index + offset,
                        "payload": item["payload"],
                        "created_at": now,
                    }
                    for offset, item in enumerate(payloads)
                ]
                if upsert_keys:
                    with db_write_slot():
                        (
                            batch_inserted,
                            batch_updated,
                            batch_duplicates,
                        ) = upsert_dedicated_records(
                            db.get_bind(),
                            dedicated_table,
                            dedicated_records,
                        )
                else:
                    with db_write_slot():
                        batch_inserted = insert_dedicated_records(
                            db.get_bind(),
                            dedicated_table,
                            dedicated_records,
                        )
                    batch_duplicates = max(0, len(payloads) - batch_inserted)
            else:
                with db_write_slot():
                    (
                        batch_inserted,
                        batch_updated,
                        batch_duplicates,
                    ) = persist_shared_records(
                        db,
                        run.dataset_id,
                        [
                            {
                                "run_id": run.id,
                                "fingerprint": item["fingerprint"],
                                "record_key": item.get("record_key", ""),
                                "data_type": item["data_type"],
                                "payload": item["payload"],
                                "asset_path": (
                                    run.source_path
                                    if item["data_type"] in {"document", "image", "video"}
                                    else ""
                                ),
                                "source_id": run.source_id,
                                "source_object": run.source_object or run.original_name,
                                "source_locator": record_source_locator(
                                    run,
                                    dataset,
                                    item["payload"],
                                    start_index + offset,
                                ),
                            }
                            for offset, item in enumerate(payloads)
                        ],
                    )
            inserted += batch_inserted
            updated += batch_updated
            duplicates += batch_duplicates
            processed += len(payloads)
            committed_count = inserted
            snapshot_fingerprints.update(str(item["fingerprint"]) for item in payloads)
            run.inserted_count = inserted
            run.updated_count = updated
            run.duplicate_count = duplicates
            run.fetched_count = processed
            if active_stage:
                with db_write_slot():
                    set_stage(
                        db,
                        active_stage,
                        status="running",
                        input_count=total_payload_count,
                        output_count=inserted,
                        summary={
                            "phase": "writing",
                            "total": total_payload_count,
                            "processed": processed,
                            "percent": round(
                                processed / max(1, total_payload_count) * 100,
                                2,
                            ),
                            "batch_size": INGESTION_INSERT_BATCH_SIZE,
                            "inserted": inserted,
                            "updated": updated,
                            "duplicates": duplicates,
                        },
                        logs=[
                            f"已处理 {processed}/{total_payload_count} 条记录",
                        ],
                    )
            else:
                with db_write_slot():
                    db.commit()
        asset_exists = db.scalar(
            select(DataAsset.id).where(
                DataAsset.run_id == run.id,
                DataAsset.sha256 == run.fingerprint,
            )
        )
        if not asset_exists:
            db.add(
                DataAsset(
                    run_id=run.id,
                    original_name=run.original_name,
                    stored_path=run.source_path,
                    media_type=run.media_type,
                    size=run.file_size,
                    sha256=run.fingerprint,
                    kind="source",
                    thumbnail_path=derivative_paths["thumbnail_path"],
                    preview_path=derivative_paths["preview_path"],
                    asset_metadata={
                        "extraction_status": extraction_status,
                        "metadata": metadata,
                    },
                )
            )
        run.inserted_count = inserted
        run.updated_count = updated
        run.duplicate_count = duplicates
        run.fetched_count = processed
        db.commit()
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="success",
                input_count=total_payload_count,
                output_count=inserted,
                summary={
                    "total": total_payload_count,
                    "processed": processed,
                    "batch_size": INGESTION_INSERT_BATCH_SIZE,
                    "inserted": inserted,
                    "updated": updated,
                    "duplicates": duplicates,
                    "target_table": (
                        db.get(Dataset, run.dataset_id).target_table
                        if db.get(Dataset, run.dataset_id)
                        else ""
                    ),
                },
                logs=[
                    f"新增 {inserted} 条记录。",
                    f"更新 {updated} 条记录。",
                    f"跳过重复记录 {duplicates} 条。",
                ],
            )

        active_stage = stages.get("verify")
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="running",
                input_count=total_payload_count,
                summary={"phase": "verifying"},
            )
        dataset = db.get(Dataset, run.dataset_id)
        total_records = (
            count_dedicated_records(db.get_bind(), dedicated_table)
            if dedicated_table
            else (
                db.scalar(
                    select(func.count(DatasetRecord.id)).where(
                        DatasetRecord.dataset_id == run.dataset_id
                    )
                )
                or 0
            )
        )
        if dataset:
            dataset.record_count = total_records
            dataset.last_ingested_at = utc_now()
        if active_stage:
            set_stage(
                db,
                active_stage,
                status="success",
                input_count=total_payload_count,
                output_count=total_records,
                summary={
                    "dataset_total": total_records,
                    "batch_inserted": inserted,
                    "batch_updated": updated,
                    "batch_duplicates": duplicates,
                },
                logs=["数据库数量核验通过，数据集目录已更新。"],
            )
        run.status = "success"
        run.finished_at = utc_now()
        run.error_count = 0
        activate_dataset_version(db, run)
        with db_write_slot():
            db.commit()
        observe_throughput("ingestion_files", 1)
        observe_throughput("ingestion_rows", inserted)
        return snapshot_fingerprints
    except IngestionCancelled:
        db.rollback()
        run = db.get(IngestionRun, run_id)
        if run:
            run.status = "cancelled"
            run.cancel_requested = True
            run.finished_at = utc_now()
            run.error_message = (
                f"入库任务已取消；已提交 {committed_count} 条记录，可重试继续。"
            )
            db.commit()
        if active_stage:
            stage = db.get(StageRun, active_stage.id)
            if stage:
                set_stage(
                    db,
                    stage,
                    status="cancelled",
                    summary={
                        "error": run.error_message,
                        "committed_records": committed_count,
                    },
                    logs=["用户取消了正在执行或排队中的入库任务。"],
                )
    except Exception as error:
        logger.exception("Ingestion run failed: %s", run_id)
        db.rollback()
        run = db.get(IngestionRun, run_id)
        if run:
            run.status = "failed"
            run.finished_at = utc_now()
            run.error_message = (
                f"{type(error).__name__}: {error}；"
                f"已提交 {committed_count} 条记录，可重试继续；"
                "已提交记录会通过去重跳过。"
            )
            run.error_count = max(1, run.error_count)
            db.commit()
        if active_stage:
            stage = db.get(StageRun, active_stage.id)
            if stage:
                set_stage(
                    db,
                    stage,
                    status="failed",
                    summary={
                        "error": f"{type(error).__name__}: {error}",
                        "committed_records": committed_count,
                        "requires_file_split": "行限制" in str(error),
                    },
                    logs=[str(error)],
                )
    finally:
        db.close()
    return None
