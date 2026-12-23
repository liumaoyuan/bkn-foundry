from __future__ import annotations

import os
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field
from sqlalchemy import case, func, literal, or_, select, union_all
from sqlalchemy.orm import Session

from .config import INGESTION_PIPELINE_WORKERS, REPORT_EXTRACTION_TASK_WORKERS
from .dataset_service import hidden_catalog_dataset_ids
from .models import Dataset, DatasetPublication, IngestionRun
from .report_graph.models import (
    Assertion,
    Entity,
    ExtractionRun,
    Report,
    ReportEvent,
    ReportGraphCollection,
    ReportVersion,
)
from .report_graph.warning_policy import (
    report_status_for_warnings,
    serialize_warning_details,
)


class DataAssetMetrics(BaseModel):
    records: int = 0
    reports: int = 0
    entities: int = 0
    relations: int = 0
    events: int = 0


class DataAssetOut(BaseModel):
    asset_key: str
    id: str
    asset_type: str
    name: str
    description: str = ""
    status: str
    space_id: str
    space_name: str
    storage_location: str
    detail_path: str
    can_delete: bool = False
    can_restore: bool = False
    current_version_number: int = 0
    metrics: DataAssetMetrics = Field(default_factory=DataAssetMetrics)
    created_at: datetime | None = None
    updated_at: datetime | None = None


class DataAssetPageOut(BaseModel):
    items: list[DataAssetOut]
    total: int
    page: int
    page_size: int


class UnifiedTaskOut(BaseModel):
    task_key: str
    id: str
    task_type: str
    status: str
    current_stage: str
    asset_key: str
    asset_id: str
    asset_name: str
    filename: str
    source_object: str
    owner_subject: str
    counts: dict[str, int] = Field(default_factory=dict)
    model_name: str = ""
    rule_source: str = ""
    rule_version: str = ""
    created_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    error_message: str = ""
    warnings: list[dict[str, str]] = Field(default_factory=list)
    progress: int = 0
    can_cancel: bool = False
    can_resume: bool = False
    can_requeue: bool = False
    execution_mode: str = ""
    report_id: str = ""


class DataTaskQueueOut(BaseModel):
    ingestion_workers: int
    report_extraction_workers: int
    max_report_batch_files: int


class UnifiedTaskPageOut(BaseModel):
    items: list[UnifiedTaskOut]
    total: int
    page: int
    page_size: int
    queue: DataTaskQueueOut


MAX_REPORT_BATCH_FILES = max(
    1,
    min(200, int(os.getenv("REPORT_GRAPH_MAX_BATCH_FILES", "20"))),
)


def _page_metric_counts(
    db: Session,
    *,
    column: Any,
    model: Any,
    space_id: str,
    graph_ids: list[str],
) -> dict[str, int]:
    if not graph_ids:
        return {}
    statement = (
        select(column, func.count(model.id))
        .where(
            model.space_id == space_id,
            model.deleted_at.is_(None),
            column.in_(graph_ids),
        )
        .group_by(column)
    )
    if model is Report:
        statement = statement.where(Report.report_type != "manual_edit")
    return {
        str(graph_id): int(count) for graph_id, count in db.execute(statement).all()
    }


def list_data_assets(
    db: Session,
    *,
    space_id: str,
    space_name: str,
    database_label: str,
    q: str = "",
    asset_type: str = "",
    include_deleted: bool = False,
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    keyword = q.strip()
    like = f"%{keyword}%"
    selects = []
    if not asset_type or asset_type == "dataset":
        hidden_dataset_ids = hidden_catalog_dataset_ids(db)
        filters = [
            Dataset.id.notin_(hidden_dataset_ids),
        ] if hidden_dataset_ids else []
        if keyword:
            filters.append(
                or_(
                    Dataset.name.like(like),
                    Dataset.description.like(like),
                    Dataset.slug.like(like),
                    Dataset.physical_table.like(like),
                    Dataset.target_table.like(like),
                )
            )
        selects.append(
            select(
                literal("dataset").label("asset_type"),
                Dataset.id.label("source_id"),
                Dataset.name.label("name"),
                Dataset.description.label("description"),
                func.coalesce(
                    DatasetPublication.status,
                    literal("not_published"),
                ).label("status"),
                func.coalesce(
                    func.nullif(Dataset.physical_table, ""),
                    func.nullif(Dataset.target_table, ""),
                    literal("dataset_records"),
                ).label("storage_location"),
                Dataset.record_count.label("record_count"),
                literal(0).label("report_count"),
                literal(0).label("entity_count"),
                literal(0).label("relation_count"),
                literal(0).label("event_count"),
                literal(False).label("can_delete"),
                literal(False).label("can_restore"),
                Dataset.current_version_number.label("current_version_number"),
                Dataset.created_at.label("created_at"),
                func.coalesce(
                    Dataset.last_ingested_at,
                    Dataset.created_at,
                ).label("updated_at"),
            )
            .select_from(Dataset)
            .outerjoin(
                DatasetPublication,
                DatasetPublication.dataset_id == Dataset.id,
            )
            .where(*filters)
        )
    if not asset_type or asset_type == "report_graph_collection":
        filters = [ReportGraphCollection.space_id == space_id]
        if not include_deleted:
            filters.append(ReportGraphCollection.lifecycle_status != "deleted")
        if keyword:
            filters.append(
                or_(
                    ReportGraphCollection.name.like(like),
                    ReportGraphCollection.description.like(like),
                )
            )
        selects.append(
            select(
                literal("report_graph_collection").label("asset_type"),
                ReportGraphCollection.id.label("source_id"),
                ReportGraphCollection.name.label("name"),
                ReportGraphCollection.description.label("description"),
                ReportGraphCollection.lifecycle_status.label("status"),
                literal("report_graph_*").label("storage_location"),
                literal(0).label("record_count"),
                literal(0).label("report_count"),
                literal(0).label("entity_count"),
                literal(0).label("relation_count"),
                literal(0).label("event_count"),
                ReportGraphCollection.is_default.is_(False).label("can_delete"),
                case(
                    (
                        ReportGraphCollection.lifecycle_status == "deleted",
                        ReportGraphCollection.is_default.is_(False),
                    ),
                    else_=False,
                ).label("can_restore"),
                ReportGraphCollection.current_version_number.label(
                    "current_version_number"
                ),
                ReportGraphCollection.created_at.label("created_at"),
                ReportGraphCollection.updated_at.label("updated_at"),
            ).where(*filters)
        )
    if not selects:
        return {
            "items": [],
            "total": 0,
            "page": page,
            "page_size": page_size,
        }
    asset_union = union_all(*selects).subquery()
    total = int(db.scalar(select(func.count()).select_from(asset_union)) or 0)
    rows = db.execute(
        select(asset_union)
        .order_by(
            asset_union.c.updated_at.desc(),
            asset_union.c.name.asc(),
            asset_union.c.source_id.asc(),
        )
        .offset((page - 1) * page_size)
        .limit(page_size)
    ).all()
    graph_ids = [
        str(row.source_id)
        for row in rows
        if row.asset_type == "report_graph_collection"
    ]
    report_counts = _page_metric_counts(
        db,
        column=Report.graph_id,
        model=Report,
        space_id=space_id,
        graph_ids=graph_ids,
    )
    entity_counts = _page_metric_counts(
        db,
        column=Entity.graph_id,
        model=Entity,
        space_id=space_id,
        graph_ids=graph_ids,
    )
    relation_counts = _page_metric_counts(
        db,
        column=Assertion.graph_id,
        model=Assertion,
        space_id=space_id,
        graph_ids=graph_ids,
    )
    event_counts = _page_metric_counts(
        db,
        column=ReportEvent.graph_id,
        model=ReportEvent,
        space_id=space_id,
        graph_ids=graph_ids,
    )
    assets = []
    for row in rows:
        asset_id = str(row.source_id)
        if row.asset_type == "dataset":
            assets.append(
                DataAssetOut(
                    asset_key=f"dataset:{asset_id}",
                    id=asset_id,
                    asset_type="dataset",
                    name=row.name,
                    description=row.description or "",
                    status=row.status,
                    space_id=space_id,
                    space_name=space_name,
                    storage_location=row.storage_location,
                    detail_path=(
                        f"/data-ingestion/catalog?dataset={asset_id}&space={space_id}"
                    ),
                    can_delete=False,
                    can_restore=False,
                    current_version_number=int(row.current_version_number or 0),
                    metrics=DataAssetMetrics(records=int(row.record_count or 0)),
                    created_at=row.created_at,
                    updated_at=row.updated_at,
                )
            )
        else:
            assets.append(
                DataAssetOut(
                    asset_key=f"report_graph:{asset_id}",
                    id=asset_id,
                    asset_type="report_graph_collection",
                    name=row.name,
                    description=row.description or "",
                    status=row.status,
                    space_id=space_id,
                    space_name=space_name,
                    storage_location=(
                        f"{database_label}:report_graph_*"
                        if database_label
                        else "report_graph_*"
                    ),
                    detail_path=(f"/report-graph?space={space_id}&graph={asset_id}"),
                    can_delete=bool(row.can_delete),
                    can_restore=bool(row.can_restore),
                    current_version_number=int(row.current_version_number or 1),
                    metrics=DataAssetMetrics(
                        reports=report_counts.get(asset_id, 0),
                        entities=entity_counts.get(asset_id, 0),
                        relations=relation_counts.get(asset_id, 0),
                        events=event_counts.get(asset_id, 0),
                    ),
                    created_at=row.created_at,
                    updated_at=row.updated_at,
                )
            )
    return {
        "items": assets,
        "total": total,
        "page": page,
        "page_size": page_size,
    }


def _extraction_rule_metadata(run: ExtractionRun) -> dict[str, Any]:
    stage_status = run.stage_status or {}
    rule_profile = stage_status.get("rule_profile")
    return rule_profile if isinstance(rule_profile, dict) else {}


def _extraction_model_name(run: ExtractionRun) -> str:
    stage_status = run.stage_status or {}
    model_resolution = stage_status.get("model_resolution")
    if not isinstance(model_resolution, dict):
        return ""
    return str(
        model_resolution.get("model_name") or model_resolution.get("model_id") or ""
    )


def _extraction_progress(run: ExtractionRun) -> int:
    if run.status in {"success", "success_with_warnings"}:
        return 100
    completed = sum(
        1
        for key, value in (run.stage_status or {}).items()
        if key
        not in {
            "rule_profile",
            "model_resolution",
            "batch",
        }
        and isinstance(value, dict)
        and value.get("status") == "success"
    )
    return min(95, round(completed / 12 * 100))


def list_unified_tasks(
    db: Session,
    *,
    space_id: str,
    visible_report_ids: set[str] | None = None,
    q: str = "",
    task_type: str = "",
    status: str = "",
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    keyword = q.strip()
    like = f"%{keyword}%"
    selects = []
    if not task_type or task_type == "ingestion":
        filters = []
        if status:
            filters.append(IngestionRun.status == status)
        if keyword:
            filters.append(
                or_(
                    IngestionRun.original_name.like(like),
                    IngestionRun.source_object.like(like),
                    IngestionRun.status.like(like),
                    IngestionRun.template_code.like(like),
                    Dataset.name.like(like),
                )
            )
        selects.append(
            select(
                literal("ingestion").label("task_type"),
                IngestionRun.id.label("source_id"),
                IngestionRun.status.label("status"),
                case(
                    (IngestionRun.status == "success", literal("complete")),
                    (IngestionRun.status == "failure", literal("failed")),
                    (IngestionRun.status == "failed", literal("failed")),
                    (IngestionRun.status == "cancelled", literal("cancelled")),
                    else_=IngestionRun.status,
                ).label("current_stage"),
                IngestionRun.dataset_id.label("asset_id"),
                Dataset.name.label("asset_name"),
                IngestionRun.original_name.label("filename"),
                IngestionRun.source_object.label("source_object"),
                literal("").label("report_id"),
                literal("").label("owner_subject"),
                IngestionRun.created_at.label("created_at"),
                IngestionRun.started_at.label("started_at"),
                IngestionRun.finished_at.label("finished_at"),
                IngestionRun.error_message.label("error_message"),
            )
            .select_from(IngestionRun)
            .join(Dataset, Dataset.id == IngestionRun.dataset_id)
            .where(*filters)
        )
    if not task_type or task_type == "report_extraction":
        filters = [
            ExtractionRun.space_id == space_id,
            Report.deleted_at.is_(None),
        ]
        if visible_report_ids is not None:
            filters.append(Report.id.in_(visible_report_ids))
        if status:
            filters.append(ExtractionRun.status == status)
        if keyword:
            filters.append(
                or_(
                    ReportVersion.original_name.like(like),
                    Report.title.like(like),
                    ExtractionRun.status.like(like),
                    ReportGraphCollection.name.like(like),
                )
            )
        selects.append(
            select(
                literal("report_extraction").label("task_type"),
                ExtractionRun.id.label("source_id"),
                ExtractionRun.status.label("status"),
                ExtractionRun.current_stage.label("current_stage"),
                Report.graph_id.label("asset_id"),
                ReportGraphCollection.name.label("asset_name"),
                ReportVersion.original_name.label("filename"),
                Report.title.label("source_object"),
                Report.id.label("report_id"),
                Report.owner_subject.label("owner_subject"),
                ExtractionRun.created_at.label("created_at"),
                ExtractionRun.started_at.label("started_at"),
                ExtractionRun.finished_at.label("finished_at"),
                ExtractionRun.error_message.label("error_message"),
            )
            .select_from(ExtractionRun)
            .join(Report, Report.id == ExtractionRun.report_id)
            .join(
                ReportVersion,
                ReportVersion.id == ExtractionRun.report_version_id,
            )
            .outerjoin(
                ReportGraphCollection,
                ReportGraphCollection.id == Report.graph_id,
            )
            .where(*filters)
        )
    if not selects:
        return {
            "items": [],
            "total": 0,
            "page": page,
            "page_size": page_size,
            "queue": DataTaskQueueOut(
                ingestion_workers=INGESTION_PIPELINE_WORKERS,
                report_extraction_workers=REPORT_EXTRACTION_TASK_WORKERS,
                max_report_batch_files=MAX_REPORT_BATCH_FILES,
            ),
        }
    task_union = union_all(*selects).subquery()
    total = int(db.scalar(select(func.count()).select_from(task_union)) or 0)
    rows = db.execute(
        select(task_union)
        .order_by(
            task_union.c.created_at.desc(),
            task_union.c.source_id.asc(),
        )
        .offset((page - 1) * page_size)
        .limit(page_size)
    ).all()
    ingestion_ids = [str(row.source_id) for row in rows if row.task_type == "ingestion"]
    extraction_ids = [
        str(row.source_id) for row in rows if row.task_type == "report_extraction"
    ]
    ingestion_runs = {
        run.id: run
        for run in (
            db.scalars(
                select(IngestionRun).where(IngestionRun.id.in_(ingestion_ids))
            ).all()
            if ingestion_ids
            else []
        )
    }
    extraction_runs = {
        run.id: run
        for run in (
            db.scalars(
                select(ExtractionRun).where(ExtractionRun.id.in_(extraction_ids))
            ).all()
            if extraction_ids
            else []
        )
    }
    tasks = []
    for row in rows:
        task_id = str(row.source_id)
        if row.task_type == "ingestion":
            run = ingestion_runs.get(task_id)
            tasks.append(
                UnifiedTaskOut(
                    task_key=f"ingestion:{task_id}",
                    id=task_id,
                    task_type="ingestion",
                    status=row.status,
                    current_stage=row.current_stage,
                    asset_key=f"dataset:{row.asset_id}",
                    asset_id=str(row.asset_id),
                    asset_name=row.asset_name or "",
                    filename=row.filename,
                    source_object=row.source_object or "",
                    report_id="",
                    owner_subject=str(
                        ((run.source_context or {}) if run else {}).get("owner_subject")
                        or ""
                    ),
                    counts={
                        "fetched": int(run.fetched_count or 0),
                        "inserted": int(run.inserted_count or 0),
                        "updated": int(run.updated_count or 0),
                        "duplicates": int(run.duplicate_count or 0),
                        "errors": int(run.error_count or 0),
                    }
                    if run
                    else {},
                    created_at=row.created_at,
                    started_at=row.started_at,
                    finished_at=row.finished_at,
                    error_message=row.error_message or "",
                    progress=100
                    if row.status in {"success", "failed", "cancelled"}
                    else (50 if row.status == "running" else 0),
                )
            )
            continue
        run = extraction_runs.get(task_id)
        rule_metadata = _extraction_rule_metadata(run) if run else {}
        raw_warnings = list(run.warnings or []) if run else []
        warning_details = serialize_warning_details(raw_warnings)
        normalized_status = (
            report_status_for_warnings(raw_warnings)
            if row.status == "success_with_warnings"
            else row.status
        )
        tasks.append(
            UnifiedTaskOut(
                task_key=f"report_extraction:{task_id}",
                id=task_id,
                task_type="report_extraction",
                status=normalized_status,
                current_stage=row.current_stage,
                asset_key=f"report_graph:{row.asset_id}",
                asset_id=str(row.asset_id),
                asset_name=row.asset_name or "",
                filename=row.filename or row.source_object or "",
                source_object=row.source_object or "",
                report_id=str(row.report_id or ""),
                owner_subject=row.owner_subject or "",
                counts={
                    key: int(value)
                    for key, value in ((run.counts or {}) if run else {}).items()
                    if isinstance(value, (int, float))
                },
                model_name=_extraction_model_name(run) if run else "",
                rule_source=str(rule_metadata.get("source") or ""),
                rule_version=str(rule_metadata.get("version") or ""),
                created_at=row.created_at,
                started_at=row.started_at,
                finished_at=row.finished_at,
                error_message=row.error_message or "",
                warnings=warning_details,
                progress=_extraction_progress(run) if run else 0,
                can_cancel=row.status in {"queued", "running"},
                can_resume=False,
                can_requeue=bool(run and row.status in {"failed", "cancelled"}),
                execution_mode=(
                    "no_agent"
                    if run and run.model_version.startswith("rules-")
                    else "agent"
                ),
            )
        )
    return {
        "items": tasks,
        "total": total,
        "page": page,
        "page_size": page_size,
        "queue": DataTaskQueueOut(
            ingestion_workers=INGESTION_PIPELINE_WORKERS,
            report_extraction_workers=REPORT_EXTRACTION_TASK_WORKERS,
            max_report_batch_files=MAX_REPORT_BATCH_FILES,
        ),
    }
