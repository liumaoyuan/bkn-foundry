from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from sqlalchemy import (
    JSON,
    BigInteger,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    mapped_column,
    relationship,
    validates,
)
from sqlalchemy.types import TypeDecorator

from .dataset_naming import normalize_resource_name


def utc_now() -> datetime:
    return datetime.now(UTC)


def new_id() -> str:
    return uuid4().hex[:16]


class UTCDateTime(TypeDecorator[datetime]):
    """Store UTC without offsets and restore UTC for every database read."""

    impl = DateTime
    cache_ok = True

    def process_bind_param(self, value: datetime | None, _dialect) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            return value
        return value.astimezone(UTC).replace(tzinfo=None)

    def process_result_value(self, value: datetime | None, _dialect) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)


class Base(DeclarativeBase):
    pass


class DataSpace(Base):
    __tablename__ = "data_spaces"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    name_normalized: Mapped[str] = mapped_column(
        String(160),
        nullable=False,
        default="",
        unique=True,
    )
    slug: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    database_url_encrypted: Mapped[str] = mapped_column(Text, nullable=False)
    database_label: Mapped[str] = mapped_column(String(255), default="")
    is_default: Mapped[bool] = mapped_column(default=False, index=True)
    status: Mapped[str] = mapped_column(String(24), default="ready", index=True)
    last_error: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
    )

    @validates("name")
    def _sync_name_normalized(self, _key: str, value: str) -> str:
        name = str(value or "").strip()
        self.name_normalized = normalize_resource_name(name)
        return name


class DataSource(Base):
    __tablename__ = "data_sources"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    source_type: Mapped[str] = mapped_column(String(32), nullable=False)
    config: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    status: Mapped[str] = mapped_column(String(24), default="ready")
    last_checked_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
    )


class Dataset(Base):
    __tablename__ = "datasets"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    name_normalized: Mapped[str | None] = mapped_column(
        String(160),
        nullable=True,
        default=None,
        unique=True,
    )
    slug: Mapped[str] = mapped_column(String(120), nullable=False, unique=True)
    description: Mapped[str] = mapped_column(Text, default="")
    data_type: Mapped[str] = mapped_column(String(32), default="mixed")
    target_table: Mapped[str] = mapped_column(String(120), default="")
    storage_mode: Mapped[str] = mapped_column(String(24), default="auto")
    upsert_keys: Mapped[list[str]] = mapped_column(JSON, default=list)
    source_metadata: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    physical_table: Mapped[str] = mapped_column(String(80), default="")
    partition_mode: Mapped[str] = mapped_column(String(24), default="")
    record_count: Mapped[int] = mapped_column(Integer, default=0)
    current_run_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    current_version_number: Mapped[int] = mapped_column(Integer, default=0)
    lifecycle_status: Mapped[str] = mapped_column(
        String(24),
        default="active",
        index=True,
    )
    last_ingested_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
    )

    records: Mapped[list[DatasetRecord]] = relationship(
        back_populates="dataset",
        cascade="all, delete-orphan",
    )
    tables: Mapped[list[DatasetTable]] = relationship(
        back_populates="dataset",
        cascade="all, delete-orphan",
    )
    publication: Mapped[DatasetPublication | None] = relationship(
        back_populates="dataset",
        cascade="all, delete-orphan",
        single_parent=True,
        uselist=False,
    )

    @property
    def publication_status(self) -> str:
        return self.publication.status if self.publication else "not_published"

    @property
    def table_count(self) -> int:
        return len(self.tables or [])

    @property
    def default_table_id(self) -> str:
        default = next(
            (table for table in (self.tables or []) if table.is_default),
            None,
        )
        return default.id if default is not None else ""


class DatasetTable(Base):
    __tablename__ = "dataset_tables"
    __table_args__ = (
        UniqueConstraint(
            "dataset_id",
            "slug",
            name="uq_dataset_table_dataset_slug",
        ),
        UniqueConstraint(
            "dataset_id",
            "display_name",
            name="uq_dataset_table_dataset_name",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    display_name: Mapped[str] = mapped_column(String(160), nullable=False)
    slug: Mapped[str] = mapped_column(String(160), nullable=False)
    is_default: Mapped[bool] = mapped_column(default=False, index=True)
    table_type: Mapped[str] = mapped_column(String(24), default="tabular", index=True)
    schema_signature: Mapped[str] = mapped_column(String(96), default="", index=True)
    field_schema: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)
    physical_table: Mapped[str] = mapped_column(
        String(80),
        nullable=False,
        unique=True,
    )
    storage_mode: Mapped[str] = mapped_column(String(24), default="dedicated")
    partition_mode: Mapped[str] = mapped_column(String(24), default="")
    upsert_keys: Mapped[list[str]] = mapped_column(JSON, default=list)
    record_count: Mapped[int] = mapped_column(Integer, default=0)
    current_run_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    current_version_number: Mapped[int] = mapped_column(Integer, default=0)
    table_revision: Mapped[int] = mapped_column(Integer, default=0)
    lifecycle_status: Mapped[str] = mapped_column(
        String(24),
        default="active",
        index=True,
    )
    deleted_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    source_metadata: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    quality_status: Mapped[str] = mapped_column(String(24), default="not_checked")
    publication_status: Mapped[str] = mapped_column(
        String(24),
        default="not_published",
        index=True,
    )
    legacy_dataset_id: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        unique=True,
        index=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )

    dataset: Mapped[Dataset] = relationship(back_populates="tables")


class IngestionBatch(Base):
    __tablename__ = "ingestion_batches"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id"),
        nullable=False,
        index=True,
    )
    original_name: Mapped[str] = mapped_column(String(255), nullable=False)
    file_sha256: Mapped[str] = mapped_column(String(64), default="", index=True)
    file_size: Mapped[int] = mapped_column(BigInteger, default=0)
    source: Mapped[str] = mapped_column(String(32), default="upload")
    resource_key: Mapped[str] = mapped_column(String(160), default="", index=True)
    member_key: Mapped[str] = mapped_column(String(160), default="", index=True)
    raw_snapshot_path: Mapped[str] = mapped_column(Text, default="")
    raw_snapshot_sha256: Mapped[str] = mapped_column(String(64), default="")
    raw_snapshot_format: Mapped[str] = mapped_column(String(32), default="")
    raw_snapshot_truncated: Mapped[bool] = mapped_column(default=False)
    status: Mapped[str] = mapped_column(String(24), default="queued", index=True)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )
    completed_at: Mapped[datetime | None] = mapped_column(UTCDateTime())


class DatasetPublication(Base):
    __tablename__ = "dataset_publications"

    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id"),
        primary_key=True,
    )
    catalog_id: Mapped[str] = mapped_column(String(64), default="", index=True)
    resource_id: Mapped[str] = mapped_column(String(64), default="")
    status: Mapped[str] = mapped_column(
        String(24),
        default="not_published",
        index=True,
    )
    discovery_started: Mapped[bool] = mapped_column(default=False)
    last_error: Mapped[str] = mapped_column(Text, default="")
    last_published_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )
    dataset: Mapped[Dataset] = relationship(back_populates="publication")


class DatasetTablePublication(Base):
    __tablename__ = "dataset_table_publications"

    table_id: Mapped[str] = mapped_column(
        ForeignKey("dataset_tables.id", ondelete="CASCADE"),
        primary_key=True,
    )
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    catalog_id: Mapped[str] = mapped_column(String(64), default="", index=True)
    resource_id: Mapped[str] = mapped_column(String(160), default="")
    status: Mapped[str] = mapped_column(
        String(24),
        default="not_published",
        index=True,
    )
    discovery_started: Mapped[bool] = mapped_column(default=False)
    last_error: Mapped[str] = mapped_column(Text, default="")
    last_published_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )


class DataQualityCheck(Base):
    __tablename__ = "data_quality_checks"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id"),
        nullable=False,
        index=True,
    )
    table_id: Mapped[str | None] = mapped_column(
        ForeignKey("dataset_tables.id"),
        nullable=True,
        index=True,
    )
    status: Mapped[str] = mapped_column(
        String(24),
        default="queued",
        index=True,
    )
    scope: Mapped[str] = mapped_column(String(24), default="full")
    total_records: Mapped[int] = mapped_column(Integer, default=0)
    report: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    error_message: Mapped[str] = mapped_column(Text, default="")
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )


class PipelineTemplate(Base):
    __tablename__ = "pipeline_templates"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    code: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    description: Mapped[str] = mapped_column(Text, default="")
    supported_types: Mapped[list[str]] = mapped_column(JSON, default=list)
    steps: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)
    enabled: Mapped[bool] = mapped_column(default=True)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
    )

    @property
    def target_dataset_types(self) -> list[str]:
        from .pipeline_compatibility import pipeline_target_dataset_types

        return pipeline_target_dataset_types(self.code)


class McpToolDefinition(Base):
    __tablename__ = "mcp_tool_definitions"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    name: Mapped[str] = mapped_column(String(80), nullable=False, unique=True)
    display_name: Mapped[str] = mapped_column(String(120), nullable=False)
    description: Mapped[str] = mapped_column(Text, default="")
    read_only: Mapped[bool] = mapped_column(default=True)
    requires_approval: Mapped[bool] = mapped_column(default=True)
    tool_type: Mapped[str] = mapped_column(String(24), default="http")
    config: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    enabled: Mapped[bool] = mapped_column(default=True, index=True)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )


class SkillDefinition(Base):
    __tablename__ = "skill_definitions"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    name: Mapped[str] = mapped_column(String(80), nullable=False, unique=True)
    display_name: Mapped[str] = mapped_column(String(120), nullable=False)
    description: Mapped[str] = mapped_column(Text, default="")
    content: Mapped[str] = mapped_column(Text, nullable=False)
    enabled: Mapped[bool] = mapped_column(default=True, index=True)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )


class StructuredParseProfile(Base):
    __tablename__ = "structured_parse_profiles"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "name",
            name="uq_structured_parse_profile_space_name",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), default="default", index=True)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    description: Mapped[str] = mapped_column(Text, default="")
    active_version: Mapped[int] = mapped_column(Integer, default=0, index=True)
    created_by: Mapped[str] = mapped_column(String(128), default="")
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )


class StructuredParseProfileVersion(Base):
    __tablename__ = "structured_parse_profile_versions"
    __table_args__ = (
        UniqueConstraint(
            "profile_id",
            "version",
            name="uq_structured_parse_profile_version",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    profile_id: Mapped[str] = mapped_column(
        ForeignKey("structured_parse_profiles.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    checksum: Mapped[str] = mapped_column(String(96), default="", index=True)
    config: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_by: Mapped[str] = mapped_column(String(128), default="")
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )


class AutoScanJob(Base):
    __tablename__ = "auto_scan_jobs"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    source_id: Mapped[str] = mapped_column(
        ForeignKey("data_sources.id"),
        nullable=False,
        index=True,
    )
    dataset_id: Mapped[str | None] = mapped_column(
        ForeignKey("datasets.id"),
        index=True,
    )
    target_table_id: Mapped[str | None] = mapped_column(
        ForeignKey("dataset_tables.id"),
        nullable=True,
        index=True,
    )
    routing_mode: Mapped[str] = mapped_column(String(24), default="single")
    template_code: Mapped[str] = mapped_column(
        String(64),
        default="auto",
    )
    structured_profile_id: Mapped[str] = mapped_column(String(64), default="")
    structured_profile_version: Mapped[int] = mapped_column(Integer, default=0)
    schema_snapshot: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    scan_type: Mapped[str] = mapped_column(String(32), nullable=False)
    path: Mapped[str] = mapped_column(Text, default="")
    recursive: Mapped[bool] = mapped_column(default=False)
    file_pattern: Mapped[str] = mapped_column(String(160), default="*")
    interval_seconds: Mapped[int] = mapped_column(Integer, default=300)
    schedule_type: Mapped[str] = mapped_column(String(24), default="interval")
    schedule_time: Mapped[str] = mapped_column(String(5), default="02:00")
    weekdays: Mapped[list[int]] = mapped_column(JSON, default=list)
    cron_expression: Mapped[str] = mapped_column(String(160), default="")
    timezone: Mapped[str] = mapped_column(String(80), default="Asia/Shanghai")
    enabled: Mapped[bool] = mapped_column(default=True, index=True)
    status: Mapped[str] = mapped_column(String(24), default="ready")
    last_scan_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    next_scan_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        index=True,
    )
    last_error: Mapped[str] = mapped_column(Text, default="")
    last_run_id: Mapped[str | None] = mapped_column(String(32))
    processed_count: Mapped[int] = mapped_column(Integer, default=0)
    scan_state: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )

    source: Mapped[DataSource] = relationship()
    dataset: Mapped[Dataset | None] = relationship()
    target_table: Mapped[DatasetTable | None] = relationship()


class DataSourceRoute(Base):
    __tablename__ = "data_source_routes"
    __table_args__ = (
        UniqueConstraint("source_id", "signature", name="uq_source_route_signature"),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    source_id: Mapped[str] = mapped_column(
        ForeignKey("data_sources.id"),
        nullable=False,
        index=True,
    )
    match: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    signature: Mapped[str] = mapped_column(String(255), nullable=False)
    target_dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id"),
        nullable=False,
        index=True,
    )
    target_table_id: Mapped[str | None] = mapped_column(
        ForeignKey("dataset_tables.id"),
        nullable=True,
        index=True,
    )
    matching_strategy: Mapped[str] = mapped_column(
        String(24),
        default="schema_match",
    )
    template_code: Mapped[str] = mapped_column(String(64), default="auto")
    structured_profile_id: Mapped[str] = mapped_column(String(64), default="")
    structured_profile_version: Mapped[int] = mapped_column(Integer, default=0)
    schema_snapshot: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    enabled: Mapped[bool] = mapped_column(default=True, index=True)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )

    source: Mapped[DataSource] = relationship()
    dataset: Mapped[Dataset] = relationship()
    target_table: Mapped[DatasetTable | None] = relationship()


class IngestionRun(Base):
    __tablename__ = "ingestion_runs"
    __table_args__ = (
        Index(
            "ix_ingestion_runs_batch_table_version",
            "dataset_id",
            "table_id",
            "batch_id",
            "version_number",
        ),
        Index(
            "ix_ingestion_runs_batch_dataset_version",
            "dataset_id",
            "batch_id",
            "dataset_version_number",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    bulk_batch_id: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        index=True,
    )
    bulk_item_id: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        index=True,
    )
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id"),
        nullable=False,
        index=True,
    )
    table_id: Mapped[str | None] = mapped_column(
        ForeignKey("dataset_tables.id"),
        nullable=True,
        index=True,
    )
    batch_id: Mapped[str | None] = mapped_column(
        ForeignKey("ingestion_batches.id"),
        nullable=True,
        index=True,
    )
    source_id: Mapped[str | None] = mapped_column(
        ForeignKey("data_sources.id"),
        index=True,
    )
    template_code: Mapped[str] = mapped_column(String(64), nullable=False)
    structured_profile_id: Mapped[str] = mapped_column(String(64), default="", index=True)
    structured_profile_version: Mapped[int] = mapped_column(Integer, default=0)
    schema_snapshot: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    status: Mapped[str] = mapped_column(String(24), default="queued", index=True)
    original_name: Mapped[str] = mapped_column(String(255), nullable=False)
    file_type: Mapped[str] = mapped_column(String(32), default="unknown")
    media_type: Mapped[str] = mapped_column(String(120), default="")
    source_object: Mapped[str] = mapped_column(String(255), default="")
    source_context: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    file_size: Mapped[int] = mapped_column(BigInteger, default=0)
    fingerprint: Mapped[str] = mapped_column(String(64), default="", index=True)
    dedupe_fingerprint: Mapped[str] = mapped_column(String(64), default="", index=True)
    pipeline_signature: Mapped[str] = mapped_column(
        String(96),
        default="",
        index=True,
    )
    resource_key: Mapped[str] = mapped_column(String(160), default="", index=True)
    member_key: Mapped[str] = mapped_column(String(160), default="", index=True)
    version_number: Mapped[int] = mapped_column(Integer, default=0, index=True)
    dataset_version_number: Mapped[int] = mapped_column(Integer, default=0, index=True)
    is_current: Mapped[bool] = mapped_column(default=False, index=True)
    activated_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    source_path: Mapped[str] = mapped_column(Text, default="")
    artifact_path: Mapped[str] = mapped_column(Text, default="")
    fetched_count: Mapped[int] = mapped_column(Integer, default=0)
    inserted_count: Mapped[int] = mapped_column(Integer, default=0)
    updated_count: Mapped[int] = mapped_column(Integer, default=0)
    duplicate_count: Mapped[int] = mapped_column(Integer, default=0)
    deleted_count: Mapped[int] = mapped_column(Integer, default=0)
    error_count: Mapped[int] = mapped_column(Integer, default=0)
    operation_type: Mapped[str] = mapped_column(String(32), default="ingest", index=True)
    change_reason: Mapped[str] = mapped_column(Text, default="")
    extraction_status: Mapped[str] = mapped_column(String(24), default="")
    quality_metadata: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    incremental_cursor_before: Mapped[str] = mapped_column(String(255), default="")
    incremental_cursor_after: Mapped[str] = mapped_column(String(255), default="")
    raw_snapshot_path: Mapped[str] = mapped_column(Text, default="")
    raw_snapshot_sha256: Mapped[str] = mapped_column(String(64), default="")
    raw_row_count: Mapped[int] = mapped_column(Integer, default=0)
    raw_snapshot_status: Mapped[str] = mapped_column(String(24), default="")
    restored_from_run_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    restore_mode: Mapped[str] = mapped_column(String(24), default="")
    cancel_requested: Mapped[bool] = mapped_column(default=False, index=True)
    error_message: Mapped[str] = mapped_column(Text, default="")
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )

    dataset: Mapped[Dataset] = relationship()
    table: Mapped[DatasetTable | None] = relationship()
    batch: Mapped[IngestionBatch | None] = relationship()
    source: Mapped[DataSource | None] = relationship()
    stages: Mapped[list[StageRun]] = relationship(
        back_populates="run",
        cascade="all, delete-orphan",
    )
    assets: Mapped[list[DataAsset]] = relationship(
        back_populates="run",
        cascade="all, delete-orphan",
    )

    @property
    def table_name(self) -> str:
        return self.table.display_name if self.table is not None else ""


class StageRun(Base):
    __tablename__ = "stage_runs"
    __table_args__ = (UniqueConstraint("run_id", "stage_key", name="uq_run_stage_key"),)

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    run_id: Mapped[str] = mapped_column(
        ForeignKey("ingestion_runs.id"),
        nullable=False,
        index=True,
    )
    sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    stage_key: Mapped[str] = mapped_column(String(64), nullable=False)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="pending")
    input_count: Mapped[int] = mapped_column(Integer, default=0)
    output_count: Mapped[int] = mapped_column(Integer, default=0)
    changed_count: Mapped[int] = mapped_column(Integer, default=0)
    warning_count: Mapped[int] = mapped_column(Integer, default=0)
    rejected_count: Mapped[int] = mapped_column(Integer, default=0)
    duration_ms: Mapped[int] = mapped_column(Integer, default=0)
    rule_version: Mapped[str] = mapped_column(String(64), default="")
    summary: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    logs: Mapped[list[str]] = mapped_column(JSON, default=list)
    error_message: Mapped[str] = mapped_column(Text, default="")
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())

    run: Mapped[IngestionRun] = relationship(back_populates="stages")


class DatasetRecord(Base):
    __tablename__ = "dataset_records"
    __table_args__ = (
        UniqueConstraint(
            "dataset_id",
            "table_id",
            "fingerprint",
            name="uq_dataset_record_table_fingerprint",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id"),
        nullable=False,
        index=True,
    )
    table_id: Mapped[str | None] = mapped_column(
        ForeignKey("dataset_tables.id"),
        nullable=True,
        index=True,
    )
    run_id: Mapped[str] = mapped_column(
        ForeignKey("ingestion_runs.id"),
        nullable=False,
        index=True,
    )
    fingerprint: Mapped[str] = mapped_column(String(96), nullable=False)
    record_key: Mapped[str] = mapped_column(String(96), default="", index=True)
    data_type: Mapped[str] = mapped_column(String(32), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    asset_path: Mapped[str] = mapped_column(Text, default="")
    source_id: Mapped[str | None] = mapped_column(String(32), index=True)
    source_object: Mapped[str] = mapped_column(String(255), default="")
    source_locator: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    raw_locator: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    is_deleted: Mapped[bool] = mapped_column(default=False, index=True)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )

    dataset: Mapped[Dataset] = relationship(back_populates="records")
    table: Mapped[DatasetTable | None] = relationship()

    @property
    def stable_record_id(self) -> str:
        identity = self.record_key or self.fingerprint
        if (
            self.table_id
            and self.table is not None
            and not self.table.is_default
            and not self.table.legacy_dataset_id
        ):
            return hashlib.sha256(
                f"{self.dataset_id}:{self.table_id}:{identity}".encode("utf-8")
            ).hexdigest()[:32]
        return hashlib.sha256(
            f"{self.dataset_id}:{identity}".encode("utf-8")
        ).hexdigest()[:32]


class DatasetRecordRevision(Base):
    __tablename__ = "dataset_record_revisions"
    __table_args__ = (
        UniqueConstraint(
            "record_id",
            "run_id",
            name="uq_record_revision_record_run",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id"),
        nullable=False,
        index=True,
    )
    table_id: Mapped[str] = mapped_column(
        ForeignKey("dataset_tables.id"),
        nullable=False,
        index=True,
    )
    record_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    run_id: Mapped[str] = mapped_column(
        ForeignKey("ingestion_runs.id"),
        nullable=False,
        index=True,
    )
    revision_number: Mapped[int] = mapped_column(Integer, default=1)
    change_type: Mapped[str] = mapped_column(String(24), default="updated")
    before_fingerprint: Mapped[str] = mapped_column(String(96), default="")
    after_fingerprint: Mapped[str] = mapped_column(String(96), default="")
    before_payload: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    after_payload: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    before_source_locator: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    after_source_locator: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now)


class DatasetRecordSnapshot(Base):
    __tablename__ = "dataset_record_snapshots"
    __table_args__ = (
        UniqueConstraint(
            "run_id",
            "fingerprint",
            name="uq_record_snapshot_run_fingerprint",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id"),
        nullable=False,
        index=True,
    )
    table_id: Mapped[str] = mapped_column(
        ForeignKey("dataset_tables.id"),
        nullable=False,
        index=True,
    )
    run_id: Mapped[str] = mapped_column(
        ForeignKey("ingestion_runs.id"),
        nullable=False,
        index=True,
    )
    record_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    record_key: Mapped[str] = mapped_column(String(96), default="", index=True)
    fingerprint: Mapped[str] = mapped_column(String(96), nullable=False)
    data_type: Mapped[str] = mapped_column(String(32), default="row")
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    raw_locator: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    source_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    source_object: Mapped[str] = mapped_column(String(255), default="")
    source_locator: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    asset_path: Mapped[str] = mapped_column(Text, default="")
    change_type: Mapped[str] = mapped_column(String(24), default="unchanged")
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now)


class DatasetRecordDedupe(Base):
    __tablename__ = "dataset_record_dedupes"
    __table_args__ = (
        UniqueConstraint(
            "dataset_id",
            "table_id",
            "dedupe_key",
            name="uq_dataset_record_dedupe_key",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id"),
        nullable=False,
        index=True,
    )
    table_id: Mapped[str] = mapped_column(
        ForeignKey("dataset_tables.id"),
        nullable=False,
        index=True,
    )
    dedupe_key: Mapped[str] = mapped_column(String(128), nullable=False)
    fingerprint: Mapped[str] = mapped_column(String(96), nullable=False, index=True)
    record_key: Mapped[str] = mapped_column(String(96), default="", index=True)
    file_sha256: Mapped[str] = mapped_column(String(64), default="")
    pipeline_signature: Mapped[str] = mapped_column(String(96), default="")
    dedupe_result: Mapped[str] = mapped_column(String(24), default="inserted")
    record_id: Mapped[str] = mapped_column(String(32), default="")
    run_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )


class DatasetAuditLog(Base):
    __tablename__ = "dataset_audit_logs"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    dataset_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    table_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    action: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    actor: Mapped[str] = mapped_column(String(160), default="")
    object_type: Mapped[str] = mapped_column(String(32), default="")
    object_id: Mapped[str] = mapped_column(String(64), default="")
    details: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )


class InstanceMount(Base):
    """An independent link from a data record to an ontology object instance."""

    __tablename__ = "instance_mounts"
    __table_args__ = (
        UniqueConstraint(
            "content_fingerprint",
            "target_kn_id",
            "target_object_type_id",
            "target_instance_uk",
            name="uq_instance_mount_content_target",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    source_space_id: Mapped[str] = mapped_column(String(64), index=True)
    source_space_name: Mapped[str] = mapped_column(String(120), default="")
    dataset_id: Mapped[str] = mapped_column(String(32), index=True)
    dataset_name: Mapped[str] = mapped_column(String(120), default="")
    table_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    table_name: Mapped[str] = mapped_column(String(160), default="")
    record_id: Mapped[str] = mapped_column(String(32), index=True)
    stable_record_id: Mapped[str] = mapped_column(String(96), index=True)
    content_fingerprint: Mapped[str] = mapped_column(String(96), default="", index=True)
    run_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    source_kind: Mapped[str] = mapped_column(String(32), default="record")
    source_title: Mapped[str] = mapped_column(String(255), default="")
    source_object: Mapped[str] = mapped_column(String(255), default="")
    asset_path: Mapped[str] = mapped_column(Text, default="")
    media_type: Mapped[str] = mapped_column(String(120), default="")
    file_size: Mapped[int] = mapped_column(BigInteger, default=0)
    content_preview: Mapped[str] = mapped_column(Text, default="")

    target_kn_id: Mapped[str] = mapped_column(String(64), index=True)
    target_kn_name: Mapped[str] = mapped_column(String(120), default="")
    target_object_type_id: Mapped[str] = mapped_column(String(64), index=True)
    target_object_type_name: Mapped[str] = mapped_column(String(120), default="")
    target_scope: Mapped[str] = mapped_column(String(24), default="instance")
    target_instance_key: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    target_instance_uk: Mapped[str] = mapped_column(String(64), index=True)
    target_instance_display: Mapped[str] = mapped_column(String(255), default="")

    mount_kind: Mapped[str] = mapped_column(String(24), default="evidence")
    origin: Mapped[str] = mapped_column(String(24), default="manual")
    status: Mapped[str] = mapped_column(String(24), default="active", index=True)
    confidence: Mapped[float] = mapped_column(Float, default=1.0)
    reason: Mapped[str] = mapped_column(Text, default="")
    media_instance_id: Mapped[str] = mapped_column(String(96), default="")
    media_object_type_id: Mapped[str] = mapped_column(String(64), default="")
    media_relation_type_id: Mapped[str] = mapped_column(String(64), default="")
    media_sync_status: Mapped[str] = mapped_column(
        String(24),
        default="not_applicable",
        index=True,
    )
    media_sync_error: Mapped[str] = mapped_column(Text, default="")
    media_synced_at: Mapped[datetime | None] = mapped_column(UTCDateTime())

    created_by: Mapped[str] = mapped_column(String(128), default="")
    verified_by: Mapped[str] = mapped_column(String(128), default="")
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )
    sources: Mapped[list["InstanceMountSource"]] = relationship(
        back_populates="mount",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="InstanceMountSource.created_at",
    )

    @property
    def source_count(self) -> int:
        return sum(1 for source in self.sources if source.status != "removed")


class InstanceMountSource(Base):
    """One ingestion source contributing content to a logical mount."""

    __tablename__ = "instance_mount_sources"
    __table_args__ = (
        UniqueConstraint(
            "mount_id",
            "source_space_id",
            "stable_record_id",
            name="uq_instance_mount_source_record",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    mount_id: Mapped[str] = mapped_column(
        ForeignKey("instance_mounts.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    source_space_id: Mapped[str] = mapped_column(String(64), index=True)
    source_space_name: Mapped[str] = mapped_column(String(120), default="")
    dataset_id: Mapped[str] = mapped_column(String(32), index=True)
    dataset_name: Mapped[str] = mapped_column(String(120), default="")
    table_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    table_name: Mapped[str] = mapped_column(String(160), default="")
    record_id: Mapped[str] = mapped_column(String(32), index=True)
    stable_record_id: Mapped[str] = mapped_column(String(96), index=True)
    content_fingerprint: Mapped[str] = mapped_column(String(96), default="", index=True)
    run_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    source_kind: Mapped[str] = mapped_column(String(32), default="record")
    source_title: Mapped[str] = mapped_column(String(255), default="")
    source_object: Mapped[str] = mapped_column(String(255), default="")
    asset_path: Mapped[str] = mapped_column(Text, default="")
    media_type: Mapped[str] = mapped_column(String(120), default="")
    file_size: Mapped[int] = mapped_column(BigInteger, default=0)
    content_preview: Mapped[str] = mapped_column(Text, default="")
    source_locator: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    status: Mapped[str] = mapped_column(String(24), default="active", index=True)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now)
    last_seen_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )

    mount: Mapped[InstanceMount] = relationship(back_populates="sources")


class DataAsset(Base):
    __tablename__ = "data_assets"
    __table_args__ = (UniqueConstraint("run_id", "sha256", name="uq_run_asset_sha256"),)

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    run_id: Mapped[str] = mapped_column(
        ForeignKey("ingestion_runs.id"),
        nullable=False,
        index=True,
    )
    original_name: Mapped[str] = mapped_column(String(255), nullable=False)
    stored_path: Mapped[str] = mapped_column(Text, nullable=False)
    media_type: Mapped[str] = mapped_column(String(120), default="")
    size: Mapped[int] = mapped_column(BigInteger, default=0)
    sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    kind: Mapped[str] = mapped_column(String(32), default="source")
    thumbnail_path: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        default="",
    )
    preview_path: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        default="",
    )
    asset_metadata: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
    )

    run: Mapped[IngestionRun] = relationship(back_populates="assets")


class AutoScanRun(Base):
    __tablename__ = "auto_scan_runs"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    job_id: Mapped[str] = mapped_column(
        ForeignKey("auto_scan_jobs.id"),
        nullable=False,
        index=True,
    )
    source_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    table_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    table_name: Mapped[str] = mapped_column(String(160), default="")
    scope: Mapped[str] = mapped_column(Text, default="")
    status: Mapped[str] = mapped_column(String(24), default="running", index=True)
    discovered_count: Mapped[int] = mapped_column(Integer, default=0)
    added_count: Mapped[int] = mapped_column(Integer, default=0)
    modified_count: Mapped[int] = mapped_column(Integer, default=0)
    deleted_count: Mapped[int] = mapped_column(Integer, default=0)
    renamed_count: Mapped[int] = mapped_column(Integer, default=0)
    schema_changed_count: Mapped[int] = mapped_column(Integer, default=0)
    unchanged_count: Mapped[int] = mapped_column(Integer, default=0)
    skipped_count: Mapped[int] = mapped_column(Integer, default=0)
    failed_count: Mapped[int] = mapped_column(Integer, default=0)
    remaining_count: Mapped[int] = mapped_column(Integer, default=0)
    error_message: Mapped[str] = mapped_column(Text, default="")
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )

    events: Mapped[list[AutoScanEvent]] = relationship(
        back_populates="scan_run",
        cascade="all, delete-orphan",
    )


class AutoScanEvent(Base):
    __tablename__ = "auto_scan_events"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    scan_run_id: Mapped[str] = mapped_column(
        ForeignKey("auto_scan_runs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    item_type: Mapped[str] = mapped_column(String(24), default="file")
    item_name: Mapped[str] = mapped_column(String(255), default="")
    source_identity: Mapped[str] = mapped_column(String(512), default="", index=True)
    previous_source_identity: Mapped[str] = mapped_column(
        String(512),
        default="",
    )
    change_type: Mapped[str] = mapped_column(
        String(24),
        default="unchanged",
        index=True,
    )
    status: Mapped[str] = mapped_column(String(24), default="skipped")
    ingestion_run_id: Mapped[str | None] = mapped_column(String(32), index=True)
    table_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    table_name: Mapped[str] = mapped_column(String(160), default="")
    table_action: Mapped[str] = mapped_column(String(24), default="")
    message: Mapped[str] = mapped_column(Text, default="")
    details: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )

    scan_run: Mapped[AutoScanRun] = relationship(back_populates="events")


class AgentSession(Base):
    __tablename__ = "agent_sessions"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    owner_id: Mapped[str] = mapped_column(String(128), default="", index=True)
    graph_id: Mapped[str] = mapped_column(String(32), default="default", index=True)
    agent_key: Mapped[str] = mapped_column(
        String(80),
        default="marine-data-ingestion-agent",
        index=True,
    )
    agent_type: Mapped[str] = mapped_column(
        String(80),
        default="ingestion",
    )
    tool_profile: Mapped[str] = mapped_column(
        String(80),
        default="data-ingestion",
    )
    approval_profile: Mapped[str] = mapped_column(
        String(80),
        default="data-ingestion-writes",
    )
    title: Mapped[str] = mapped_column(String(200), default="新会话")
    status: Mapped[str] = mapped_column(String(32), default="idle", index=True)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
        index=True,
    )

    messages: Mapped[list[AgentMessage]] = relationship(
        back_populates="session",
        cascade="all, delete-orphan",
    )
    approvals: Mapped[list[AgentApproval]] = relationship(
        back_populates="session",
        cascade="all, delete-orphan",
    )
    memories: Mapped[list[AgentMemory]] = relationship(
        back_populates="session",
        cascade="all, delete-orphan",
        order_by="AgentMemory.updated_at",
    )


class AgentMessage(Base):
    __tablename__ = "agent_messages"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    session_id: Mapped[str] = mapped_column(
        ForeignKey("agent_sessions.id"),
        nullable=False,
        index=True,
    )
    role: Mapped[str] = mapped_column(String(24), nullable=False)
    content: Mapped[str] = mapped_column(Text, default="")
    reasoning_content: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        default=None,
    )
    attachments: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)
    tool_calls: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)
    tool_call_id: Mapped[str] = mapped_column(String(160), default="")
    name: Mapped[str] = mapped_column(String(160), default="")
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )

    session: Mapped[AgentSession] = relationship(back_populates="messages")


class AgentApproval(Base):
    __tablename__ = "agent_approvals"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    session_id: Mapped[str] = mapped_column(
        ForeignKey("agent_sessions.id"),
        nullable=False,
        index=True,
    )
    message_id: Mapped[str] = mapped_column(
        ForeignKey("agent_messages.id"),
        nullable=False,
        index=True,
    )
    tool_call_id: Mapped[str] = mapped_column(String(160), nullable=False)
    tool_name: Mapped[str] = mapped_column(String(160), nullable=False)
    arguments: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    arguments_encrypted: Mapped[str] = mapped_column(Text, default="")
    status: Mapped[str] = mapped_column(String(24), default="pending", index=True)
    reason: Mapped[str] = mapped_column(Text, default="")
    result: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )
    resolved_at: Mapped[datetime | None] = mapped_column(UTCDateTime())

    session: Mapped[AgentSession] = relationship(back_populates="approvals")


class AgentMemory(Base):
    __tablename__ = "agent_memories"
    __table_args__ = (
        UniqueConstraint(
            "session_id",
            "memory_key",
            name="uq_agent_memory_session_key",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    session_id: Mapped[str] = mapped_column(
        ForeignKey("agent_sessions.id"),
        nullable=False,
        index=True,
    )
    memory_key: Mapped[str] = mapped_column(String(160), nullable=False)
    value: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )

    session: Mapped[AgentSession] = relationship(back_populates="memories")


class AgentBatchPlan(Base):
    __tablename__ = "agent_batch_plans"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    bulk_batch_id: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        index=True,
    )
    session_id: Mapped[str] = mapped_column(
        ForeignKey("agent_sessions.id"),
        nullable=False,
        index=True,
    )
    data_space_id: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="draft", index=True)
    created_by: Mapped[str] = mapped_column(String(128), default="")
    summary: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    warnings: Mapped[list[str]] = mapped_column(JSON, default=list)
    approved_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )

    groups: Mapped[list[AgentBatchGroup]] = relationship(
        back_populates="plan",
        cascade="all, delete-orphan",
    )
    items: Mapped[list[AgentBatchItem]] = relationship(
        back_populates="plan",
        cascade="all, delete-orphan",
    )


class AgentBatchGroup(Base):
    __tablename__ = "agent_batch_groups"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    plan_id: Mapped[str] = mapped_column(
        ForeignKey("agent_batch_plans.id"),
        nullable=False,
        index=True,
    )
    data_type_group: Mapped[str] = mapped_column(String(32), nullable=False)
    file_types: Mapped[list[str]] = mapped_column(JSON, default=list)
    attachment_ids: Mapped[list[str]] = mapped_column(JSON, default=list)
    template_code: Mapped[str] = mapped_column(String(64), nullable=False)
    target_dataset_id: Mapped[str | None] = mapped_column(String(32))
    target_dataset_name: Mapped[str] = mapped_column(String(120), default="")
    target_table_id: Mapped[str | None] = mapped_column(String(32))
    target_table_name: Mapped[str] = mapped_column(String(160), default="")
    table_intent: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    dataset_action: Mapped[str] = mapped_column(
        String(40),
        default="use_existing",
    )
    dataset_create_spec: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    status: Mapped[str] = mapped_column(String(24), default="pending", index=True)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now)

    plan: Mapped[AgentBatchPlan] = relationship(back_populates="groups")
    items: Mapped[list[AgentBatchItem]] = relationship(
        back_populates="group",
        cascade="all, delete-orphan",
    )


class AgentBatchItem(Base):
    __tablename__ = "agent_batch_items"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    bulk_item_id: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        index=True,
    )
    plan_id: Mapped[str] = mapped_column(
        ForeignKey("agent_batch_plans.id"),
        nullable=False,
        index=True,
    )
    group_id: Mapped[str] = mapped_column(
        ForeignKey("agent_batch_groups.id"),
        nullable=False,
        index=True,
    )
    source_kind: Mapped[str] = mapped_column(String(24), default="attachment")
    attachment_id: Mapped[str] = mapped_column(String(64), default="")
    file_path: Mapped[str] = mapped_column(Text, default="")
    filename: Mapped[str] = mapped_column(String(255), nullable=False)
    file_type: Mapped[str] = mapped_column(String(32), default="unknown")
    template_code: Mapped[str] = mapped_column(String(64), nullable=False)
    target_dataset_id: Mapped[str | None] = mapped_column(String(32))
    target_dataset_name: Mapped[str] = mapped_column(String(120), default="")
    target_table_id: Mapped[str | None] = mapped_column(String(32))
    target_table_name: Mapped[str] = mapped_column(String(160), default="")
    table_intent: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    target_source: Mapped[str] = mapped_column(String(32), default="existing")
    dataset_action: Mapped[str] = mapped_column(
        String(40),
        default="use_existing",
    )
    dataset_create_spec: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    sheet_names: Mapped[list[str]] = mapped_column(JSON, default=list)
    status: Mapped[str] = mapped_column(String(24), default="queued", index=True)
    error: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )

    plan: Mapped[AgentBatchPlan] = relationship(back_populates="items")
    group: Mapped[AgentBatchGroup] = relationship(back_populates="items")
    runs: Mapped[list[AgentBatchRun]] = relationship(
        back_populates="item",
        cascade="all, delete-orphan",
    )


class AgentBatchRun(Base):
    __tablename__ = "agent_batch_runs"
    __table_args__ = (
        UniqueConstraint("item_id", "run_id", name="uq_agent_batch_item_run"),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    item_id: Mapped[str] = mapped_column(
        ForeignKey("agent_batch_items.id"),
        nullable=False,
        index=True,
    )
    run_id: Mapped[str] = mapped_column(
        ForeignKey("ingestion_runs.id"),
        nullable=False,
        index=True,
    )
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id"),
        nullable=False,
        index=True,
    )
    table_id: Mapped[str | None] = mapped_column(String(32), index=True)
    table_name: Mapped[str] = mapped_column(String(160), default="")
    sheet_name: Mapped[str] = mapped_column(String(160), default="")
    status: Mapped[str] = mapped_column(String(24), default="queued", index=True)
    inserted_count: Mapped[int] = mapped_column(Integer, default=0)
    updated_count: Mapped[int] = mapped_column(Integer, default=0)
    duplicate_count: Mapped[int] = mapped_column(Integer, default=0)
    error: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
    )

    item: Mapped[AgentBatchItem] = relationship(back_populates="runs")


class BulkBatch(Base):
    """Durable parent batch shared by every large asynchronous workflow."""

    __tablename__ = "bulk_batches"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    batch_type: Mapped[str] = mapped_column(String(48), nullable=False, index=True)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    source_type: Mapped[str] = mapped_column(String(32), default="", index=True)
    source_id: Mapped[str] = mapped_column(String(64), default="", index=True)
    target_type: Mapped[str] = mapped_column(String(32), default="", index=True)
    target_id: Mapped[str] = mapped_column(String(64), default="", index=True)
    status: Mapped[str] = mapped_column(String(24), default="queued", index=True)
    total_items: Mapped[int] = mapped_column(Integer, default=0)
    pending_count: Mapped[int] = mapped_column(Integer, default=0)
    waiting_count: Mapped[int] = mapped_column(Integer, default=0)
    running_count: Mapped[int] = mapped_column(Integer, default=0)
    succeeded_count: Mapped[int] = mapped_column(Integer, default=0)
    failed_count: Mapped[int] = mapped_column(Integer, default=0)
    skipped_count: Mapped[int] = mapped_column(Integer, default=0)
    cancelled_count: Mapped[int] = mapped_column(Integer, default=0)
    config: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    summary: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_by: Mapped[str] = mapped_column(String(128), default="")
    pause_requested: Mapped[bool] = mapped_column(default=False, index=True)
    cancel_requested: Mapped[bool] = mapped_column(default=False, index=True)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
        index=True,
    )
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())

    items: Mapped[list["BulkBatchItem"]] = relationship(
        back_populates="batch",
        cascade="all, delete-orphan",
    )
    events: Mapped[list["BulkBatchEvent"]] = relationship(
        back_populates="batch",
        cascade="all, delete-orphan",
    )


class BulkBatchItem(Base):
    """One durable unit of work; waiting rows never occupy an executor thread."""

    __tablename__ = "bulk_batch_items"
    __table_args__ = (
        UniqueConstraint(
            "batch_id",
            "idempotency_key",
            name="uq_bulk_batch_item_idempotency",
        ),
        Index(
            "ix_bulk_batch_items_claim",
            "space_id",
            "status",
            "next_attempt_at",
            "lease_expires_at",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    batch_id: Mapped[str] = mapped_column(
        ForeignKey("bulk_batches.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    parent_item_id: Mapped[str | None] = mapped_column(
        ForeignKey("bulk_batch_items.id", ondelete="CASCADE"),
        nullable=True,
        index=True,
    )
    position: Mapped[int] = mapped_column(Integer, default=0, index=True)
    item_kind: Mapped[str] = mapped_column(String(48), nullable=False, index=True)
    source_kind: Mapped[str] = mapped_column(String(32), default="")
    source_id: Mapped[str] = mapped_column(String(64), default="", index=True)
    source_object: Mapped[str] = mapped_column(String(512), default="")
    filename: Mapped[str] = mapped_column(String(255), default="")
    file_path: Mapped[str] = mapped_column(Text, default="")
    staging_path: Mapped[str] = mapped_column(Text, default="")
    file_size: Mapped[int] = mapped_column(BigInteger, default=0)
    file_sha256: Mapped[str] = mapped_column(String(64), default="")
    target_dataset_id: Mapped[str | None] = mapped_column(String(32), index=True)
    target_table_id: Mapped[str | None] = mapped_column(String(32), index=True)
    target_graph_id: Mapped[str | None] = mapped_column(String(32), index=True)
    template_code: Mapped[str] = mapped_column(String(64), default="")
    rule_profile_id: Mapped[str] = mapped_column(String(64), default="")
    structured_profile_id: Mapped[str] = mapped_column(String(64), default="", index=True)
    structured_profile_version: Mapped[int] = mapped_column(Integer, default=0)
    schema_snapshot: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    table_type: Mapped[str] = mapped_column(String(32), default="")
    target_report_id: Mapped[str] = mapped_column(String(32), default="")
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="pending_upload", index=True)
    upload_complete: Mapped[bool] = mapped_column(default=False, index=True)
    approval_state: Mapped[str] = mapped_column(String(24), default="not_required", index=True)
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    max_retries: Mapped[int] = mapped_column(Integer, default=3)
    checkpoint: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    item_metadata: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    error_type: Mapped[str] = mapped_column(String(24), default="")
    error: Mapped[str] = mapped_column(Text, default="")
    claim_token: Mapped[str] = mapped_column(String(64), default="", index=True)
    worker_id: Mapped[str] = mapped_column(String(128), default="")
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        index=True,
    )
    heartbeat_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    next_attempt_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        index=True,
    )
    ingestion_run_id: Mapped[str | None] = mapped_column(String(32), index=True)
    extraction_run_id: Mapped[str | None] = mapped_column(String(32), index=True)
    export_task_id: Mapped[str | None] = mapped_column(String(32), index=True)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
        index=True,
    )

    batch: Mapped[BulkBatch] = relationship(back_populates="items")
    events: Mapped[list["BulkBatchEvent"]] = relationship(
        back_populates="item",
        cascade="all, delete-orphan",
    )


class BulkBatchEvent(Base):
    __tablename__ = "bulk_batch_events"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    batch_id: Mapped[str] = mapped_column(
        ForeignKey("bulk_batches.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    item_id: Mapped[str | None] = mapped_column(
        ForeignKey("bulk_batch_items.id", ondelete="CASCADE"),
        nullable=True,
        index=True,
    )
    event_type: Mapped[str] = mapped_column(String(48), nullable=False, index=True)
    from_status: Mapped[str] = mapped_column(String(24), default="")
    to_status: Mapped[str] = mapped_column(String(24), default="")
    worker_id: Mapped[str] = mapped_column(String(128), default="")
    message: Mapped[str] = mapped_column(Text, default="")
    details: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )

    batch: Mapped[BulkBatch] = relationship(back_populates="events")
    item: Mapped[BulkBatchItem | None] = relationship(back_populates="events")


class DatasetExportTask(Base):
    __tablename__ = "dataset_export_tasks"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    dataset_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    table_ids: Mapped[list[str]] = mapped_column(JSON, default=list)
    export_format: Mapped[str] = mapped_column(String(24), default="zip")
    profile: Mapped[str] = mapped_column(String(32), default="legacy")
    business_field_count: Mapped[int] = mapped_column(Integer, default=0)
    includes_metadata: Mapped[bool] = mapped_column(default=True)
    provenance_fields: Mapped[list[str]] = mapped_column(JSON, default=list)
    exported_files: Mapped[list[str]] = mapped_column(JSON, default=list)
    status: Mapped[str] = mapped_column(String(24), default="queued", index=True)
    progress: Mapped[int] = mapped_column(Integer, default=0)
    total_records: Mapped[int] = mapped_column(Integer, default=0)
    exported_records: Mapped[int] = mapped_column(Integer, default=0)
    include_history: Mapped[bool] = mapped_column(default=False)
    include_raw: Mapped[bool] = mapped_column(default=False)
    filters: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    file_name: Mapped[str] = mapped_column(String(255), default="")
    file_path: Mapped[str] = mapped_column(Text, default="")
    file_size: Mapped[int] = mapped_column(BigInteger, default=0)
    error_message: Mapped[str] = mapped_column(Text, default="")
    cancel_requested: Mapped[bool] = mapped_column(default=False)
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    created_by: Mapped[str] = mapped_column(String(128), default="")
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        index=True,
    )
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    expires_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)


# Register report graph tables before deriving control/space table sets.
from .report_graph import models as _report_graph_models  # noqa: E402,F401


CONTROL_TABLE_NAMES = frozenset(
    {
        "data_spaces",
        "instance_mount_sources",
        "instance_mounts",
        "mcp_tool_definitions",
        "pipeline_templates",
        "skill_definitions",
    }
)


def refresh_space_table_sets() -> None:
    """Recompute space tables after optional model modules finish loading."""

    global SPACE_TABLE_NAMES, CONTROL_TABLES, SPACE_TABLES
    SPACE_TABLE_NAMES = frozenset(Base.metadata.tables) - CONTROL_TABLE_NAMES
    CONTROL_TABLES = tuple(
        table
        for table in Base.metadata.sorted_tables
        if table.name in CONTROL_TABLE_NAMES
    )
    SPACE_TABLES = tuple(
        table
        for table in Base.metadata.sorted_tables
        if table.name not in CONTROL_TABLE_NAMES
    )


refresh_space_table_sets()
