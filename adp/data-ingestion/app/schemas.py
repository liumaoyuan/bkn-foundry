from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .config import TEXT_PREVIEW_MAX_CHARS


def _bounded_preview(value: Any) -> str:
    return str(value or "")[:TEXT_PREVIEW_MAX_CHARS]


class ORMModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)


class ControlDatabaseBootstrapRequest(BaseModel):
    database_url: str = Field(min_length=1, max_length=4000)
    create_database: bool = True
    bootstrap_database_url: str = Field(default="", max_length=4000)


class ControlDatabaseStatusOut(BaseModel):
    configured: bool
    initialized: bool
    source: str
    database_label: str = ""
    error: str = ""
    bootstrap_enabled: bool = True


class ControlDatabaseTestOut(BaseModel):
    connected: bool
    database_exists: bool
    database_name: str
    database_label: str


class DataSpaceCreate(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    slug: str = Field(
        min_length=1,
        max_length=64,
        pattern=r"^[a-z0-9][a-z0-9-]*$",
    )
    database_url: str = Field(min_length=1, max_length=4000)


class DataSpaceConnectionTest(BaseModel):
    database_url: str = Field(min_length=1, max_length=4000)


class DataSpaceOut(ORMModel):
    id: str
    name: str
    slug: str
    database_label: str
    is_default: bool
    status: str
    last_error: str
    created_at: datetime


class DataSourceCreate(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    source_type: str = "upload"
    config: dict[str, Any] = Field(default_factory=dict)


class DataSourceUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=120)
    source_type: str | None = None
    config: dict[str, Any] | None = None


class DatabaseCatalogRequest(BaseModel):
    source_id: str | None = None
    source_type: str = "mysql"
    config: dict[str, Any] = Field(default_factory=dict)
    table_name: str = ""


class DataSourceOut(ORMModel):
    id: str
    name: str
    source_type: str
    config: dict[str, Any]
    status: str
    last_checked_at: datetime | None
    created_at: datetime


class McpToolCreate(BaseModel):
    name: str = Field(
        min_length=2,
        max_length=80,
        pattern=r"^[a-zA-Z][a-zA-Z0-9_-]*$",
    )
    display_name: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=4000)
    read_only: bool = True
    requires_approval: bool = True
    tool_type: str = Field(default="http", pattern=r"^http$")
    config: dict[str, Any]
    enabled: bool = True


class McpToolUpdate(BaseModel):
    display_name: str | None = Field(default=None, min_length=1, max_length=120)
    description: str | None = Field(default=None, max_length=4000)
    read_only: bool | None = None
    requires_approval: bool | None = None
    config: dict[str, Any] | None = None
    enabled: bool | None = None


class McpToolExecuteRequest(BaseModel):
    arguments: dict[str, Any] = Field(default_factory=dict)


class SkillCreate(BaseModel):
    name: str = Field(
        min_length=2,
        max_length=80,
        pattern=r"^[a-zA-Z][a-zA-Z0-9_-]*$",
    )
    display_name: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=4000)
    content: str = Field(min_length=1, max_length=100000)
    enabled: bool = True


class SkillUpdate(BaseModel):
    display_name: str | None = Field(default=None, min_length=1, max_length=120)
    description: str | None = Field(default=None, max_length=4000)
    content: str | None = Field(default=None, min_length=1, max_length=100000)
    enabled: bool | None = None


class DatasetTableOut(ORMModel):
    id: str
    dataset_id: str
    display_name: str
    slug: str
    is_default: bool
    table_type: str
    schema_signature: str
    field_schema: list[dict[str, Any]]
    physical_table: str
    storage_mode: str
    partition_mode: str
    upsert_keys: list[str]
    record_count: int
    current_run_id: str
    current_version_number: int
    table_revision: int
    lifecycle_status: str = "active"
    deleted_at: datetime | None = None
    source_metadata: dict[str, Any] | None = None
    quality_status: str
    publication_status: str
    legacy_dataset_id: str | None = None
    created_at: datetime
    updated_at: datetime


class DatasetTableCreate(BaseModel):
    display_name: str = Field(min_length=1, max_length=160)
    table_type: str = Field(default="tabular", max_length=24)
    field_schema: list[dict[str, Any]] = Field(default_factory=list, max_length=2000)
    upsert_keys: list[str] = Field(default_factory=list, max_length=100)
    source_metadata: dict[str, Any] = Field(default_factory=dict)


class DatasetTableUpdate(BaseModel):
    display_name: str | None = Field(default=None, min_length=1, max_length=160)
    upsert_keys: list[str] | None = Field(default=None, max_length=100)
    source_metadata: dict[str, Any] | None = None


class DatasetTableMatchPreviewRequest(BaseModel):
    filename: str = Field(default="", max_length=255)
    template_code: str = Field(default="", max_length=64)
    source_object: str = Field(default="", max_length=500)
    source_id: str | None = None
    sheet_name: str = Field(default="", max_length=160)
    explicit_table_id: str = Field(default="", max_length=32)
    inspection: dict[str, Any] = Field(default_factory=dict)


class DatasetExportCreate(BaseModel):
    table_ids: list[str] = Field(default_factory=list, max_length=500)
    export_format: str = Field(
        default="zip",
        pattern=r"^(csv|xlsx|json|jsonl|zip)$",
    )
    include_history: bool = False
    include_raw: bool = False
    profile: str = Field(
        default="legacy",
        pattern=r"^(legacy|clean|clean_with_provenance|archive)$",
    )
    provenance_fields: list[str] = Field(default_factory=list, max_length=100)
    filters: dict[str, Any] = Field(default_factory=dict)


class VersionRestoreRequest(BaseModel):
    expected_current_run_id: str = ""
    reason: str = Field(default="", max_length=1000)
    confirm: bool = False


class DatasetRecordUpdateItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    record_id: str = ""
    stable_record_id: str = ""
    payload: dict[str, Any] = Field(default_factory=dict)
    replace_payload: bool | None = None
    asset_path: str | None = None


class DatasetRecordBatchUpdateRequest(BaseModel):
    updates: list[DatasetRecordUpdateItem] = Field(min_length=1, max_length=10_000)
    expected_current_run_id: str = ""
    reason: str = Field(default="", max_length=1000)
    confirm: bool = True
    replace_payload: bool = False
    replace_editable_payload: bool = False
    action: str = Field(default="edit", pattern=r"^(edit|replace)$")
    field_schema: list[dict[str, Any]] | None = None
    field_mappings: dict[str, str] = Field(default_factory=dict)


class DatasetRecordBatchDeleteRequest(BaseModel):
    record_ids: list[str] = Field(min_length=1, max_length=10_000)
    expected_current_run_id: str = ""
    reason: str = Field(default="", max_length=1000)
    confirm: bool = True
    permanent: bool = False


class DatasetTableDeleteRequest(BaseModel):
    expected_current_run_id: str = ""
    reason: str = Field(min_length=1, max_length=1000)
    confirm: bool = True
    permanent: bool = False


class DatasetDeleteRequest(BaseModel):
    reason: str = Field(min_length=1, max_length=1000)
    confirm: bool = True
    permanent: bool = False


class DatasetRestoreRequest(BaseModel):
    reason: str = Field(min_length=1, max_length=1000)
    confirm: bool = True


class DatasetOut(ORMModel):
    id: str
    name: str
    name_normalized: str | None = None
    slug: str
    description: str
    data_type: str
    target_table: str
    storage_mode: str
    upsert_keys: list[str]
    source_metadata: dict[str, Any] | None = None
    physical_table: str
    partition_mode: str
    record_count: int
    current_run_id: str = ""
    current_version_number: int = 0
    lifecycle_status: str = "active"
    table_count: int = 0
    default_table_id: str = ""
    tables: list[DatasetTableOut] = Field(default_factory=list)
    publication_status: str = "not_published"
    last_ingested_at: datetime | None = None
    created_at: datetime

    @field_validator("tables", mode="before")
    @classmethod
    def _sort_tables(cls, value: Any) -> list[Any]:
        if not value:
            return []

        def sort_key(item: Any) -> tuple[str, str]:
            created_at = (
                item.get("created_at")
                if isinstance(item, dict)
                else getattr(item, "created_at", None)
            )
            if isinstance(created_at, datetime):
                created_text = created_at.isoformat()
            else:
                created_text = str(created_at or "")
            item_id = (
                item.get("id")
                if isinstance(item, dict)
                else getattr(item, "id", "")
            )
            return created_text, str(item_id or "")

        return sorted(value, key=sort_key)


class DatasetPageOut(BaseModel):
    items: list[DatasetOut]
    total: int
    page: int
    page_size: int


class DatasetUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=120)
    description: str | None = Field(default=None, max_length=4000)
    data_type: str | None = None
    upsert_keys: list[str] | None = None


class DatasetResolveOut(BaseModel):
    status: str
    match: str = ""
    reason: str = ""
    dataset: DatasetOut | None = None
    candidates: list[DatasetOut] = Field(default_factory=list)


class DatasetNameValidationOut(BaseModel):
    name: str
    normalized_name: str
    valid: bool
    available: bool
    conflict_dataset_id: str | None = None
    conflict_dataset_name: str = ""


class SourceRouteMatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    file_type: str | None = None
    source_kind: str | None = None
    filename_pattern: str | None = None
    table_name: str | None = None


class SourceRouteSpec(BaseModel):
    match: SourceRouteMatch
    target_dataset_id: str = ""
    target_dataset_ref: str = ""
    target_table_id: str = ""
    matching_strategy: str = Field(
        default="schema_match",
        pattern=r"^(fixed|schema_match)$",
    )
    template_code: str = "auto"
    structured_profile_id: str = Field(default="", max_length=64)
    structured_profile_version: int = Field(default=0, ge=0)
    enabled: bool = True


class SourceRoutePlanRequest(BaseModel):
    source_id: str
    routes: list[SourceRouteSpec] = Field(min_length=1)


class SourceRoutePlanOut(BaseModel):
    source_id: str
    routes: list[dict[str, Any]]
    warnings: list[str] = Field(default_factory=list)


class SourceRouteBatchCreate(SourceRoutePlanRequest):
    pass


class DatasetCreateSpec(BaseModel):
    model_config = ConfigDict(extra="allow")

    name: str = Field(default="", max_length=120)
    description: str = Field(default="", max_length=4000)
    data_type: str = Field(default="mixed", max_length=32)
    upsert_keys: list[str] = Field(default_factory=list, max_length=100)
    storage_mode: str = "dedicated"
    allow_mixed_data_types: bool = True


class BatchGroupSpec(BaseModel):
    data_type_group: str = Field(
        pattern=r"^(tabular_group|document_group|media_group)$"
    )
    template_code: str = Field(min_length=1, max_length=64)
    structured_profile_id: str = Field(default="", max_length=64)
    structured_profile_version: int = Field(default=0, ge=0)
    structured_profile: dict[str, Any] | None = None
    attachment_ids: list[str] = Field(min_length=1, max_length=500)
    dataset_ref: str = ""
    target_dataset_id: str = ""
    target_dataset_name: str = ""
    target_table_id: str = ""
    dataset_action: str = Field(
        default="use_existing",
        pattern=r"^(use_existing|create_dataset|derive_excel_sheet_datasets|skip)$",
    )
    dataset_create_spec: DatasetCreateSpec = Field(
        default_factory=DatasetCreateSpec
    )


class AgentBatchPlanCreate(BaseModel):
    data_space_id: str = ""
    attachment_ids: list[str] = Field(min_length=1, max_length=500)
    groups: list[BatchGroupSpec] = Field(min_length=1, max_length=50)


class BatchGroupPatch(BaseModel):
    group_id: str
    dataset_ref: str = ""
    target_dataset_id: str = ""
    target_dataset_name: str = ""
    target_table_id: str = ""
    dataset_action: str | None = Field(
        default=None,
        pattern=r"^(use_existing|create_dataset|derive_excel_sheet_datasets|skip)$",
    )
    dataset_create_spec: DatasetCreateSpec | None = None


class AgentBatchPlanUpdate(BaseModel):
    groups: list[BatchGroupPatch] = Field(min_length=1, max_length=50)


class AgentBatchRetryRequest(BaseModel):
    item_ids: list[str] = Field(default_factory=list, max_length=500)


class BulkBatchCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: str = Field(min_length=1, max_length=48)
    source_type: str = Field(default="", max_length=32)
    source_id: str = Field(default="", max_length=64)
    target_type: str = Field(default="", max_length=32)
    target_id: str = Field(default="", max_length=64)
    config: dict[str, Any] = Field(default_factory=dict)
    summary: dict[str, Any] = Field(default_factory=dict)


class BulkBatchManifestItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: str = Field(min_length=1, max_length=48)
    idempotency_key: str = Field(min_length=1, max_length=128)
    parent_item_id: str | None = Field(default=None, max_length=32)
    position: int = 0
    source_kind: str = Field(default="", max_length=32)
    source_id: str = Field(default="", max_length=64)
    source_object: str = Field(default="", max_length=512)
    filename: str = Field(default="", max_length=255)
    file_path: str = ""
    staging_path: str = ""
    file_size: int = Field(default=0, ge=0)
    file_sha256: str = Field(default="", max_length=64)
    target_dataset_id: str | None = Field(default=None, max_length=32)
    target_table_id: str | None = Field(default=None, max_length=32)
    target_graph_id: str | None = Field(default=None, max_length=32)
    template_code: str = Field(default="", max_length=64)
    rule_profile_id: str = Field(default="", max_length=64)
    structured_profile_id: str = Field(default="", max_length=64)
    structured_profile_version: int = Field(default=0, ge=0)
    schema_snapshot: dict[str, Any] = Field(default_factory=dict)
    table_type: str = Field(default="", max_length=32)
    target_report_id: str = Field(default="", max_length=32)
    status: str = Field(default="queued", max_length=24)
    upload_complete: bool = True
    approval_state: str = Field(default="not_required", max_length=24)
    max_retries: int = Field(default=3, ge=0, le=100)
    checkpoint: dict[str, Any] = Field(default_factory=dict)
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("schema_snapshot", mode="before")
    @classmethod
    def _normalize_schema_snapshot(cls, value: Any) -> Any:
        return value if isinstance(value, dict) else {}


class BulkBatchManifestAppend(BaseModel):
    items: list[BulkBatchManifestItem] = Field(min_length=1, max_length=10000)


class BulkBatchRetryRequest(BaseModel):
    item_ids: list[str] = Field(default_factory=list, max_length=10000)


class TemplateOut(ORMModel):
    id: str
    code: str
    name: str
    description: str
    supported_types: list[str]
    target_dataset_types: list[str]
    steps: list[dict[str, Any]]
    enabled: bool


class StageOut(ORMModel):
    id: str
    sequence: int
    stage_key: str
    name: str
    status: str
    input_count: int
    output_count: int
    changed_count: int = 0
    warning_count: int = 0
    rejected_count: int = 0
    duration_ms: int
    rule_version: str = ""
    summary: dict[str, Any]
    logs: list[str]
    error_message: str = ""
    started_at: datetime | None
    finished_at: datetime | None

    @field_validator(
        "rule_version",
        "error_message",
        mode="before",
    )
    @classmethod
    def _normalize_legacy_blank_strings(cls, value: Any) -> Any:
        return "" if value is None else value

    @field_validator("summary", mode="before")
    @classmethod
    def _normalize_legacy_summary(cls, value: Any) -> Any:
        return {} if value is None else value

    @field_validator("logs", mode="before")
    @classmethod
    def _normalize_legacy_logs(cls, value: Any) -> Any:
        return [] if value is None else value


class DataAssetOut(ORMModel):
    id: str
    original_name: str
    stored_path: str
    media_type: str
    size: int
    sha256: str
    kind: str
    thumbnail_path: str | None = None
    preview_path: str | None = None
    asset_metadata: dict[str, Any] | None = None
    created_at: datetime


class RunOut(ORMModel):
    id: str
    dataset_id: str
    table_id: str | None = None
    table_name: str = ""
    batch_id: str | None = None
    source_id: str | None
    template_code: str
    structured_profile_id: str = ""
    structured_profile_version: int = 0
    schema_snapshot: dict[str, Any] = Field(default_factory=dict)
    status: str
    original_name: str
    file_type: str
    media_type: str
    source_object: str
    source_context: dict[str, Any] | None
    file_size: int
    fingerprint: str
    pipeline_signature: str = ""
    resource_key: str = ""
    member_key: str = ""
    version_number: int = 0
    dataset_version_number: int = 0
    is_current: bool = False
    activated_at: datetime | None = None
    fetched_count: int
    inserted_count: int
    updated_count: int
    duplicate_count: int
    deleted_count: int = 0
    error_count: int
    operation_type: str = "ingest"
    change_reason: str = ""
    extraction_status: str = ""
    quality_metadata: dict[str, Any] | None = None
    incremental_cursor_before: str
    incremental_cursor_after: str
    raw_snapshot_path: str = ""
    raw_snapshot_sha256: str = ""
    raw_row_count: int = 0
    raw_snapshot_status: str = ""
    restored_from_run_id: str = ""
    restore_mode: str = ""
    cancel_requested: bool = False
    error_message: str
    started_at: datetime | None
    finished_at: datetime | None
    created_at: datetime
    stages: list[StageOut]
    assets: list[DataAssetOut]

    @field_validator(
        "table_name",
        "structured_profile_id",
        "file_type",
        "media_type",
        "source_object",
        "pipeline_signature",
        "resource_key",
        "member_key",
        "change_reason",
        "extraction_status",
        "incremental_cursor_before",
        "incremental_cursor_after",
        "raw_snapshot_path",
        "raw_snapshot_sha256",
        "raw_snapshot_status",
        "restored_from_run_id",
        "restore_mode",
        "error_message",
        mode="before",
    )
    @classmethod
    def _normalize_legacy_blank_strings(cls, value: Any) -> Any:
        return "" if value is None else value

    @field_validator("schema_snapshot", mode="before")
    @classmethod
    def _normalize_legacy_schema_snapshot(cls, value: Any) -> Any:
        return value if isinstance(value, dict) else {}

    @field_validator("operation_type", mode="before")
    @classmethod
    def _normalize_legacy_operation_type(cls, value: Any) -> Any:
        return "ingest" if value is None or not str(value).strip() else value


class RunListItem(ORMModel):
    id: str
    dataset_id: str
    table_id: str | None = None
    table_name: str = ""
    batch_id: str | None = None
    source_id: str | None
    template_code: str
    structured_profile_id: str = ""
    structured_profile_version: int = 0
    schema_snapshot: dict[str, Any] = Field(default_factory=dict)
    status: str
    original_name: str
    file_type: str
    source_object: str
    source_context: dict[str, Any] | None
    file_size: int
    pipeline_signature: str = ""
    resource_key: str = ""
    member_key: str = ""
    version_number: int = 0
    is_current: bool = False
    activated_at: datetime | None = None
    fetched_count: int
    inserted_count: int
    updated_count: int
    duplicate_count: int
    error_count: int
    extraction_status: str = ""
    quality_metadata: dict[str, Any] | None = None
    incremental_cursor_before: str
    incremental_cursor_after: str
    raw_snapshot_path: str = ""
    raw_snapshot_status: str = ""
    restored_from_run_id: str = ""
    restore_mode: str = ""
    error_message: str
    started_at: datetime | None
    finished_at: datetime | None
    created_at: datetime

    @field_validator(
        "table_name",
        "structured_profile_id",
        "file_type",
        "source_object",
        "pipeline_signature",
        "resource_key",
        "member_key",
        "extraction_status",
        "incremental_cursor_before",
        "incremental_cursor_after",
        "raw_snapshot_path",
        "raw_snapshot_status",
        "restored_from_run_id",
        "restore_mode",
        "error_message",
        mode="before",
    )
    @classmethod
    def _normalize_legacy_blank_strings(cls, value: Any) -> Any:
        return "" if value is None else value

    @field_validator("schema_snapshot", mode="before")
    @classmethod
    def _normalize_legacy_schema_snapshot(cls, value: Any) -> Any:
        return value if isinstance(value, dict) else {}


class DatasetRecordOut(ORMModel):
    id: str
    dataset_id: str
    table_id: str | None = None
    run_id: str
    record_key: str
    data_type: str
    payload: dict[str, Any]
    asset_path: str
    source_id: str | None
    source_object: str
    source_locator: dict[str, Any] | None
    raw_locator: dict[str, Any] | None = None
    is_deleted: bool = False
    stable_record_id: str
    created_at: datetime
    updated_at: datetime | None = None


class DatasetFieldSchema(BaseModel):
    name: str
    data_type: str
    nullable: bool
    present_count: int
    completeness: float
    sample_values: list[Any]
    primary_key: bool


class DatasetSchemaOut(BaseModel):
    schema_version: str
    sampled_records: int
    total_records: int
    primary_key_fields: list[str]
    stable_key_strategy: str
    fields: list[DatasetFieldSchema]


class DatasetRecordChangesOut(BaseModel):
    items: list[DatasetRecordOut]
    next_cursor: str | None
    has_more: bool


class InstanceMountCreate(BaseModel):
    source_space_id: str = Field(min_length=1, max_length=64)
    source_space_name: str = Field(default="", max_length=120)
    dataset_id: str = Field(min_length=1, max_length=32)
    dataset_name: str = Field(default="", max_length=120)
    table_id: str = Field(default="", max_length=32)
    table_name: str = Field(default="", max_length=160)
    record_id: str = Field(min_length=1, max_length=32)
    stable_record_id: str = Field(min_length=1, max_length=96)
    content_fingerprint: str = Field(default="", max_length=96)
    run_id: str = Field(default="", max_length=32)
    source_kind: str = Field(default="record", max_length=32)
    source_title: str = Field(default="", max_length=255)
    source_object: str = Field(default="", max_length=255)
    asset_path: str = ""
    media_type: str = Field(default="", max_length=120)
    file_size: int = Field(default=0, ge=0)
    content_preview: str = ""
    source_locator: dict[str, Any] = Field(default_factory=dict)

    target_kn_id: str = Field(min_length=1, max_length=64)
    target_kn_name: str = Field(default="", max_length=120)
    target_object_type_id: str = Field(min_length=1, max_length=64)
    target_object_type_name: str = Field(default="", max_length=120)
    target_scope: str = Field(default="instance", pattern=r"^(object_type|instance)$")
    target_instance_key: dict[str, Any] = Field(default_factory=dict)
    target_instance_display: str = Field(default="", max_length=255)

    mount_kind: str = Field(
        default="evidence",
        pattern=r"^(evidence|supporting_data|source_attachment|reference)$",
    )
    origin: str = Field(default="manual", pattern=r"^(manual|auto|ai)$")
    sync_media_evidence: bool = True
    confidence: float = Field(default=1.0, ge=0, le=1)
    reason: str = ""

    @field_validator("content_preview", mode="before")
    @classmethod
    def bound_content_preview(cls, value: Any) -> str:
        return _bounded_preview(value)


class InstanceMountSourceOut(ORMModel):
    id: str
    source_space_id: str
    source_space_name: str
    dataset_id: str
    dataset_name: str
    table_id: str = ""
    table_name: str = ""
    record_id: str
    stable_record_id: str
    content_fingerprint: str
    run_id: str
    source_kind: str
    source_title: str
    source_object: str
    asset_path: str
    media_type: str
    file_size: int
    content_preview: str
    source_locator: dict[str, Any]
    status: str
    created_at: datetime
    last_seen_at: datetime

    @field_validator("content_preview", mode="before")
    @classmethod
    def bound_content_preview(cls, value: Any) -> str:
        return _bounded_preview(value)


class InstanceMountOut(ORMModel):
    id: str
    source_space_id: str
    source_space_name: str
    dataset_id: str
    dataset_name: str
    table_id: str = ""
    table_name: str = ""
    record_id: str
    stable_record_id: str
    content_fingerprint: str
    run_id: str
    source_kind: str
    source_title: str
    source_object: str
    asset_path: str
    media_type: str
    file_size: int
    content_preview: str
    target_kn_id: str
    target_kn_name: str
    target_object_type_id: str
    target_object_type_name: str
    target_scope: str
    target_instance_key: dict[str, Any]
    target_instance_uk: str
    target_instance_display: str
    mount_kind: str
    origin: str
    status: str
    confidence: float
    reason: str
    media_instance_id: str
    media_object_type_id: str
    media_relation_type_id: str
    media_sync_status: str
    media_sync_error: str
    media_synced_at: datetime | None
    created_by: str
    verified_by: str
    created_at: datetime
    updated_at: datetime
    source_count: int
    sources: list[InstanceMountSourceOut]

    @field_validator("content_preview", mode="before")
    @classmethod
    def bound_content_preview(cls, value: Any) -> str:
        return _bounded_preview(value)


class InstanceMountPageOut(BaseModel):
    items: list[InstanceMountOut]
    total: int
    page: int
    page_size: int


class InstanceMountBatchCreate(BaseModel):
    mounts: list[InstanceMountCreate] = Field(min_length=1, max_length=200)


class InstanceMountBatchItemOut(BaseModel):
    index: int
    mount: InstanceMountOut | None = None
    error: str = ""


class InstanceMountBatchOut(BaseModel):
    items: list[InstanceMountBatchItemOut]
    succeeded: int
    failed: int


class InstanceMountReconcileRequest(BaseModel):
    mount_ids: list[str] = Field(min_length=1, max_length=500)


class InstanceMountReconcileIssue(BaseModel):
    mount_id: str
    status: str
    message: str


class InstanceMountReconcileOut(BaseModel):
    checked: int
    active: int
    stale: int
    orphaned: int
    missing_asset: int
    skipped: int
    issues: list[InstanceMountReconcileIssue] = Field(default_factory=list)


class InstanceDeleteRequest(BaseModel):
    target_kn_id: str = Field(min_length=1, max_length=64)
    target_object_type_id: str = Field(min_length=1, max_length=64)
    resource_id: str = Field(min_length=1, max_length=96)
    instance_ids: list[str] = Field(min_length=1, max_length=200)
    target_instance_keys: list[dict[str, Any]] = Field(min_length=1, max_length=200)


class InstanceCleanupRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    target_kn_id: str = Field(min_length=1, max_length=64)
    target_object_type_id: str = Field(min_length=1, max_length=64)
    target_instance_key: dict[str, Any] = Field(min_length=1)
    deleted_at_ms: int = Field(gt=0, le=253402300799999)


class InstanceDeleteOut(BaseModel):
    deleted: int
    mounts_removed: int
    media_cleanup_errors: list[str] = Field(default_factory=list)


class SheetPreview(BaseModel):
    name: str
    index: int
    state: str
    is_active: bool
    columns: list[str]
    rows: list[dict[str, Any]]
    metadata: dict[str, Any]
    warnings: list[str]
    header_mode: str = "auto"
    header_row: int | None = None
    data_start_row: int | None = None
    sheet_title: str = ""
    preamble_text: list[str] = Field(default_factory=list)
    header_candidates: list[dict[str, Any]] = Field(default_factory=list)
    recommended_header_row: int | None = None
    header_confidence: float = 0
    requires_header_confirmation: bool = False
    parse_plan: dict[str, Any] = Field(default_factory=dict)


class InspectionOut(BaseModel):
    filename: str
    file_type: str
    media_type: str
    size: int
    recommended_pipeline: str
    preview_type: str
    columns: list[str]
    rows: list[dict[str, Any]]
    metadata: dict[str, Any]
    warnings: list[str]
    sheets: list[SheetPreview] = Field(default_factory=list)
    header_mode: str = "auto"
    header_row: int | None = None
    data_start_row: int | None = None
    sheet_title: str = ""
    preamble_text: list[str] = Field(default_factory=list)
    header_candidates: list[dict[str, Any]] = Field(default_factory=list)
    recommended_header_row: int | None = None
    header_confidence: float = 0
    requires_header_confirmation: bool = False
    parse_plan: dict[str, Any] = Field(default_factory=dict)


class AgentSessionCreate(BaseModel):
    title: str = "新会话"
    agent_key: str = Field(
        default="marine-data-ingestion-agent",
        pattern=r"^(marine-data-ingestion-agent|marine-message-graph-agent)$",
    )


class AgentMessageOut(ORMModel):
    id: str
    role: str
    content: str
    attachments: list[dict[str, Any]]
    tool_calls: list[dict[str, Any]]
    tool_call_id: str
    name: str
    created_at: datetime


class AgentApprovalOut(ORMModel):
    id: str
    session_id: str
    message_id: str
    tool_call_id: str
    tool_name: str
    arguments: dict[str, Any]
    status: str
    reason: str
    result: dict[str, Any]
    created_at: datetime
    resolved_at: datetime | None


class AgentMemoryOut(ORMModel):
    id: str
    memory_key: str
    value: str
    created_at: datetime
    updated_at: datetime


class AgentSessionOut(ORMModel):
    id: str
    agent_key: str
    agent_type: str
    tool_profile: str
    approval_profile: str
    title: str
    status: str
    created_at: datetime
    updated_at: datetime


class AgentSessionDetail(AgentSessionOut):
    messages: list[AgentMessageOut]
    approvals: list[AgentApprovalOut]
    memories: list[AgentMemoryOut]


class AgentTurnRequest(BaseModel):
    content: str = Field(min_length=1, max_length=50000)


class AgentApprovalRequest(BaseModel):
    reason: str = ""


class AgentApprovalBatchRequest(BaseModel):
    approval_ids: list[str] = Field(min_length=1, max_length=50)
    reason: str = ""


class AgentMemoryCreate(BaseModel):
    key: str = Field(min_length=1, max_length=160)
    value: str = Field(min_length=1, max_length=10000)


class AutoScanJobCreate(BaseModel):
    name: str = Field(min_length=1, max_length=160)
    source_id: str
    dataset_id: str | None = None
    target_table_id: str | None = None
    routing_mode: str = Field(default="single", pattern=r"^(single|routes)$")
    template_code: str = "auto"
    structured_profile_id: str = Field(default="", max_length=64)
    structured_profile_version: int = Field(default=0, ge=0)
    scan_type: str
    path: str = ""
    recursive: bool = False
    file_pattern: str = "*"
    interval_seconds: int = Field(default=300, ge=30)
    schedule_type: str = "interval"
    schedule_time: str = "02:00"
    weekdays: list[int] = Field(default_factory=list)
    cron_expression: str = ""
    timezone: str = "Asia/Shanghai"
    enabled: bool = True


class AutoScanJobUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=160)
    dataset_id: str | None = None
    target_table_id: str | None = None
    routing_mode: str | None = Field(
        default=None,
        pattern=r"^(single|routes)$",
    )
    template_code: str | None = None
    structured_profile_id: str | None = Field(default=None, max_length=64)
    structured_profile_version: int | None = Field(default=None, ge=0)
    path: str | None = None
    recursive: bool | None = None
    file_pattern: str | None = None
    interval_seconds: int | None = Field(default=None, ge=30)
    schedule_type: str | None = None
    schedule_time: str | None = None
    weekdays: list[int] | None = None
    cron_expression: str | None = None
    timezone: str | None = None
    enabled: bool | None = None


class AutoScanConcurrencyUpdate(BaseModel):
    max_concurrency: int = Field(ge=1, le=32)


class AutoScanRetryRequest(BaseModel):
    parse_plan: dict[str, Any] | None = None
    sheet_plans: dict[str, dict[str, Any]] | list[dict[str, Any]] | None = None
