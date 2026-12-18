-- Copyright openbkn.ai
--
-- Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.
--
-- Table-level dataset model migration. The runtime migration in
-- app/database.py performs the same idempotent changes and backfills.

CREATE TABLE IF NOT EXISTS dataset_tables (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    dataset_id VARCHAR(32) NOT NULL,
    display_name VARCHAR(160) NOT NULL,
    slug VARCHAR(160) NOT NULL,
    is_default BOOLEAN NOT NULL DEFAULT FALSE,
    table_type VARCHAR(24) NOT NULL DEFAULT 'tabular',
    schema_signature VARCHAR(96) NOT NULL DEFAULT '',
    field_schema JSON NULL,
    physical_table VARCHAR(80) NOT NULL,
    storage_mode VARCHAR(24) NOT NULL DEFAULT 'dedicated',
    partition_mode VARCHAR(24) NOT NULL DEFAULT '',
    upsert_keys JSON NULL,
    record_count INTEGER NOT NULL DEFAULT 0,
    current_run_id VARCHAR(32) NOT NULL DEFAULT '',
    current_version_number INTEGER NOT NULL DEFAULT 0,
    table_revision INTEGER NOT NULL DEFAULT 0,
    source_metadata JSON NULL,
    quality_status VARCHAR(24) NOT NULL DEFAULT 'not_checked',
    publication_status VARCHAR(24) NOT NULL DEFAULT 'not_published',
    legacy_dataset_id VARCHAR(32) NULL,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    UNIQUE KEY ux_dataset_tables_physical (physical_table),
    UNIQUE KEY uq_dataset_table_dataset_slug (dataset_id, slug),
    UNIQUE KEY uq_dataset_table_dataset_name (dataset_id, display_name),
    UNIQUE KEY ux_dataset_tables_legacy_dataset (legacy_dataset_id),
    KEY ix_dataset_tables_dataset_id (dataset_id),
    KEY ix_dataset_tables_schema_signature (schema_signature),
    CONSTRAINT fk_dataset_tables_dataset
        FOREIGN KEY (dataset_id) REFERENCES datasets (id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS ingestion_batches (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    dataset_id VARCHAR(32) NOT NULL,
    original_name VARCHAR(255) NOT NULL,
    file_sha256 VARCHAR(64) NOT NULL DEFAULT '',
    file_size BIGINT NOT NULL DEFAULT 0,
    source VARCHAR(32) NOT NULL DEFAULT 'upload',
    resource_key VARCHAR(160) NOT NULL DEFAULT '',
    member_key VARCHAR(160) NOT NULL DEFAULT '',
    raw_snapshot_path TEXT NOT NULL,
    raw_snapshot_sha256 VARCHAR(64) NOT NULL DEFAULT '',
    raw_snapshot_format VARCHAR(32) NOT NULL DEFAULT '',
    raw_snapshot_truncated BOOLEAN NOT NULL DEFAULT FALSE,
    status VARCHAR(24) NOT NULL DEFAULT 'queued',
    created_at DATETIME NOT NULL,
    completed_at DATETIME NULL,
    KEY ix_ingestion_batches_dataset_id (dataset_id),
    KEY ix_ingestion_batches_file_sha256 (file_sha256),
    KEY ix_ingestion_batches_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS dataset_table_publications (
    table_id VARCHAR(32) NOT NULL PRIMARY KEY,
    dataset_id VARCHAR(32) NOT NULL,
    catalog_id VARCHAR(64) NOT NULL DEFAULT '',
    resource_id VARCHAR(160) NOT NULL DEFAULT '',
    status VARCHAR(24) NOT NULL DEFAULT 'not_published',
    discovery_started BOOLEAN NOT NULL DEFAULT FALSE,
    last_error TEXT NOT NULL,
    last_published_at DATETIME NULL,
    updated_at DATETIME NOT NULL,
    KEY ix_dataset_table_publications_dataset (dataset_id),
    KEY ix_dataset_table_publications_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS dataset_record_revisions (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    dataset_id VARCHAR(32) NOT NULL,
    table_id VARCHAR(32) NOT NULL,
    record_id VARCHAR(32) NOT NULL,
    run_id VARCHAR(32) NOT NULL,
    revision_number INTEGER NOT NULL DEFAULT 1,
    change_type VARCHAR(24) NOT NULL DEFAULT 'updated',
    before_fingerprint VARCHAR(96) NOT NULL DEFAULT '',
    after_fingerprint VARCHAR(96) NOT NULL DEFAULT '',
    before_payload JSON NULL,
    after_payload JSON NULL,
    before_source_locator JSON NULL,
    after_source_locator JSON NULL,
    created_at DATETIME NOT NULL,
    UNIQUE KEY uq_record_revision_record_run (record_id, run_id),
    KEY ix_dataset_record_revisions_table (table_id),
    KEY ix_dataset_record_revisions_run (run_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS dataset_record_snapshots (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    dataset_id VARCHAR(32) NOT NULL,
    table_id VARCHAR(32) NOT NULL,
    run_id VARCHAR(32) NOT NULL,
    record_id VARCHAR(32) NOT NULL DEFAULT '',
    record_key VARCHAR(96) NOT NULL DEFAULT '',
    fingerprint VARCHAR(96) NOT NULL,
    data_type VARCHAR(32) NOT NULL DEFAULT 'row',
    payload JSON NULL,
    raw_locator JSON NULL,
    source_id VARCHAR(32) NULL,
    source_object VARCHAR(255) NOT NULL DEFAULT '',
    source_locator JSON NULL,
    asset_path TEXT NOT NULL,
    change_type VARCHAR(24) NOT NULL DEFAULT 'unchanged',
    created_at DATETIME NOT NULL,
    UNIQUE KEY uq_record_snapshot_run_fingerprint (run_id, fingerprint),
    KEY ix_dataset_record_snapshots_table (table_id),
    KEY ix_dataset_record_snapshots_record (record_id),
    KEY ix_dataset_record_snapshots_key (record_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS dataset_record_dedupes (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    dataset_id VARCHAR(32) NOT NULL,
    table_id VARCHAR(32) NOT NULL,
    dedupe_key VARCHAR(128) NOT NULL,
    fingerprint VARCHAR(96) NOT NULL,
    record_key VARCHAR(96) NOT NULL DEFAULT '',
    file_sha256 VARCHAR(64) NOT NULL DEFAULT '',
    pipeline_signature VARCHAR(96) NOT NULL DEFAULT '',
    dedupe_result VARCHAR(24) NOT NULL DEFAULT 'inserted',
    record_id VARCHAR(32) NOT NULL DEFAULT '',
    run_id VARCHAR(32) NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    UNIQUE KEY uq_dataset_record_dedupe_key (dataset_id, table_id, dedupe_key),
    KEY ix_dataset_record_dedupes_fingerprint (fingerprint),
    KEY ix_dataset_record_dedupes_run (run_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

ALTER TABLE datasets
    ADD COLUMN IF NOT EXISTS current_run_id VARCHAR(32) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS lifecycle_status VARCHAR(24) NOT NULL DEFAULT 'active',
    ADD INDEX IF NOT EXISTS ix_datasets_current_run_id (current_run_id);

ALTER TABLE ingestion_runs
    ADD COLUMN IF NOT EXISTS table_id VARCHAR(32) NULL,
    ADD COLUMN IF NOT EXISTS batch_id VARCHAR(32) NULL,
    ADD COLUMN IF NOT EXISTS updated_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS source_object VARCHAR(255) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS source_context JSON NULL,
    ADD COLUMN IF NOT EXISTS incremental_cursor_before VARCHAR(255) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS incremental_cursor_after VARCHAR(255) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS extraction_status VARCHAR(24) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS quality_metadata JSON NULL,
    ADD COLUMN IF NOT EXISTS dedupe_fingerprint VARCHAR(64) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS pipeline_signature VARCHAR(96) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS resource_key VARCHAR(160) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS member_key VARCHAR(160) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS version_number INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS is_current BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS activated_at DATETIME NULL,
    ADD COLUMN IF NOT EXISTS raw_snapshot_path TEXT NULL,
    ADD COLUMN IF NOT EXISTS raw_snapshot_sha256 VARCHAR(64) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS raw_row_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS raw_snapshot_status VARCHAR(24) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS restored_from_run_id VARCHAR(32) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS restore_mode VARCHAR(24) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    ADD INDEX IF NOT EXISTS ix_ingestion_runs_table_id (table_id),
    ADD INDEX IF NOT EXISTS ix_ingestion_runs_batch_id (batch_id),
    ADD INDEX IF NOT EXISTS ix_ingestion_runs_table_version (table_id, version_number),
    ADD INDEX IF NOT EXISTS ix_ingestion_runs_dedupe_fingerprint (dedupe_fingerprint),
    ADD INDEX IF NOT EXISTS ix_ingestion_runs_dataset_version (dataset_id, version_number),
    ADD INDEX IF NOT EXISTS ix_ingestion_runs_resource_member (dataset_id, resource_key, member_key);

ALTER TABLE dataset_records
    ADD COLUMN IF NOT EXISTS table_id VARCHAR(32) NULL,
    ADD COLUMN IF NOT EXISTS record_key VARCHAR(96) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS source_id VARCHAR(32) NULL,
    ADD COLUMN IF NOT EXISTS source_object VARCHAR(255) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS source_locator JSON NULL,
    ADD COLUMN IF NOT EXISTS raw_locator JSON NULL,
    ADD COLUMN IF NOT EXISTS is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS updated_at DATETIME NULL;

ALTER TABLE dataset_records DROP INDEX IF EXISTS uq_dataset_record_fingerprint;
ALTER TABLE dataset_records
    ADD UNIQUE INDEX IF NOT EXISTS uq_dataset_record_table_fingerprint
        (dataset_id, table_id, fingerprint),
    ADD INDEX IF NOT EXISTS ix_dataset_records_table_id (table_id),
    ADD INDEX IF NOT EXISTS ix_dataset_records_table_record_key (table_id, record_key),
    ADD INDEX IF NOT EXISTS ix_dataset_records_table_source (table_id, source_id, source_object);

ALTER TABLE stage_runs
    ADD COLUMN IF NOT EXISTS changed_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS warning_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS rejected_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS rule_version VARCHAR(64) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS error_message TEXT NULL;

ALTER TABLE data_quality_checks
    ADD COLUMN IF NOT EXISTS table_id VARCHAR(32) NULL,
    ADD INDEX IF NOT EXISTS ix_data_quality_checks_table_id (table_id);

ALTER TABLE auto_scan_jobs
    ADD COLUMN IF NOT EXISTS target_table_id VARCHAR(32) NULL,
    ADD INDEX IF NOT EXISTS ix_auto_scan_jobs_target_table_id (target_table_id);

ALTER TABLE data_source_routes
    ADD COLUMN IF NOT EXISTS target_table_id VARCHAR(32) NULL,
    ADD COLUMN IF NOT EXISTS matching_strategy VARCHAR(24) NOT NULL DEFAULT 'schema_match',
    ADD INDEX IF NOT EXISTS ix_data_source_routes_target_table_id (target_table_id);

ALTER TABLE auto_scan_runs
    ADD COLUMN IF NOT EXISTS table_id VARCHAR(32) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS table_name VARCHAR(160) NOT NULL DEFAULT '',
    ADD INDEX IF NOT EXISTS ix_auto_scan_runs_table_id (table_id);

ALTER TABLE auto_scan_events
    ADD COLUMN IF NOT EXISTS table_id VARCHAR(32) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS table_name VARCHAR(160) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS table_action VARCHAR(24) NOT NULL DEFAULT '',
    ADD INDEX IF NOT EXISTS ix_auto_scan_events_table_id (table_id);

ALTER TABLE agent_batch_groups
    ADD COLUMN IF NOT EXISTS target_table_id VARCHAR(32) NULL,
    ADD COLUMN IF NOT EXISTS target_table_name VARCHAR(160) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS table_intent JSON NULL,
    ADD INDEX IF NOT EXISTS ix_agent_batch_groups_target_table_id (target_table_id);

ALTER TABLE agent_batch_items
    ADD COLUMN IF NOT EXISTS target_table_id VARCHAR(32) NULL,
    ADD COLUMN IF NOT EXISTS target_table_name VARCHAR(160) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS table_intent JSON NULL,
    ADD INDEX IF NOT EXISTS ix_agent_batch_items_target_table_id (target_table_id);

ALTER TABLE agent_batch_runs
    ADD COLUMN IF NOT EXISTS table_id VARCHAR(32) NULL,
    ADD COLUMN IF NOT EXISTS table_name VARCHAR(160) NOT NULL DEFAULT '',
    ADD INDEX IF NOT EXISTS ix_agent_batch_runs_table_id (table_id);

SET @has_instance_mounts = (
    SELECT COUNT(*)
    FROM information_schema.tables
    WHERE table_schema = DATABASE()
      AND table_name = 'instance_mounts'
);
SET @instance_mounts_sql = IF(
    @has_instance_mounts > 0,
    'ALTER TABLE instance_mounts ADD COLUMN IF NOT EXISTS table_id VARCHAR(32) NOT NULL DEFAULT '''', ADD COLUMN IF NOT EXISTS table_name VARCHAR(160) NOT NULL DEFAULT '''', ADD INDEX IF NOT EXISTS ix_instance_mounts_table_id (table_id)',
    'DO 0'
);
PREPARE instance_mounts_stmt FROM @instance_mounts_sql;
EXECUTE instance_mounts_stmt;
DEALLOCATE PREPARE instance_mounts_stmt;

SET @has_instance_mount_sources = (
    SELECT COUNT(*)
    FROM information_schema.tables
    WHERE table_schema = DATABASE()
      AND table_name = 'instance_mount_sources'
);
SET @instance_mount_sources_sql = IF(
    @has_instance_mount_sources > 0,
    'ALTER TABLE instance_mount_sources ADD COLUMN IF NOT EXISTS table_id VARCHAR(32) NOT NULL DEFAULT '''', ADD COLUMN IF NOT EXISTS table_name VARCHAR(160) NOT NULL DEFAULT '''', ADD INDEX IF NOT EXISTS ix_instance_mount_sources_table_id (table_id)',
    'DO 0'
);
PREPARE instance_mount_sources_stmt FROM @instance_mount_sources_sql;
EXECUTE instance_mount_sources_stmt;
DEALLOCATE PREPARE instance_mount_sources_stmt;

CREATE TABLE IF NOT EXISTS dataset_export_tasks (
    id VARCHAR(32) PRIMARY KEY,
    dataset_id VARCHAR(32) NOT NULL,
    table_ids JSON NULL,
    export_format VARCHAR(24) NOT NULL DEFAULT 'zip',
    status VARCHAR(24) NOT NULL DEFAULT 'queued',
    progress INTEGER NOT NULL DEFAULT 0,
    total_records INTEGER NOT NULL DEFAULT 0,
    exported_records INTEGER NOT NULL DEFAULT 0,
    include_history BOOLEAN NOT NULL DEFAULT FALSE,
    include_raw BOOLEAN NOT NULL DEFAULT FALSE,
    filters JSON NULL,
    file_name VARCHAR(255) NOT NULL DEFAULT '',
    file_path TEXT NOT NULL,
    file_size BIGINT NOT NULL DEFAULT 0,
    error_message TEXT NOT NULL,
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    retry_count INTEGER NOT NULL DEFAULT 0,
    created_by VARCHAR(128) NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL,
    started_at DATETIME NULL,
    finished_at DATETIME NULL,
    expires_at DATETIME NULL,
    KEY ix_dataset_export_tasks_dataset_id (dataset_id),
    KEY ix_dataset_export_tasks_status (status),
    KEY ix_dataset_export_tasks_created_at (created_at),
    KEY ix_dataset_export_tasks_expires_at (expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS report_graph_projection_sync_history (
    id VARCHAR(32) PRIMARY KEY,
    space_id VARCHAR(64) NOT NULL,
    graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
    projection_version VARCHAR(64) NOT NULL DEFAULT 'live',
    `trigger` VARCHAR(64) NOT NULL DEFAULT 'manual',
    batch_key VARCHAR(128) NOT NULL DEFAULT '',
    run_ids JSON NULL,
    status VARCHAR(24) NOT NULL DEFAULT 'running',
    processed INTEGER NOT NULL DEFAULT 0,
    succeeded INTEGER NOT NULL DEFAULT 0,
    skipped INTEGER NOT NULL DEFAULT 0,
    failed INTEGER NOT NULL DEFAULT 0,
    dead_lettered INTEGER NOT NULL DEFAULT 0,
    deferred INTEGER NOT NULL DEFAULT 0,
    reason VARCHAR(160) NOT NULL DEFAULT '',
    error_message TEXT NOT NULL,
    created_at DATETIME NOT NULL,
    started_at DATETIME NULL,
    finished_at DATETIME NULL,
    updated_at DATETIME NOT NULL,
    KEY ix_report_graph_projection_sync_history_space_id (space_id),
    KEY ix_report_graph_projection_sync_history_graph_id (graph_id),
    KEY ix_report_graph_projection_sync_history_batch_key (batch_key),
    KEY ix_report_graph_projection_sync_history_status (status),
    KEY ix_report_graph_projection_sync_history_created_at (created_at),
    KEY ix_report_graph_projection_sync_history_graph (space_id, graph_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS report_graph_export_task (
    id VARCHAR(32) PRIMARY KEY,
    space_id VARCHAR(64) NOT NULL,
    graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
    report_ids JSON NULL,
    version_mode VARCHAR(24) NOT NULL DEFAULT 'current',
    version_ids JSON NULL,
    export_format VARCHAR(24) NOT NULL DEFAULT 'zip',
    options JSON NULL,
    filters JSON NULL,
    status VARCHAR(24) NOT NULL DEFAULT 'queued',
    progress INTEGER NOT NULL DEFAULT 0,
    report_count INTEGER NOT NULL DEFAULT 0,
    exported_report_count INTEGER NOT NULL DEFAULT 0,
    file_name VARCHAR(255) NOT NULL DEFAULT '',
    file_path TEXT NOT NULL,
    file_size INTEGER NOT NULL DEFAULT 0,
    error_message TEXT NOT NULL,
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    retry_count INTEGER NOT NULL DEFAULT 0,
    created_by VARCHAR(128) NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL,
    started_at DATETIME NULL,
    finished_at DATETIME NULL,
    expires_at DATETIME NULL,
    KEY ix_report_graph_export_space_status (space_id, status),
    KEY ix_report_graph_export_task_space_id (space_id),
    KEY ix_report_graph_export_task_graph_id (graph_id),
    KEY ix_report_graph_export_task_status (status),
    KEY ix_report_graph_export_task_created_at (created_at),
    KEY ix_report_graph_export_task_expires_at (expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Runtime backfill populates table_id, default tables, compatibility aliases,
-- version chains, publication/quality links, scan links, Agent links and mounts.
