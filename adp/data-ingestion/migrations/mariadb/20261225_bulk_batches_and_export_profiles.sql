-- Unified durable batch state for large file, report, source and export work.

CREATE TABLE IF NOT EXISTS bulk_batches (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    batch_type VARCHAR(48) NOT NULL,
    space_id VARCHAR(64) NOT NULL,
    source_type VARCHAR(32) NOT NULL DEFAULT '',
    source_id VARCHAR(64) NOT NULL DEFAULT '',
    target_type VARCHAR(32) NOT NULL DEFAULT '',
    target_id VARCHAR(64) NOT NULL DEFAULT '',
    status VARCHAR(24) NOT NULL DEFAULT 'queued',
    total_items INTEGER NOT NULL DEFAULT 0,
    pending_count INTEGER NOT NULL DEFAULT 0,
    waiting_count INTEGER NOT NULL DEFAULT 0,
    running_count INTEGER NOT NULL DEFAULT 0,
    succeeded_count INTEGER NOT NULL DEFAULT 0,
    failed_count INTEGER NOT NULL DEFAULT 0,
    skipped_count INTEGER NOT NULL DEFAULT 0,
    cancelled_count INTEGER NOT NULL DEFAULT 0,
    config JSON NULL,
    summary JSON NULL,
    created_by VARCHAR(128) NOT NULL DEFAULT '',
    pause_requested BOOLEAN NOT NULL DEFAULT FALSE,
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    started_at DATETIME NULL,
    finished_at DATETIME NULL,
    INDEX ix_bulk_batches_batch_type (batch_type),
    INDEX ix_bulk_batches_space_status (space_id, status),
    INDEX ix_bulk_batches_created_at (created_at)
);

CREATE TABLE IF NOT EXISTS bulk_batch_items (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    batch_id VARCHAR(32) NOT NULL,
    space_id VARCHAR(64) NOT NULL,
    parent_item_id VARCHAR(32) NULL,
    position INTEGER NOT NULL DEFAULT 0,
    item_kind VARCHAR(48) NOT NULL,
    source_kind VARCHAR(32) NOT NULL DEFAULT '',
    source_id VARCHAR(64) NOT NULL DEFAULT '',
    source_object VARCHAR(512) NOT NULL DEFAULT '',
    filename VARCHAR(255) NOT NULL DEFAULT '',
    file_path TEXT NOT NULL,
    staging_path TEXT NOT NULL,
    file_size BIGINT NOT NULL DEFAULT 0,
    file_sha256 VARCHAR(64) NOT NULL DEFAULT '',
    target_dataset_id VARCHAR(32) NULL,
    target_table_id VARCHAR(32) NULL,
    target_graph_id VARCHAR(32) NULL,
    template_code VARCHAR(64) NOT NULL DEFAULT '',
    rule_profile_id VARCHAR(64) NOT NULL DEFAULT '',
    table_type VARCHAR(32) NOT NULL DEFAULT '',
    target_report_id VARCHAR(32) NOT NULL DEFAULT '',
    idempotency_key VARCHAR(128) NOT NULL,
    status VARCHAR(24) NOT NULL DEFAULT 'pending_upload',
    upload_complete BOOLEAN NOT NULL DEFAULT FALSE,
    approval_state VARCHAR(24) NOT NULL DEFAULT 'not_required',
    retry_count INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    checkpoint JSON NULL,
    item_metadata JSON NULL,
    error_type VARCHAR(24) NOT NULL DEFAULT '',
    error TEXT NOT NULL,
    claim_token VARCHAR(64) NOT NULL DEFAULT '',
    worker_id VARCHAR(128) NOT NULL DEFAULT '',
    lease_expires_at DATETIME NULL,
    heartbeat_at DATETIME NULL,
    next_attempt_at DATETIME NULL,
    ingestion_run_id VARCHAR(32) NULL,
    extraction_run_id VARCHAR(32) NULL,
    export_task_id VARCHAR(32) NULL,
    created_at DATETIME NOT NULL,
    started_at DATETIME NULL,
    finished_at DATETIME NULL,
    updated_at DATETIME NOT NULL,
    CONSTRAINT fk_bulk_batch_items_batch
        FOREIGN KEY (batch_id) REFERENCES bulk_batches(id) ON DELETE CASCADE,
    CONSTRAINT fk_bulk_batch_items_parent
        FOREIGN KEY (parent_item_id) REFERENCES bulk_batch_items(id) ON DELETE CASCADE,
    CONSTRAINT uq_bulk_batch_item_idempotency UNIQUE (batch_id, idempotency_key),
    INDEX ix_bulk_batch_items_batch_status (batch_id, status),
    INDEX ix_bulk_batch_items_claim (space_id, status, next_attempt_at, lease_expires_at),
    INDEX ix_bulk_batch_items_parent (parent_item_id)
);

CREATE TABLE IF NOT EXISTS bulk_batch_events (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    batch_id VARCHAR(32) NOT NULL,
    item_id VARCHAR(32) NULL,
    event_type VARCHAR(48) NOT NULL,
    from_status VARCHAR(24) NOT NULL DEFAULT '',
    to_status VARCHAR(24) NOT NULL DEFAULT '',
    worker_id VARCHAR(128) NOT NULL DEFAULT '',
    message TEXT NOT NULL,
    details JSON NULL,
    created_at DATETIME NOT NULL,
    CONSTRAINT fk_bulk_batch_events_batch
        FOREIGN KEY (batch_id) REFERENCES bulk_batches(id) ON DELETE CASCADE,
    CONSTRAINT fk_bulk_batch_events_item
        FOREIGN KEY (item_id) REFERENCES bulk_batch_items(id) ON DELETE CASCADE,
    INDEX ix_bulk_batch_events_batch_created (batch_id, created_at),
    INDEX ix_bulk_batch_events_item (item_id)
);

ALTER TABLE ingestion_runs
    ADD COLUMN IF NOT EXISTS bulk_batch_id VARCHAR(32) NULL,
    ADD COLUMN IF NOT EXISTS bulk_item_id VARCHAR(32) NULL;

ALTER TABLE agent_batch_plans
    ADD COLUMN IF NOT EXISTS bulk_batch_id VARCHAR(32) NULL;

ALTER TABLE agent_batch_items
    ADD COLUMN IF NOT EXISTS bulk_item_id VARCHAR(32) NULL;

ALTER TABLE report_graph_extraction_run
    ADD COLUMN IF NOT EXISTS bulk_batch_id VARCHAR(32) NULL,
    ADD COLUMN IF NOT EXISTS bulk_item_id VARCHAR(32) NULL;

ALTER TABLE dataset_export_tasks
    ADD COLUMN IF NOT EXISTS profile VARCHAR(32) NOT NULL DEFAULT 'legacy',
    ADD COLUMN IF NOT EXISTS business_field_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS includes_metadata BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS provenance_fields JSON NULL,
    ADD COLUMN IF NOT EXISTS exported_files JSON NULL;

CREATE INDEX IF NOT EXISTS ix_ingestion_runs_bulk_batch_id
    ON ingestion_runs (bulk_batch_id);
CREATE INDEX IF NOT EXISTS ix_ingestion_runs_bulk_item_id
    ON ingestion_runs (bulk_item_id);
CREATE INDEX IF NOT EXISTS ix_agent_batch_plans_bulk_batch_id
    ON agent_batch_plans (bulk_batch_id);
CREATE INDEX IF NOT EXISTS ix_agent_batch_items_bulk_item_id
    ON agent_batch_items (bulk_item_id);
CREATE INDEX IF NOT EXISTS ix_report_graph_extraction_run_bulk_batch_id
    ON report_graph_extraction_run (bulk_batch_id);
CREATE INDEX IF NOT EXISTS ix_report_graph_extraction_run_bulk_item_id
    ON report_graph_extraction_run (bulk_item_id);
