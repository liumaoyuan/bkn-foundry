-- Copyright openbkn.ai
-- Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt.
--
-- Apply to every existing data-space schema. The service also performs the
-- same additive migrations at startup for compatibility with SQLite tests.

ALTER TABLE ingestion_runs
    ADD COLUMN extraction_status VARCHAR(24) NOT NULL DEFAULT '',
    ADD COLUMN quality_metadata JSON NULL;

ALTER TABLE data_assets
    ADD COLUMN thumbnail_path TEXT NULL,
    ADD COLUMN preview_path TEXT NULL,
    ADD COLUMN asset_metadata JSON NULL;

CREATE TABLE IF NOT EXISTS auto_scan_runs (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    job_id VARCHAR(32) NOT NULL,
    source_id VARCHAR(32) NOT NULL DEFAULT '',
    scope TEXT NOT NULL,
    status VARCHAR(24) NOT NULL DEFAULT 'running',
    discovered_count INTEGER NOT NULL DEFAULT 0,
    added_count INTEGER NOT NULL DEFAULT 0,
    modified_count INTEGER NOT NULL DEFAULT 0,
    deleted_count INTEGER NOT NULL DEFAULT 0,
    renamed_count INTEGER NOT NULL DEFAULT 0,
    schema_changed_count INTEGER NOT NULL DEFAULT 0,
    unchanged_count INTEGER NOT NULL DEFAULT 0,
    skipped_count INTEGER NOT NULL DEFAULT 0,
    failed_count INTEGER NOT NULL DEFAULT 0,
    remaining_count INTEGER NOT NULL DEFAULT 0,
    error_message TEXT NOT NULL,
    started_at DATETIME NULL,
    finished_at DATETIME NULL,
    created_at DATETIME NOT NULL,
    CONSTRAINT fk_auto_scan_runs_job
        FOREIGN KEY (job_id) REFERENCES auto_scan_jobs(id),
    INDEX ix_auto_scan_runs_job_id (job_id),
    INDEX ix_auto_scan_runs_source_id (source_id),
    INDEX ix_auto_scan_runs_status (status),
    INDEX ix_auto_scan_runs_created_at (created_at)
);

CREATE TABLE IF NOT EXISTS auto_scan_events (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    scan_run_id VARCHAR(32) NOT NULL,
    item_type VARCHAR(24) NOT NULL DEFAULT 'file',
    item_name VARCHAR(255) NOT NULL DEFAULT '',
    source_identity VARCHAR(512) NOT NULL DEFAULT '',
    previous_source_identity VARCHAR(512) NOT NULL DEFAULT '',
    change_type VARCHAR(24) NOT NULL DEFAULT 'unchanged',
    status VARCHAR(24) NOT NULL DEFAULT 'skipped',
    ingestion_run_id VARCHAR(32) NULL,
    message TEXT NOT NULL,
    details JSON NOT NULL,
    created_at DATETIME NOT NULL,
    CONSTRAINT fk_auto_scan_events_run
        FOREIGN KEY (scan_run_id) REFERENCES auto_scan_runs(id)
        ON DELETE CASCADE,
    INDEX ix_auto_scan_events_scan_run_id (scan_run_id),
    INDEX ix_auto_scan_events_source_identity (source_identity),
    INDEX ix_auto_scan_events_change_type (change_type),
    INDEX ix_auto_scan_events_ingestion_run_id (ingestion_run_id),
    INDEX ix_auto_scan_events_created_at (created_at)
);
