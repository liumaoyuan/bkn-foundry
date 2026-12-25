-- Versioned structured parsing profiles and task-pinned schema snapshots.

CREATE TABLE IF NOT EXISTS structured_parse_profiles (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    space_id VARCHAR(64) NOT NULL DEFAULT 'default',
    name VARCHAR(160) NOT NULL,
    description TEXT NOT NULL,
    active_version INTEGER NOT NULL DEFAULT 0,
    created_by VARCHAR(128) NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    CONSTRAINT uq_structured_parse_profile_space_name UNIQUE (space_id, name),
    INDEX ix_structured_parse_profiles_space (space_id),
    INDEX ix_structured_parse_profiles_active_version (active_version),
    INDEX ix_structured_parse_profiles_created_at (created_at)
);

CREATE TABLE IF NOT EXISTS structured_parse_profile_versions (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    profile_id VARCHAR(32) NOT NULL,
    version INTEGER NOT NULL,
    checksum VARCHAR(96) NOT NULL DEFAULT '',
    config JSON NULL,
    created_by VARCHAR(128) NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL,
    CONSTRAINT fk_structured_profile_version_profile
        FOREIGN KEY (profile_id) REFERENCES structured_parse_profiles(id)
        ON DELETE CASCADE,
    CONSTRAINT uq_structured_parse_profile_version UNIQUE (profile_id, version),
    INDEX ix_structured_profile_versions_profile (profile_id),
    INDEX ix_structured_profile_versions_version (version),
    INDEX ix_structured_profile_versions_checksum (checksum),
    INDEX ix_structured_profile_versions_created_at (created_at)
);

ALTER TABLE ingestion_runs
    ADD COLUMN IF NOT EXISTS structured_profile_id VARCHAR(64) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS structured_profile_version INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS schema_snapshot JSON NULL;

ALTER TABLE bulk_batch_items
    ADD COLUMN IF NOT EXISTS structured_profile_id VARCHAR(64) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS structured_profile_version INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS schema_snapshot JSON NULL;

ALTER TABLE auto_scan_jobs
    ADD COLUMN IF NOT EXISTS structured_profile_id VARCHAR(64) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS structured_profile_version INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS schema_snapshot JSON NULL;

ALTER TABLE data_source_routes
    ADD COLUMN IF NOT EXISTS structured_profile_id VARCHAR(64) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS structured_profile_version INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS schema_snapshot JSON NULL;

CREATE INDEX IF NOT EXISTS ix_ingestion_runs_structured_profile_id
    ON ingestion_runs (structured_profile_id);
CREATE INDEX IF NOT EXISTS ix_bulk_batch_items_structured_profile_id
    ON bulk_batch_items (structured_profile_id);
