-- Copyright openbkn.ai
--
-- Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

ALTER TABLE ingestion_runs
    ADD COLUMN IF NOT EXISTS dedupe_fingerprint VARCHAR(64) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN NOT NULL DEFAULT FALSE;

UPDATE ingestion_runs
SET dedupe_fingerprint = fingerprint
WHERE dedupe_fingerprint IS NULL OR dedupe_fingerprint = '';

CREATE INDEX IF NOT EXISTS ix_ingestion_runs_dedupe_fingerprint
    ON ingestion_runs (dedupe_fingerprint);

CREATE INDEX IF NOT EXISTS ix_ingestion_runs_cancel_requested
    ON ingestion_runs (cancel_requested);

ALTER TABLE data_assets
    ADD COLUMN IF NOT EXISTS thumbnail_path TEXT NULL,
    ADD COLUMN IF NOT EXISTS preview_path TEXT NULL;

ALTER TABLE auto_scan_jobs
    ADD COLUMN IF NOT EXISTS enabled BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS status VARCHAR(24) NOT NULL DEFAULT 'ready',
    ADD COLUMN IF NOT EXISTS next_scan_at DATETIME NULL,
    ADD COLUMN IF NOT EXISTS last_error TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS processed_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS scan_state JSON NULL;

ALTER TABLE auto_scan_runs
    ADD COLUMN IF NOT EXISTS status VARCHAR(24) NOT NULL DEFAULT 'running',
    ADD COLUMN IF NOT EXISTS remaining_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS error_message TEXT NOT NULL DEFAULT '';
