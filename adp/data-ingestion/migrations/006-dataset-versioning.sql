ALTER TABLE datasets
  ADD COLUMN current_run_id VARCHAR(32) NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS ix_datasets_current_run_id
  ON datasets (current_run_id);

ALTER TABLE ingestion_runs
  ADD COLUMN version_number INTEGER NOT NULL DEFAULT 0;

ALTER TABLE ingestion_runs
  ADD COLUMN is_current BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE ingestion_runs
  ADD COLUMN activated_at DATETIME NULL;

CREATE INDEX IF NOT EXISTS ix_ingestion_runs_dataset_version
  ON ingestion_runs (dataset_id, version_number);

CREATE INDEX IF NOT EXISTS ix_ingestion_runs_dataset_current
  ON ingestion_runs (dataset_id, is_current);
