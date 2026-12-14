ALTER TABLE ingestion_runs
  ADD COLUMN resource_key VARCHAR(160) NOT NULL DEFAULT '';

ALTER TABLE ingestion_runs
  ADD COLUMN member_key VARCHAR(160) NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS ix_ingestion_runs_resource_member
  ON ingestion_runs (dataset_id, resource_key, member_key);
