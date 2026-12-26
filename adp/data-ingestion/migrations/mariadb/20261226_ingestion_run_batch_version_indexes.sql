-- Narrow version-allocation locks to one dataset/table/batch so concurrent
-- ingestion jobs do not share gap locks on ingestion_runs.
ALTER TABLE ingestion_runs
    ADD INDEX IF NOT EXISTS ix_ingestion_runs_batch_table_version
        (dataset_id, table_id, batch_id, version_number),
    ADD INDEX IF NOT EXISTS ix_ingestion_runs_batch_dataset_version
        (dataset_id, batch_id, dataset_version_number);
