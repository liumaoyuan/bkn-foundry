-- Add versioned lifecycle management to report graph collections.

ALTER TABLE report_graph_collection
  ADD COLUMN lifecycle_status VARCHAR(24) NOT NULL DEFAULT 'active';

ALTER TABLE report_graph_collection
  ADD COLUMN current_version_number INTEGER NOT NULL DEFAULT 1;

ALTER TABLE report_graph_collection
  ADD COLUMN deleted_at DATETIME NULL;

ALTER TABLE report_graph_collection
  ADD COLUMN deleted_by VARCHAR(128) NOT NULL DEFAULT '';

ALTER TABLE report_graph_collection
  ADD COLUMN delete_reason VARCHAR(1000) NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS report_graph_collection_version (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL,
  version_number INTEGER NOT NULL,
  operation_type VARCHAR(32) NOT NULL,
  lifecycle_status VARCHAR(24) NOT NULL,
  reason TEXT NOT NULL,
  actor VARCHAR(128) NOT NULL,
  snapshot_json JSON NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_collection_version UNIQUE (
    space_id, graph_id, version_number
  )
);

CREATE INDEX IF NOT EXISTS ix_report_graph_collection_space_lifecycle
  ON report_graph_collection (space_id, lifecycle_status);

CREATE INDEX IF NOT EXISTS ix_report_graph_collection_version_graph
  ON report_graph_collection_version (space_id, graph_id, created_at);
