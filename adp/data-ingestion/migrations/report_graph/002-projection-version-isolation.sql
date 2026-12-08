-- MariaDB upgrade for per-version graph projection routing.
-- Fresh installations use 001-report-graph.sql directly.

ALTER TABLE report_graph_outbox
  ADD COLUMN projection_version VARCHAR(64) NOT NULL DEFAULT 'live';

ALTER TABLE report_graph_sync_state
  ADD COLUMN projection_version VARCHAR(64) NOT NULL DEFAULT 'live';

ALTER TABLE report_graph_dead_letter
  ADD COLUMN projection_version VARCHAR(64) NOT NULL DEFAULT 'live';

ALTER TABLE report_graph_projection_version
  ADD COLUMN resource_id VARCHAR(160) NOT NULL DEFAULT '';

ALTER TABLE report_graph_outbox
  DROP INDEX uq_report_graph_outbox_version;

CREATE UNIQUE INDEX uq_report_graph_outbox_version
  ON report_graph_outbox (
    space_id,
    projection_version,
    aggregate_type,
    aggregate_id,
    version
  );

ALTER TABLE report_graph_sync_state
  DROP INDEX uq_report_graph_sync_aggregate;

CREATE UNIQUE INDEX uq_report_graph_sync_aggregate
  ON report_graph_sync_state (
    space_id,
    projection_version,
    aggregate_type,
    aggregate_id
  );

CREATE UNIQUE INDEX uq_report_graph_projection_space_version
  ON report_graph_projection_version (space_id, version);
