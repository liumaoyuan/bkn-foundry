-- Persist a conflict group independent of source stance/modality, and make
-- projection versions physically scoped to a report graph collection.

ALTER TABLE report_graph_assertion
  ADD COLUMN fact_key VARCHAR(64) NOT NULL DEFAULT '';

ALTER TABLE report_graph_outbox
  ADD COLUMN graph_id VARCHAR(32) NOT NULL DEFAULT 'default';

ALTER TABLE report_graph_sync_state
  ADD COLUMN graph_id VARCHAR(32) NOT NULL DEFAULT 'default';

ALTER TABLE report_graph_dead_letter
  ADD COLUMN graph_id VARCHAR(32) NOT NULL DEFAULT 'default';

UPDATE report_graph_assertion
SET fact_key = assertion_key
WHERE fact_key = '';

CREATE INDEX ix_report_graph_assertion_fact_key
  ON report_graph_assertion (space_id, graph_id, fact_key);

ALTER TABLE report_graph_projection_version
  ADD COLUMN graph_id VARCHAR(32) NOT NULL DEFAULT 'default';

ALTER TABLE report_graph_projection_version
  ADD COLUMN storage_version VARCHAR(64) NOT NULL DEFAULT '';

UPDATE report_graph_projection_version
SET storage_version = CONCAT(
  LEFT(version, 24),
  '-',
  LEFT(SHA2(CONCAT(graph_id, CHAR(0), version), 256), 24)
)
WHERE storage_version = '';

ALTER TABLE report_graph_projection_version
  DROP INDEX uq_report_graph_projection_space_version;

CREATE UNIQUE INDEX uq_report_graph_projection_space_graph_version
  ON report_graph_projection_version (space_id, graph_id, version);

CREATE UNIQUE INDEX uq_report_graph_projection_storage_version
  ON report_graph_projection_version (space_id, storage_version);
