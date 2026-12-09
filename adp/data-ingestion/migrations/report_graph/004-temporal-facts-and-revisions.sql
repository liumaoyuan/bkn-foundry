-- Report graph temporal facts and immutable revision history.
-- Fresh installations also receive these objects from 001-report-graph.sql.
-- Existing deployments that already applied 001/002/003 must apply this file.

ALTER TABLE report_graph_assertion
  ADD COLUMN revision_no INTEGER NOT NULL DEFAULT 1,
  ADD COLUMN validity_state VARCHAR(24) NOT NULL DEFAULT 'unknown',
  ADD COLUMN time_precision VARCHAR(24) NOT NULL DEFAULT 'unknown',
  ADD COLUMN asserted_at DATETIME NULL,
  ADD COLUMN superseded_at DATETIME NULL;

ALTER TABLE report_graph_event
  ADD COLUMN revision_no INTEGER NOT NULL DEFAULT 1,
  ADD COLUMN validity_state VARCHAR(24) NOT NULL DEFAULT 'unknown',
  ADD COLUMN time_precision VARCHAR(24) NOT NULL DEFAULT 'unknown',
  ADD COLUMN asserted_at DATETIME NULL,
  ADD COLUMN superseded_at DATETIME NULL;

UPDATE report_graph_assertion
SET revision_no = COALESCE(revision_no, 1),
    validity_state = COALESCE(validity_state, 'unknown'),
    time_precision = COALESCE(time_precision, 'unknown'),
    asserted_at = COALESCE(asserted_at, created_at);

UPDATE report_graph_event
SET revision_no = COALESCE(revision_no, 1),
    validity_state = COALESCE(validity_state, 'unknown'),
    time_precision = COALESCE(time_precision, 'unknown'),
    asserted_at = COALESCE(asserted_at, created_at);

CREATE TABLE IF NOT EXISTS report_graph_fact_revision (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  target_type VARCHAR(24) NOT NULL,
  target_id VARCHAR(32) NOT NULL,
  revision_no INTEGER NOT NULL,
  supersedes_revision_id VARCHAR(32) NOT NULL,
  replacement_target_id VARCHAR(32) NOT NULL,
  status VARCHAR(24) NOT NULL,
  change_type VARCHAR(48) NOT NULL,
  changed_fields JSON NOT NULL,
  valid_from DATETIME NULL,
  valid_to DATETIME NULL,
  occurred_at DATETIME NULL,
  event_id VARCHAR(32) NULL,
  asserted_at DATETIME NOT NULL,
  superseded_at DATETIME NULL,
  changed_at DATETIME NOT NULL,
  changed_by VARCHAR(128) NOT NULL,
  change_reason TEXT NOT NULL,
  evidence_ids JSON NOT NULL,
  report_version_id VARCHAR(32) NOT NULL,
  before_snapshot JSON NOT NULL,
  after_snapshot JSON NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_fact_revision_number
    UNIQUE (space_id, target_type, target_id, revision_no)
);

CREATE INDEX IF NOT EXISTS ix_report_graph_fact_revision_target
  ON report_graph_fact_revision
  (space_id, target_type, target_id, asserted_at);

CREATE INDEX IF NOT EXISTS ix_report_graph_fact_revision_asserted
  ON report_graph_fact_revision (space_id, asserted_at, superseded_at);

-- Backfill one immutable current-version snapshot for facts that existed
-- before revision history was introduced. The application performs the same
-- bounded, idempotent backfill at startup for installations upgraded in place.
INSERT IGNORE INTO report_graph_fact_revision (
  id,
  space_id,
  graph_id,
  target_type,
  target_id,
  revision_no,
  supersedes_revision_id,
  replacement_target_id,
  status,
  change_type,
  changed_fields,
  valid_from,
  valid_to,
  occurred_at,
  event_id,
  asserted_at,
  superseded_at,
  changed_at,
  changed_by,
  change_reason,
  evidence_ids,
  report_version_id,
  before_snapshot,
  after_snapshot
)
SELECT
  SUBSTRING(SHA2(CONCAT('assertion:', a.id), 256), 1, 32),
  a.space_id,
  a.graph_id,
  'assertion',
  a.id,
  COALESCE(a.revision_no, 1),
  '',
  '',
  a.status,
  'backfill',
  JSON_ARRAY(),
  a.valid_from,
  a.valid_to,
  a.occurred_at,
  a.event_id,
  COALESCE(a.asserted_at, a.created_at),
  a.superseded_at,
  COALESCE(a.updated_at, a.created_at),
  'system:migration-004',
  '升级前已有关系事实的初始快照',
  JSON_ARRAY(),
  a.report_version_id,
  JSON_OBJECT(),
  JSON_OBJECT(
    'id', a.id,
    'graph_id', a.graph_id,
    'subject_entity_id', a.subject_entity_id,
    'predicate_id', a.predicate_id,
    'object_entity_id', a.object_entity_id,
    'event_id', a.event_id,
    'report_version_id', a.report_version_id,
    'valid_from', a.valid_from,
    'valid_to', a.valid_to,
    'occurred_at', a.occurred_at,
    'validity_state', a.validity_state,
    'time_precision', a.time_precision,
    'status', a.status,
    'version', a.version,
    'revision_no', COALESCE(a.revision_no, 1)
  )
FROM report_graph_assertion a;

INSERT IGNORE INTO report_graph_fact_revision (
  id,
  space_id,
  graph_id,
  target_type,
  target_id,
  revision_no,
  supersedes_revision_id,
  replacement_target_id,
  status,
  change_type,
  changed_fields,
  valid_from,
  valid_to,
  occurred_at,
  event_id,
  asserted_at,
  superseded_at,
  changed_at,
  changed_by,
  change_reason,
  evidence_ids,
  report_version_id,
  before_snapshot,
  after_snapshot
)
SELECT
  SUBSTRING(SHA2(CONCAT('event:', e.id), 256), 1, 32),
  e.space_id,
  e.graph_id,
  'event',
  e.id,
  COALESCE(e.revision_no, 1),
  '',
  '',
  e.review_status,
  'backfill',
  JSON_ARRAY(),
  e.time_start,
  e.time_end,
  e.time_start,
  e.id,
  COALESCE(e.asserted_at, e.created_at),
  e.superseded_at,
  COALESCE(e.updated_at, e.created_at),
  'system:migration-004',
  '升级前已有事件事实的初始快照',
  JSON_ARRAY(),
  COALESCE(
    (
      SELECT MIN(a.report_version_id)
      FROM report_graph_assertion a
      WHERE a.event_id = e.id
    ),
    ''
  ),
  JSON_OBJECT(),
  JSON_OBJECT(
    'id', e.id,
    'graph_id', e.graph_id,
    'event_type', e.event_type,
    'title', e.title,
    'time_start', e.time_start,
    'time_end', e.time_end,
    'time_granularity', e.time_granularity,
    'validity_state', e.validity_state,
    'time_precision', e.time_precision,
    'status', e.status,
    'review_status', e.review_status,
    'version', e.version,
    'revision_no', COALESCE(e.revision_no, 1)
  )
FROM report_graph_event e;
