-- Store manual-edit visibility as a first-class column.
-- Using JSON_EXTRACT in the entity list predicate forces MySQL to materialize
-- JSON expressions during ORDER BY and can fail with error 1038.

ALTER TABLE report_graph_entity
  ADD COLUMN is_manual BOOLEAN NOT NULL DEFAULT FALSE;

UPDATE report_graph_entity
SET is_manual = TRUE
WHERE JSON_UNQUOTE(JSON_EXTRACT(attributes_json, '$._manual')) = 'true';

CREATE INDEX ix_report_graph_entity_space_manual
  ON report_graph_entity (space_id, graph_id, is_manual);
