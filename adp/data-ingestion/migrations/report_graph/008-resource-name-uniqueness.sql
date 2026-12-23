-- Normalize graph-library names for case-insensitive and full-width-safe uniqueness.
ALTER TABLE report_graph_collection
  ADD COLUMN IF NOT EXISTS name_normalized VARCHAR(200) NOT NULL DEFAULT '';

UPDATE report_graph_collection
SET name_normalized = LOWER(TRIM(name))
WHERE name_normalized = '';

CREATE UNIQUE INDEX IF NOT EXISTS uq_report_graph_collection_normalized_name
  ON report_graph_collection (space_id, name_normalized);
