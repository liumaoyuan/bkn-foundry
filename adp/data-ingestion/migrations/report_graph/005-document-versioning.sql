ALTER TABLE report_graph_report
  ADD COLUMN document_key VARCHAR(64) NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS ix_report_graph_report_document_key
  ON report_graph_report (space_id, graph_id, owner_subject, document_key);

ALTER TABLE report_graph_report_version
  ADD COLUMN status VARCHAR(24) NOT NULL DEFAULT 'active';

ALTER TABLE report_graph_report_version
  ADD COLUMN activated_at DATETIME NULL;

CREATE INDEX IF NOT EXISTS ix_report_graph_report_version_status
  ON report_graph_report_version (report_id, status);
