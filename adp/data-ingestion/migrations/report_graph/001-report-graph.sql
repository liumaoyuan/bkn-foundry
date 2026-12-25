-- Report knowledge and event graph fact schema.
-- Target: MariaDB/MySQL 8+, Python service owns all writes.
-- This migration is intentionally not executed by the application.

CREATE TABLE IF NOT EXISTS report_graph_pipeline_version (
  id VARCHAR(32) NOT NULL,
  version VARCHAR(120) NOT NULL,
  checksum VARCHAR(64) NOT NULL,
  description TEXT NOT NULL,
  metadata JSON NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  UNIQUE (version)
);

CREATE TABLE IF NOT EXISTS report_graph_model_version (
  id VARCHAR(32) NOT NULL,
  version VARCHAR(120) NOT NULL,
  checksum VARCHAR(64) NOT NULL,
  description TEXT NOT NULL,
  metadata JSON NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  UNIQUE (version)
);

CREATE TABLE IF NOT EXISTS report_graph_prompt_version (
  id VARCHAR(32) NOT NULL,
  version VARCHAR(120) NOT NULL,
  checksum VARCHAR(64) NOT NULL,
  description TEXT NOT NULL,
  metadata JSON NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  UNIQUE (version)
);

CREATE TABLE IF NOT EXISTS report_graph_lexicon_version (
  id VARCHAR(32) NOT NULL,
  version VARCHAR(120) NOT NULL,
  checksum VARCHAR(64) NOT NULL,
  description TEXT NOT NULL,
  metadata JSON NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  UNIQUE (version)
);

CREATE TABLE IF NOT EXISTS report_graph_ontology_version (
  id VARCHAR(32) NOT NULL,
  version VARCHAR(120) NOT NULL,
  checksum VARCHAR(64) NOT NULL,
  description TEXT NOT NULL,
  metadata JSON NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  UNIQUE (version)
);

CREATE TABLE IF NOT EXISTS report_graph_collection (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  name VARCHAR(160) NOT NULL,
  name_normalized VARCHAR(200) NOT NULL,
  description TEXT NOT NULL,
  status VARCHAR(24) NOT NULL,
  lifecycle_status VARCHAR(24) NOT NULL DEFAULT 'active',
  current_version_number INTEGER NOT NULL DEFAULT 1,
  is_default BOOLEAN NOT NULL DEFAULT FALSE,
  created_by VARCHAR(128) NOT NULL,
  deleted_at DATETIME NULL,
  deleted_by VARCHAR(128) NOT NULL DEFAULT '',
  delete_reason VARCHAR(1000) NOT NULL DEFAULT '',
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_collection_normalized_name
    UNIQUE (space_id, name_normalized),
  CONSTRAINT uq_report_graph_collection_name UNIQUE (space_id, name)
);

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

CREATE TABLE IF NOT EXISTS report_graph_report (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  current_version_id VARCHAR(32) NOT NULL,
  document_key VARCHAR(64) NOT NULL DEFAULT '',
  title VARCHAR(500) NOT NULL,
  report_type VARCHAR(64) NOT NULL,
  issuer VARCHAR(255) NOT NULL,
  receiver VARCHAR(255) NOT NULL,
  issued_at DATETIME NULL,
  received_at DATETIME NULL,
  source_uri TEXT NOT NULL,
  file_fingerprint VARCHAR(64) NOT NULL,
  media_type VARCHAR(120) NOT NULL,
  page_count INTEGER NOT NULL,
  classification VARCHAR(24) NOT NULL,
  security_scope VARCHAR(64) NOT NULL,
  parse_status VARCHAR(24) NOT NULL,
  parse_error TEXT NOT NULL,
  extraction_model VARCHAR(120) NOT NULL,
  extraction_version VARCHAR(120) NOT NULL,
  prompt_version VARCHAR(120) NOT NULL,
  lexicon_version VARCHAR(120) NOT NULL,
  ontology_version VARCHAR(120) NOT NULL,
  owner_subject VARCHAR(128) NOT NULL,
  deleted_at DATETIME NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_report_fingerprint_version
    UNIQUE (space_id, file_fingerprint, current_version_id)
);

CREATE TABLE IF NOT EXISTS report_graph_report_version (
  id VARCHAR(32) NOT NULL,
  report_id VARCHAR(32) NOT NULL,
  version_number INTEGER NOT NULL,
  original_name VARCHAR(255) NOT NULL,
  source_uri TEXT NOT NULL,
  file_fingerprint VARCHAR(64) NOT NULL,
  media_type VARCHAR(120) NOT NULL,
  file_size INTEGER NOT NULL,
  parser_version VARCHAR(120) NOT NULL,
  pipeline_version VARCHAR(120) NOT NULL,
  model_version VARCHAR(120) NOT NULL,
  prompt_version VARCHAR(120) NOT NULL,
  lexicon_version VARCHAR(120) NOT NULL,
  ontology_version VARCHAR(120) NOT NULL,
  status VARCHAR(24) NOT NULL DEFAULT 'active',
  activated_at DATETIME NULL,
  parse_metadata JSON NOT NULL,
  parse_warnings JSON NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_version_number UNIQUE (report_id, version_number),
  CONSTRAINT fk_report_graph_version_report
    FOREIGN KEY (report_id) REFERENCES report_graph_report (id)
);

CREATE TABLE IF NOT EXISTS report_graph_extraction_run (
  id VARCHAR(32) NOT NULL,
  bulk_batch_id VARCHAR(32) NULL,
  bulk_item_id VARCHAR(32) NULL,
  space_id VARCHAR(64) NOT NULL,
  report_id VARCHAR(32) NOT NULL,
  report_version_id VARCHAR(32) NOT NULL,
  pipeline_code VARCHAR(64) NOT NULL,
  pipeline_version VARCHAR(120) NOT NULL,
  parser_version VARCHAR(120) NOT NULL,
  model_version VARCHAR(120) NOT NULL,
  prompt_version VARCHAR(120) NOT NULL,
  lexicon_version VARCHAR(120) NOT NULL,
  ontology_version VARCHAR(120) NOT NULL,
  timezone VARCHAR(64) NOT NULL,
  dedupe_key VARCHAR(64) NOT NULL,
  status VARCHAR(24) NOT NULL,
  current_stage VARCHAR(64) NOT NULL,
  stage_status JSON NOT NULL,
  counts JSON NOT NULL,
  warnings JSON NOT NULL,
  error_message TEXT NOT NULL,
  retry_count INTEGER NOT NULL,
  started_at DATETIME NULL,
  finished_at DATETIME NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_extraction_dedupe UNIQUE (space_id, dedupe_key),
  CONSTRAINT fk_report_graph_run_report
    FOREIGN KEY (report_id) REFERENCES report_graph_report (id),
  CONSTRAINT fk_report_graph_run_version
    FOREIGN KEY (report_version_id) REFERENCES report_graph_report_version (id)
);

CREATE TABLE IF NOT EXISTS report_graph_chunk (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  report_id VARCHAR(32) NOT NULL,
  report_version_id VARCHAR(32) NOT NULL,
  extraction_run_id VARCHAR(32) NOT NULL,
  chunk_index INTEGER NOT NULL,
  page_start INTEGER NULL,
  page_end INTEGER NULL,
  paragraph_start INTEGER NULL,
  paragraph_end INTEGER NULL,
  char_start INTEGER NOT NULL,
  char_end INTEGER NOT NULL,
  text TEXT NOT NULL,
  text_hash VARCHAR(64) NOT NULL,
  metadata JSON NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_chunk_index
    UNIQUE (report_version_id, extraction_run_id, chunk_index),
  CONSTRAINT fk_report_graph_chunk_report
    FOREIGN KEY (report_id) REFERENCES report_graph_report (id),
  CONSTRAINT fk_report_graph_chunk_version
    FOREIGN KEY (report_version_id) REFERENCES report_graph_report_version (id),
  CONSTRAINT fk_report_graph_chunk_run
    FOREIGN KEY (extraction_run_id) REFERENCES report_graph_extraction_run (id)
);

CREATE TABLE IF NOT EXISTS report_graph_entity (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  entity_type VARCHAR(32) NOT NULL,
  canonical_name VARCHAR(500) NOT NULL,
  canonical_key VARCHAR(128) NOT NULL,
  attributes_json JSON NOT NULL,
  is_manual BOOLEAN NOT NULL DEFAULT FALSE,
  status VARCHAR(24) NOT NULL,
  confidence FLOAT NOT NULL,
  version INTEGER NOT NULL,
  redirect_to_id VARCHAR(32) NOT NULL,
  review_status VARCHAR(24) NOT NULL,
  graph_sync_status VARCHAR(24) NOT NULL,
  deleted_at DATETIME NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_entity_canonical
    UNIQUE (space_id, graph_id, entity_type, canonical_key)
);

CREATE TABLE IF NOT EXISTS report_graph_entity_alias (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  entity_id VARCHAR(32) NOT NULL,
  alias VARCHAR(500) NOT NULL,
  alias_type VARCHAR(32) NOT NULL,
  scope VARCHAR(64) NOT NULL,
  valid_from DATETIME NULL,
  valid_to DATETIME NULL,
  confidence FLOAT NOT NULL,
  lexicon_version VARCHAR(120) NOT NULL,
  review_status VARCHAR(24) NOT NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT fk_report_graph_alias_entity
    FOREIGN KEY (entity_id) REFERENCES report_graph_entity (id)
);

CREATE TABLE IF NOT EXISTS report_graph_entity_mention (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  report_id VARCHAR(32) NOT NULL,
  report_version_id VARCHAR(32) NOT NULL,
  extraction_run_id VARCHAR(32) NOT NULL,
  chunk_id VARCHAR(32) NOT NULL,
  surface_form VARCHAR(500) NOT NULL,
  candidate_types JSON NOT NULL,
  normalized_form VARCHAR(500) NOT NULL,
  attributes_json JSON NOT NULL,
  entity_id VARCHAR(32) NULL,
  alignment_method VARCHAR(32) NOT NULL,
  alignment_confidence FLOAT NOT NULL,
  confidence FLOAT NOT NULL,
  evidence_id VARCHAR(32) NOT NULL,
  status VARCHAR(24) NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT fk_report_graph_mention_report
    FOREIGN KEY (report_id) REFERENCES report_graph_report (id),
  CONSTRAINT fk_report_graph_mention_version
    FOREIGN KEY (report_version_id) REFERENCES report_graph_report_version (id),
  CONSTRAINT fk_report_graph_mention_run
    FOREIGN KEY (extraction_run_id) REFERENCES report_graph_extraction_run (id),
  CONSTRAINT fk_report_graph_mention_chunk
    FOREIGN KEY (chunk_id) REFERENCES report_graph_chunk (id),
  CONSTRAINT fk_report_graph_mention_entity
    FOREIGN KEY (entity_id) REFERENCES report_graph_entity (id)
);

CREATE TABLE IF NOT EXISTS report_graph_predicate (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  canonical_name VARCHAR(120) NOT NULL,
  inverse_predicate_id VARCHAR(32) NOT NULL,
  source_type_constraint JSON NOT NULL,
  target_type_constraint JSON NOT NULL,
  scope VARCHAR(64) NOT NULL,
  valid_from DATETIME NULL,
  valid_to DATETIME NULL,
  examples JSON NOT NULL,
  negative_examples JSON NOT NULL,
  review_status VARCHAR(24) NOT NULL,
  version INTEGER NOT NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_predicate_name UNIQUE (space_id, canonical_name)
);

CREATE TABLE IF NOT EXISTS report_graph_relation_lexicon (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  surface_form VARCHAR(120) NOT NULL,
  canonical_predicate_name VARCHAR(120) NOT NULL,
  inverse_predicate_id VARCHAR(32) NOT NULL,
  source_type_constraint JSON NOT NULL,
  target_type_constraint JSON NOT NULL,
  scope VARCHAR(64) NOT NULL,
  valid_from DATETIME NULL,
  valid_to DATETIME NULL,
  examples JSON NOT NULL,
  negative_examples JSON NOT NULL,
  review_status VARCHAR(24) NOT NULL,
  version INTEGER NOT NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_relation_lexicon_version
    UNIQUE (space_id, surface_form, scope, version)
);

CREATE TABLE IF NOT EXISTS report_graph_relation_mention (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  report_id VARCHAR(32) NOT NULL,
  chunk_id VARCHAR(32) NOT NULL,
  subject_mention_id VARCHAR(32) NOT NULL,
  predicate_raw VARCHAR(120) NOT NULL,
  canonical_predicate VARCHAR(120) NOT NULL,
  inverse_applied BOOL NOT NULL,
  object_mention_id VARCHAR(32) NOT NULL,
  time_expression VARCHAR(255) NOT NULL,
  modality VARCHAR(24) NOT NULL,
  confidence FLOAT NOT NULL,
  evidence_id VARCHAR(32) NOT NULL,
  status VARCHAR(24) NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT fk_report_graph_relation_report
    FOREIGN KEY (report_id) REFERENCES report_graph_report (id),
  CONSTRAINT fk_report_graph_relation_chunk
    FOREIGN KEY (chunk_id) REFERENCES report_graph_chunk (id),
  CONSTRAINT fk_report_graph_relation_subject
    FOREIGN KEY (subject_mention_id) REFERENCES report_graph_entity_mention (id),
  CONSTRAINT fk_report_graph_relation_object
    FOREIGN KEY (object_mention_id) REFERENCES report_graph_entity_mention (id)
);

CREATE TABLE IF NOT EXISTS report_graph_event (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  event_type VARCHAR(64) NOT NULL,
  title VARCHAR(500) NOT NULL,
  time_start DATETIME NULL,
  time_end DATETIME NULL,
  time_granularity VARCHAR(24) NOT NULL,
  location_entity_id VARCHAR(32) NULL,
  participant_entity_ids JSON NOT NULL,
  attributes_json JSON NOT NULL,
  status VARCHAR(24) NOT NULL,
  confidence FLOAT NOT NULL,
  version INTEGER NOT NULL,
  revision_no INTEGER NOT NULL DEFAULT 1,
  validity_state VARCHAR(24) NOT NULL DEFAULT 'unknown',
  time_precision VARCHAR(24) NOT NULL DEFAULT 'unknown',
  asserted_at DATETIME NOT NULL,
  superseded_at DATETIME NULL,
  review_status VARCHAR(24) NOT NULL,
  deleted_at DATETIME NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT fk_report_graph_event_location
    FOREIGN KEY (location_entity_id) REFERENCES report_graph_entity (id)
);

CREATE TABLE IF NOT EXISTS report_graph_evidence (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  report_id VARCHAR(32) NOT NULL,
  chunk_id VARCHAR(32) NOT NULL,
  page_number INTEGER NULL,
  paragraph_number INTEGER NULL,
  char_start INTEGER NOT NULL,
  char_end INTEGER NOT NULL,
  quote TEXT NOT NULL,
  extraction_model VARCHAR(120) NOT NULL,
  extraction_version VARCHAR(120) NOT NULL,
  prompt_version VARCHAR(120) NOT NULL,
  lexicon_version VARCHAR(120) NOT NULL,
  ontology_version VARCHAR(120) NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT fk_report_graph_evidence_report
    FOREIGN KEY (report_id) REFERENCES report_graph_report (id),
  CONSTRAINT fk_report_graph_evidence_chunk
    FOREIGN KEY (chunk_id) REFERENCES report_graph_chunk (id)
);

CREATE TABLE IF NOT EXISTS report_graph_assertion (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  subject_entity_id VARCHAR(32) NOT NULL,
  predicate_id VARCHAR(32) NOT NULL,
  object_entity_id VARCHAR(32) NULL,
  event_id VARCHAR(32) NULL,
  extraction_run_id VARCHAR(32) NOT NULL,
  report_version_id VARCHAR(32) NOT NULL,
  valid_from DATETIME NULL,
  valid_to DATETIME NULL,
  occurred_at DATETIME NULL,
  observed_at DATETIME NULL,
  reported_at DATETIME NULL,
  processed_at DATETIME NULL,
  lower_bound DATETIME NULL,
  upper_bound DATETIME NULL,
  time_granularity VARCHAR(24) NOT NULL,
  timezone VARCHAR(64) NOT NULL,
  time_raw_text VARCHAR(255) NOT NULL,
  time_inferred_by VARCHAR(64) NOT NULL,
  modality VARCHAR(24) NOT NULL,
  source_stance VARCHAR(32) NOT NULL,
  speaker_entity_id VARCHAR(32) NULL,
  reported_source VARCHAR(255) NOT NULL,
  certainty FLOAT NOT NULL,
  confidence FLOAT NOT NULL,
  credibility FLOAT NOT NULL,
  status VARCHAR(24) NOT NULL,
  evidence_count INTEGER NOT NULL,
  support_count INTEGER NOT NULL,
  contradict_count INTEGER NOT NULL,
  assertion_key VARCHAR(64) NOT NULL,
  fact_key VARCHAR(64) NOT NULL,
  relation_role_digest VARCHAR(64) NOT NULL,
  version INTEGER NOT NULL,
  revision_no INTEGER NOT NULL DEFAULT 1,
  validity_state VARCHAR(24) NOT NULL DEFAULT 'unknown',
  time_precision VARCHAR(24) NOT NULL DEFAULT 'unknown',
  asserted_at DATETIME NOT NULL,
  superseded_at DATETIME NULL,
  graph_sync_status VARCHAR(24) NOT NULL,
  deleted_at DATETIME NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_assertion_key
    UNIQUE (space_id, graph_id, assertion_key),
  CONSTRAINT fk_report_graph_assertion_subject
    FOREIGN KEY (subject_entity_id) REFERENCES report_graph_entity (id),
  CONSTRAINT fk_report_graph_assertion_predicate
    FOREIGN KEY (predicate_id) REFERENCES report_graph_predicate (id),
  CONSTRAINT fk_report_graph_assertion_object
    FOREIGN KEY (object_entity_id) REFERENCES report_graph_entity (id),
  CONSTRAINT fk_report_graph_assertion_event
    FOREIGN KEY (event_id) REFERENCES report_graph_event (id),
  CONSTRAINT fk_report_graph_assertion_run
    FOREIGN KEY (extraction_run_id) REFERENCES report_graph_extraction_run (id),
  CONSTRAINT fk_report_graph_assertion_version
    FOREIGN KEY (report_version_id) REFERENCES report_graph_report_version (id)
);

CREATE TABLE IF NOT EXISTS report_graph_assertion_role (
  id VARCHAR(32) NOT NULL,
  assertion_id VARCHAR(32) NOT NULL,
  role_name VARCHAR(64) NOT NULL,
  entity_id VARCHAR(32) NULL,
  value JSON NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_assertion_role UNIQUE (assertion_id, role_name, entity_id),
  CONSTRAINT fk_report_graph_assertion_role_assertion
    FOREIGN KEY (assertion_id) REFERENCES report_graph_assertion (id),
  CONSTRAINT fk_report_graph_assertion_role_entity
    FOREIGN KEY (entity_id) REFERENCES report_graph_entity (id)
);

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

CREATE TABLE IF NOT EXISTS report_graph_assertion_evidence (
  assertion_id VARCHAR(32) NOT NULL,
  evidence_id VARCHAR(32) NOT NULL,
  PRIMARY KEY (assertion_id, evidence_id),
  CONSTRAINT fk_report_graph_assertion_evidence_assertion
    FOREIGN KEY (assertion_id) REFERENCES report_graph_assertion (id),
  CONSTRAINT fk_report_graph_assertion_evidence_evidence
    FOREIGN KEY (evidence_id) REFERENCES report_graph_evidence (id)
);

CREATE TABLE IF NOT EXISTS report_graph_entity_mention_evidence (
  mention_id VARCHAR(32) NOT NULL,
  evidence_id VARCHAR(32) NOT NULL,
  PRIMARY KEY (mention_id, evidence_id),
  CONSTRAINT fk_report_graph_mention_evidence_mention
    FOREIGN KEY (mention_id) REFERENCES report_graph_entity_mention (id),
  CONSTRAINT fk_report_graph_mention_evidence_evidence
    FOREIGN KEY (evidence_id) REFERENCES report_graph_evidence (id)
);

CREATE TABLE IF NOT EXISTS report_graph_relation_mention_evidence (
  relation_mention_id VARCHAR(32) NOT NULL,
  evidence_id VARCHAR(32) NOT NULL,
  PRIMARY KEY (relation_mention_id, evidence_id),
  CONSTRAINT fk_report_graph_relation_evidence_relation
    FOREIGN KEY (relation_mention_id) REFERENCES report_graph_relation_mention (id),
  CONSTRAINT fk_report_graph_relation_evidence_evidence
    FOREIGN KEY (evidence_id) REFERENCES report_graph_evidence (id)
);

CREATE TABLE IF NOT EXISTS report_graph_assertion_relation_mention (
  assertion_id VARCHAR(32) NOT NULL,
  relation_mention_id VARCHAR(32) NOT NULL,
  PRIMARY KEY (assertion_id, relation_mention_id),
  CONSTRAINT fk_report_graph_assertion_relation_assertion
    FOREIGN KEY (assertion_id) REFERENCES report_graph_assertion (id),
  CONSTRAINT fk_report_graph_assertion_relation_relation
    FOREIGN KEY (relation_mention_id) REFERENCES report_graph_relation_mention (id)
);

CREATE TABLE IF NOT EXISTS report_graph_event_alignment (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  source_event_id VARCHAR(32) NOT NULL,
  target_event_id VARCHAR(32) NOT NULL,
  same_event BOOL NOT NULL,
  method VARCHAR(48) NOT NULL,
  score FLOAT NOT NULL,
  rationale TEXT NOT NULL,
  model_reason TEXT NOT NULL,
  review_status VARCHAR(24) NOT NULL,
  version INTEGER NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_event_alignment UNIQUE (source_event_id, target_event_id),
  CONSTRAINT fk_report_graph_event_alignment_source
    FOREIGN KEY (source_event_id) REFERENCES report_graph_event (id),
  CONSTRAINT fk_report_graph_event_alignment_target
    FOREIGN KEY (target_event_id) REFERENCES report_graph_event (id)
);

CREATE TABLE IF NOT EXISTS report_graph_event_alignment_evidence (
  alignment_id VARCHAR(32) NOT NULL,
  evidence_id VARCHAR(32) NOT NULL,
  PRIMARY KEY (alignment_id, evidence_id),
  CONSTRAINT fk_report_graph_event_alignment_evidence_alignment
    FOREIGN KEY (alignment_id) REFERENCES report_graph_event_alignment (id),
  CONSTRAINT fk_report_graph_event_alignment_evidence_evidence
    FOREIGN KEY (evidence_id) REFERENCES report_graph_evidence (id)
);

CREATE TABLE IF NOT EXISTS report_graph_entity_resolution_candidate (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  source_entity_id VARCHAR(32) NOT NULL,
  candidate_entity_id VARCHAR(32) NOT NULL,
  `rank` INTEGER NOT NULL,
  recall_source VARCHAR(64) NOT NULL,
  rule_score FLOAT NOT NULL,
  lexical_score FLOAT NOT NULL,
  bm25_score FLOAT NOT NULL,
  vector_score FLOAT NOT NULL,
  model_score FLOAT NOT NULL,
  total_score FLOAT NOT NULL,
  evidence_json JSON NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT fk_report_graph_resolution_candidate_source
    FOREIGN KEY (source_entity_id) REFERENCES report_graph_entity (id),
  CONSTRAINT fk_report_graph_resolution_candidate_target
    FOREIGN KEY (candidate_entity_id) REFERENCES report_graph_entity (id)
);

CREATE TABLE IF NOT EXISTS report_graph_entity_resolution_decision (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  source_entity_id VARCHAR(32) NOT NULL,
  selected_entity_id VARCHAR(32) NULL,
  decision VARCHAR(32) NOT NULL,
  confidence FLOAT NOT NULL,
  automatic BOOL NOT NULL,
  threshold_high FLOAT NOT NULL,
  threshold_medium FLOAT NOT NULL,
  rationale TEXT NOT NULL,
  model_reason TEXT NOT NULL,
  reviewer VARCHAR(128) NOT NULL,
  review_status VARCHAR(24) NOT NULL,
  version INTEGER NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT fk_report_graph_resolution_decision_source
    FOREIGN KEY (source_entity_id) REFERENCES report_graph_entity (id),
  CONSTRAINT fk_report_graph_resolution_decision_target
    FOREIGN KEY (selected_entity_id) REFERENCES report_graph_entity (id)
);

CREATE TABLE IF NOT EXISTS report_graph_entity_merge_history (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  source_entity_id VARCHAR(32) NOT NULL,
  target_entity_id VARCHAR(32) NOT NULL,
  reason TEXT NOT NULL,
  operator VARCHAR(128) NOT NULL,
  affected_relation_count INTEGER NOT NULL,
  before_snapshot JSON NOT NULL,
  after_snapshot JSON NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS report_graph_entity_split_history (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  source_entity_id VARCHAR(32) NOT NULL,
  new_entity_id VARCHAR(32) NOT NULL,
  mention_ids JSON NOT NULL,
  reason TEXT NOT NULL,
  operator VARCHAR(128) NOT NULL,
  affected_relation_count INTEGER NOT NULL,
  before_snapshot JSON NOT NULL,
  after_snapshot JSON NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS report_graph_review_decision (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  target_type VARCHAR(32) NOT NULL,
  target_id VARCHAR(32) NOT NULL,
  decision VARCHAR(48) NOT NULL,
  previous_status VARCHAR(24) NOT NULL,
  new_status VARCHAR(24) NOT NULL,
  reason TEXT NOT NULL,
  reviewer VARCHAR(128) NOT NULL,
  reviewed_at DATETIME NOT NULL,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS report_graph_outbox (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  projection_version VARCHAR(64) NOT NULL DEFAULT 'live',
  aggregate_type VARCHAR(32) NOT NULL,
  aggregate_id VARCHAR(32) NOT NULL,
  operation VARCHAR(24) NOT NULL,
  version INTEGER NOT NULL,
  payload JSON NOT NULL,
  payload_hash VARCHAR(64) NOT NULL,
  status VARCHAR(24) NOT NULL,
  retry_count INTEGER NOT NULL,
  next_retry_at DATETIME NULL,
  locked_by VARCHAR(128) NOT NULL,
  locked_at DATETIME NULL,
  last_error TEXT NOT NULL,
  created_at DATETIME NOT NULL,
  processed_at DATETIME NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_outbox_version
    UNIQUE (space_id, projection_version, aggregate_type, aggregate_id, version)
);

CREATE TABLE IF NOT EXISTS report_graph_sync_state (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  projection_version VARCHAR(64) NOT NULL DEFAULT 'live',
  aggregate_type VARCHAR(32) NOT NULL,
  aggregate_id VARCHAR(32) NOT NULL,
  synced_version INTEGER NOT NULL,
  payload_hash VARCHAR(64) NOT NULL,
  status VARCHAR(24) NOT NULL,
  last_error TEXT NOT NULL,
  synced_at DATETIME NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_sync_aggregate
    UNIQUE (space_id, projection_version, aggregate_type, aggregate_id)
);

CREATE TABLE IF NOT EXISTS report_graph_dead_letter (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  projection_version VARCHAR(64) NOT NULL DEFAULT 'live',
  outbox_id VARCHAR(32) NOT NULL,
  aggregate_type VARCHAR(32) NOT NULL,
  aggregate_id VARCHAR(32) NOT NULL,
  version INTEGER NOT NULL,
  payload JSON NOT NULL,
  error TEXT NOT NULL,
  retry_count INTEGER NOT NULL,
  replayed BOOL NOT NULL,
  created_at DATETIME NOT NULL,
  replayed_at DATETIME NULL,
  PRIMARY KEY (id),
  UNIQUE (outbox_id),
  CONSTRAINT fk_report_graph_dead_letter_outbox
    FOREIGN KEY (outbox_id) REFERENCES report_graph_outbox (id)
);

CREATE TABLE IF NOT EXISTS report_graph_projection_version (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  version VARCHAR(64) NOT NULL,
  storage_version VARCHAR(64) NOT NULL,
  resource_id VARCHAR(160) NOT NULL,
  status VARCHAR(24) NOT NULL,
  summary JSON NOT NULL,
  error TEXT NOT NULL,
  started_at DATETIME NOT NULL,
  activated_at DATETIME NULL,
  finished_at DATETIME NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_projection_space_graph_version
    UNIQUE (space_id, graph_id, version),
  CONSTRAINT uq_report_graph_projection_storage_version
    UNIQUE (space_id, storage_version)
);

CREATE TABLE IF NOT EXISTS report_graph_term_lexicon (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  surface_form VARCHAR(500) NOT NULL,
  canonical_meaning VARCHAR(500) NOT NULL,
  entity_type VARCHAR(32) NOT NULL,
  aliases JSON NOT NULL,
  abbreviations JSON NOT NULL,
  phonetic_keys JSON NOT NULL,
  scope VARCHAR(64) NOT NULL,
  valid_from DATETIME NULL,
  valid_to DATETIME NULL,
  confidence FLOAT NOT NULL,
  examples JSON NOT NULL,
  negative_examples JSON NOT NULL,
  review_status VARCHAR(24) NOT NULL,
  version INTEGER NOT NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_term_version
    UNIQUE (space_id, surface_form, scope, version)
);

CREATE TABLE IF NOT EXISTS report_graph_rule_profile (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  name VARCHAR(255) NOT NULL,
  file_name VARCHAR(255) NOT NULL,
  media_type VARCHAR(120) NOT NULL,
  checksum VARCHAR(64) NOT NULL,
  content TEXT NOT NULL,
  version INTEGER NOT NULL,
  active BOOL NOT NULL,
  priority INTEGER NOT NULL,
  created_by VARCHAR(128) NOT NULL,
  metadata_json JSON NOT NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_rule_profile_checksum
    UNIQUE (space_id, checksum)
);

CREATE TABLE IF NOT EXISTS report_graph_derived_state (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  subject_entity_id VARCHAR(32) NOT NULL,
  state_type VARCHAR(120) NOT NULL,
  title VARCHAR(240) NOT NULL,
  derivation_key VARCHAR(64) NOT NULL,
  status VARCHAR(24) NOT NULL,
  review_status VARCHAR(24) NOT NULL,
  confidence FLOAT NOT NULL,
  valid_from DATETIME NULL,
  valid_to DATETIME NULL,
  expires_at DATETIME NULL,
  rule_profile_id VARCHAR(32) NOT NULL,
  rule_version VARCHAR(120) NOT NULL,
  rule_checksum VARCHAR(64) NOT NULL,
  input_fact_ids JSON NOT NULL,
  input_fact_versions JSON NOT NULL,
  evidence_ids JSON NOT NULL,
  explanation TEXT NOT NULL,
  calculated_at DATETIME NOT NULL,
  deleted_at DATETIME NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_derived_state_key
    UNIQUE (space_id, graph_id, derivation_key),
  CONSTRAINT fk_report_graph_derived_state_subject
    FOREIGN KEY (subject_entity_id) REFERENCES report_graph_entity (id)
);

CREATE TABLE IF NOT EXISTS report_graph_acl (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  report_id VARCHAR(32) NOT NULL,
  subject VARCHAR(128) NOT NULL,
  can_view BOOL NOT NULL,
  can_review BOOL NOT NULL,
  can_export BOOL NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uq_report_graph_acl_subject UNIQUE (report_id, subject),
  CONSTRAINT fk_report_graph_acl_report
    FOREIGN KEY (report_id) REFERENCES report_graph_report (id)
);

CREATE TABLE IF NOT EXISTS report_graph_audit_log (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  actor VARCHAR(128) NOT NULL,
  action VARCHAR(64) NOT NULL,
  target_type VARCHAR(32) NOT NULL,
  target_id VARCHAR(32) NOT NULL,
  detail JSON NOT NULL,
  trace_id VARCHAR(128) NOT NULL,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS report_graph_hard_case (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  report_id VARCHAR(32) NULL,
  target_type VARCHAR(32) NOT NULL,
  target_id VARCHAR(32) NOT NULL,
  reason TEXT NOT NULL,
  notes TEXT NOT NULL,
  tags JSON NOT NULL,
  status VARCHAR(24) NOT NULL,
  created_by VARCHAR(128) NOT NULL,
  created_at DATETIME NOT NULL,
  resolved_at DATETIME NULL,
  PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS ix_report_graph_report_space_status
  ON report_graph_report (space_id, parse_status);
CREATE INDEX IF NOT EXISTS ix_report_graph_report_space_issued
  ON report_graph_report (space_id, issued_at);

CREATE INDEX IF NOT EXISTS ix_report_graph_collection_space_status
  ON report_graph_collection (space_id, status);
CREATE INDEX IF NOT EXISTS ix_report_graph_collection_space_lifecycle
  ON report_graph_collection (space_id, lifecycle_status);

CREATE INDEX IF NOT EXISTS ix_report_graph_collection_version_graph
  ON report_graph_collection_version (space_id, graph_id, created_at);

CREATE INDEX IF NOT EXISTS ix_report_graph_report_graph_id
  ON report_graph_report (graph_id);

CREATE INDEX IF NOT EXISTS ix_report_graph_report_document_key
  ON report_graph_report (space_id, graph_id, owner_subject, document_key);

CREATE INDEX IF NOT EXISTS ix_report_graph_report_version_status
  ON report_graph_report_version (report_id, status);
CREATE INDEX IF NOT EXISTS ix_report_graph_run_space_status
  ON report_graph_extraction_run (space_id, status);
CREATE INDEX IF NOT EXISTS ix_report_graph_chunk_hash
  ON report_graph_chunk (text_hash);
CREATE INDEX IF NOT EXISTS ix_report_graph_entity_space_type
  ON report_graph_entity (space_id, entity_type);
CREATE INDEX IF NOT EXISTS ix_report_graph_entity_space_status
  ON report_graph_entity (space_id, status);
CREATE INDEX IF NOT EXISTS ix_report_graph_entity_space_manual
  ON report_graph_entity (space_id, graph_id, is_manual);
CREATE INDEX IF NOT EXISTS ix_report_graph_alias_lookup
  ON report_graph_entity_alias (space_id, alias);
CREATE INDEX IF NOT EXISTS ix_report_graph_mention_space_entity
  ON report_graph_entity_mention (space_id, entity_id);
CREATE INDEX IF NOT EXISTS ix_report_graph_assertion_space_status
  ON report_graph_assertion (space_id, status);
CREATE INDEX IF NOT EXISTS ix_report_graph_assertion_space_time
  ON report_graph_assertion (space_id, occurred_at);
CREATE INDEX IF NOT EXISTS ix_report_graph_assertion_subject
  ON report_graph_assertion (space_id, subject_entity_id);
CREATE INDEX IF NOT EXISTS ix_report_graph_assertion_object
  ON report_graph_assertion (space_id, object_entity_id);
CREATE INDEX IF NOT EXISTS ix_report_graph_assertion_fact_key
  ON report_graph_assertion (space_id, graph_id, fact_key);
CREATE INDEX IF NOT EXISTS ix_report_graph_event_space_time
  ON report_graph_event (space_id, time_start);

CREATE INDEX IF NOT EXISTS ix_report_graph_fact_revision_target
  ON report_graph_fact_revision
  (space_id, target_type, target_id, asserted_at);

CREATE INDEX IF NOT EXISTS ix_report_graph_fact_revision_asserted
  ON report_graph_fact_revision (space_id, asserted_at, superseded_at);
CREATE INDEX IF NOT EXISTS ix_report_graph_outbox_due
  ON report_graph_outbox (status, next_retry_at);
CREATE INDEX IF NOT EXISTS ix_report_graph_audit_space_action
  ON report_graph_audit_log (space_id, action);
CREATE INDEX IF NOT EXISTS ix_report_graph_review_target
  ON report_graph_review_decision (space_id, target_type, target_id);
CREATE INDEX IF NOT EXISTS ix_report_graph_hard_case_space_status
  ON report_graph_hard_case (space_id, status);
CREATE INDEX IF NOT EXISTS ix_report_graph_term_lookup
  ON report_graph_term_lexicon (space_id, surface_form, scope);
CREATE INDEX IF NOT EXISTS ix_report_graph_rule_profile_space_active
  ON report_graph_rule_profile (space_id, active);
CREATE INDEX IF NOT EXISTS ix_report_graph_relation_lexicon_lookup
  ON report_graph_relation_lexicon (space_id, surface_form, scope);
CREATE INDEX IF NOT EXISTS ix_report_graph_derived_state_graph_status
  ON report_graph_derived_state (space_id, graph_id, status, calculated_at);
CREATE INDEX IF NOT EXISTS ix_report_graph_mention_report
  ON report_graph_entity_mention (report_id, entity_id);
CREATE INDEX IF NOT EXISTS ix_report_graph_assertion_graph_status_confidence
  ON report_graph_assertion (space_id, graph_id, status, confidence);
CREATE INDEX IF NOT EXISTS ix_report_graph_outbox_graph_status
  ON report_graph_outbox (space_id, graph_id, status, next_retry_at);

CREATE TABLE IF NOT EXISTS report_graph_projection_sync_history (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  projection_version VARCHAR(64) NOT NULL DEFAULT 'live',
  `trigger` VARCHAR(64) NOT NULL DEFAULT 'manual',
  batch_key VARCHAR(128) NOT NULL DEFAULT '',
  run_ids JSON NOT NULL,
  status VARCHAR(24) NOT NULL DEFAULT 'running',
  processed INTEGER NOT NULL DEFAULT 0,
  succeeded INTEGER NOT NULL DEFAULT 0,
  skipped INTEGER NOT NULL DEFAULT 0,
  failed INTEGER NOT NULL DEFAULT 0,
  dead_lettered INTEGER NOT NULL DEFAULT 0,
  deferred INTEGER NOT NULL DEFAULT 0,
  reason VARCHAR(160) NOT NULL DEFAULT '',
  error_message TEXT NOT NULL,
  created_at DATETIME NOT NULL,
  started_at DATETIME NULL,
  finished_at DATETIME NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS report_graph_export_task (
  id VARCHAR(32) NOT NULL,
  space_id VARCHAR(64) NOT NULL,
  graph_id VARCHAR(32) NOT NULL DEFAULT 'default',
  report_ids JSON NOT NULL,
  version_mode VARCHAR(24) NOT NULL DEFAULT 'current',
  version_ids JSON NOT NULL,
  export_format VARCHAR(24) NOT NULL DEFAULT 'zip',
  options JSON NOT NULL,
  filters JSON NOT NULL,
  status VARCHAR(24) NOT NULL DEFAULT 'queued',
  progress INTEGER NOT NULL DEFAULT 0,
  report_count INTEGER NOT NULL DEFAULT 0,
  exported_report_count INTEGER NOT NULL DEFAULT 0,
  file_name VARCHAR(255) NOT NULL DEFAULT '',
  file_path TEXT NOT NULL,
  file_size INTEGER NOT NULL DEFAULT 0,
  error_message TEXT NOT NULL,
  cancel_requested BOOL NOT NULL DEFAULT FALSE,
  retry_count INTEGER NOT NULL DEFAULT 0,
  created_by VARCHAR(128) NOT NULL DEFAULT '',
  created_at DATETIME NOT NULL,
  started_at DATETIME NULL,
  finished_at DATETIME NULL,
  expires_at DATETIME NULL,
  PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS ix_report_graph_projection_sync_history_space_id
  ON report_graph_projection_sync_history (space_id);
CREATE INDEX IF NOT EXISTS ix_report_graph_projection_sync_history_graph_id
  ON report_graph_projection_sync_history (graph_id);
CREATE INDEX IF NOT EXISTS ix_report_graph_projection_sync_history_batch_key
  ON report_graph_projection_sync_history (batch_key);
CREATE INDEX IF NOT EXISTS ix_report_graph_projection_sync_history_status
  ON report_graph_projection_sync_history (status);
CREATE INDEX IF NOT EXISTS ix_report_graph_projection_sync_history_created_at
  ON report_graph_projection_sync_history (created_at);
CREATE INDEX IF NOT EXISTS ix_report_graph_projection_sync_history_graph
  ON report_graph_projection_sync_history (space_id, graph_id, created_at);

CREATE INDEX IF NOT EXISTS ix_report_graph_export_space_status
  ON report_graph_export_task (space_id, status);
CREATE INDEX IF NOT EXISTS ix_report_graph_export_task_space_id
  ON report_graph_export_task (space_id);
CREATE INDEX IF NOT EXISTS ix_report_graph_export_task_graph_id
  ON report_graph_export_task (graph_id);
CREATE INDEX IF NOT EXISTS ix_report_graph_export_task_status
  ON report_graph_export_task (status);
CREATE INDEX IF NOT EXISTS ix_report_graph_export_task_created_at
  ON report_graph_export_task (created_at);
CREATE INDEX IF NOT EXISTS ix_report_graph_export_task_expires_at
  ON report_graph_export_task (expires_at);
