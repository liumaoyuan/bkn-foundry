-- Copyright openbkn.ai
-- Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt.
--
-- Multisource routing and persistent Agent batch structures. Apply after
-- 20261204_data_reliability.sql to every existing data-space schema.

ALTER TABLE auto_scan_jobs
    MODIFY COLUMN dataset_id VARCHAR(32) NULL,
    ADD COLUMN routing_mode VARCHAR(24) NOT NULL DEFAULT 'single';

CREATE TABLE IF NOT EXISTS data_source_routes (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    source_id VARCHAR(32) NOT NULL,
    `match` JSON NOT NULL,
    signature VARCHAR(255) NOT NULL,
    target_dataset_id VARCHAR(32) NOT NULL,
    template_code VARCHAR(64) NOT NULL DEFAULT 'auto',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    CONSTRAINT uq_source_route_signature UNIQUE (source_id, signature),
    CONSTRAINT fk_source_route_source
        FOREIGN KEY (source_id) REFERENCES data_sources(id),
    CONSTRAINT fk_source_route_dataset
        FOREIGN KEY (target_dataset_id) REFERENCES datasets(id),
    INDEX ix_data_source_routes_source_id (source_id),
    INDEX ix_data_source_routes_target_dataset_id (target_dataset_id),
    INDEX ix_data_source_routes_enabled (enabled)
);

CREATE TABLE IF NOT EXISTS agent_batch_plans (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    session_id VARCHAR(32) NOT NULL,
    data_space_id VARCHAR(64) NOT NULL,
    status VARCHAR(24) NOT NULL DEFAULT 'draft',
    created_by VARCHAR(128) NOT NULL DEFAULT '',
    summary JSON NOT NULL,
    warnings JSON NOT NULL,
    approved_at DATETIME NULL,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    CONSTRAINT fk_agent_batch_plan_session
        FOREIGN KEY (session_id) REFERENCES agent_sessions(id),
    INDEX ix_agent_batch_plans_session_id (session_id),
    INDEX ix_agent_batch_plans_status (status),
    INDEX ix_agent_batch_plans_created_at (created_at)
);

CREATE TABLE IF NOT EXISTS agent_batch_groups (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    plan_id VARCHAR(32) NOT NULL,
    data_type_group VARCHAR(32) NOT NULL,
    file_types JSON NOT NULL,
    attachment_ids JSON NOT NULL,
    template_code VARCHAR(64) NOT NULL,
    target_dataset_id VARCHAR(32) NULL,
    target_dataset_name VARCHAR(120) NOT NULL DEFAULT '',
    dataset_action VARCHAR(40) NOT NULL DEFAULT 'use_existing',
    dataset_create_spec JSON NOT NULL,
    status VARCHAR(24) NOT NULL DEFAULT 'pending',
    created_at DATETIME NOT NULL,
    CONSTRAINT fk_agent_batch_group_plan
        FOREIGN KEY (plan_id) REFERENCES agent_batch_plans(id),
    INDEX ix_agent_batch_groups_plan_id (plan_id),
    INDEX ix_agent_batch_groups_status (status)
);

CREATE TABLE IF NOT EXISTS agent_batch_items (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    plan_id VARCHAR(32) NOT NULL,
    group_id VARCHAR(32) NOT NULL,
    source_kind VARCHAR(24) NOT NULL DEFAULT 'attachment',
    attachment_id VARCHAR(64) NOT NULL DEFAULT '',
    file_path TEXT NOT NULL,
    filename VARCHAR(255) NOT NULL,
    file_type VARCHAR(32) NOT NULL DEFAULT 'unknown',
    template_code VARCHAR(64) NOT NULL,
    target_dataset_id VARCHAR(32) NULL,
    target_dataset_name VARCHAR(120) NOT NULL DEFAULT '',
    target_source VARCHAR(32) NOT NULL DEFAULT 'existing',
    dataset_action VARCHAR(40) NOT NULL DEFAULT 'use_existing',
    dataset_create_spec JSON NOT NULL,
    sheet_names JSON NOT NULL,
    status VARCHAR(24) NOT NULL DEFAULT 'queued',
    error TEXT NOT NULL,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    CONSTRAINT fk_agent_batch_item_plan
        FOREIGN KEY (plan_id) REFERENCES agent_batch_plans(id),
    CONSTRAINT fk_agent_batch_item_group
        FOREIGN KEY (group_id) REFERENCES agent_batch_groups(id),
    INDEX ix_agent_batch_items_plan_id (plan_id),
    INDEX ix_agent_batch_items_group_id (group_id),
    INDEX ix_agent_batch_items_status (status)
);

CREATE TABLE IF NOT EXISTS agent_batch_runs (
    id VARCHAR(32) NOT NULL PRIMARY KEY,
    item_id VARCHAR(32) NOT NULL,
    run_id VARCHAR(32) NOT NULL,
    dataset_id VARCHAR(32) NOT NULL,
    sheet_name VARCHAR(160) NOT NULL DEFAULT '',
    status VARCHAR(24) NOT NULL DEFAULT 'queued',
    inserted_count INTEGER NOT NULL DEFAULT 0,
    updated_count INTEGER NOT NULL DEFAULT 0,
    duplicate_count INTEGER NOT NULL DEFAULT 0,
    error TEXT NOT NULL,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    CONSTRAINT uq_agent_batch_item_run UNIQUE (item_id, run_id),
    CONSTRAINT fk_agent_batch_run_item
        FOREIGN KEY (item_id) REFERENCES agent_batch_items(id),
    CONSTRAINT fk_agent_batch_run_ingestion
        FOREIGN KEY (run_id) REFERENCES ingestion_runs(id),
    CONSTRAINT fk_agent_batch_run_dataset
        FOREIGN KEY (dataset_id) REFERENCES datasets(id),
    INDEX ix_agent_batch_runs_item_id (item_id),
    INDEX ix_agent_batch_runs_run_id (run_id),
    INDEX ix_agent_batch_runs_dataset_id (dataset_id),
    INDEX ix_agent_batch_runs_status (status)
);
