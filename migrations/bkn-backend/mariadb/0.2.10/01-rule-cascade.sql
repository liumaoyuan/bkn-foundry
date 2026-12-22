-- Copyright 2026 openbkn.ai
--
-- Licensed under the Apache License, Version 2.0.
-- See the LICENSE file in the project root for details.

USE openbkn;

ALTER TABLE t_rule_trigger_outbox
  ADD COLUMN IF NOT EXISTS f_chain_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT 'Root trigger ID',
  ADD COLUMN IF NOT EXISTS f_parent_run_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT 'Parent rule run ID',
  ADD COLUMN IF NOT EXISTS f_depth INT NOT NULL DEFAULT 1 COMMENT 'Rule depth (root is 1)',
  ADD INDEX IF NOT EXISTS idx_rule_trigger_chain (f_chain_id, f_status);

ALTER TABLE t_rule_run_log
  ADD COLUMN IF NOT EXISTS f_chain_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT 'Root trigger ID',
  ADD COLUMN IF NOT EXISTS f_parent_run_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT 'Parent rule run ID',
  ADD COLUMN IF NOT EXISTS f_depth INT NOT NULL DEFAULT 1 COMMENT 'Rule depth (root is 1)',
  ADD COLUMN IF NOT EXISTS f_action_key BINARY(32) DEFAULT NULL COMMENT 'Claimed only for matched actions',
  ADD COLUMN IF NOT EXISTS f_skip_reason VARCHAR(64) NOT NULL DEFAULT '',
  ADD UNIQUE INDEX IF NOT EXISTS uk_rule_chain_action (f_action_key),
  ADD INDEX IF NOT EXISTS idx_rule_log_chain (f_kn_id, f_branch, f_chain_id, f_create_time);
