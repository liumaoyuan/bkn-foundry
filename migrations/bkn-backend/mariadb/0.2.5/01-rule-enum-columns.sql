-- Copyright 2026 openbkn.ai
--
-- Licensed under the Apache License, Version 2.0.
-- See the LICENSE file in the project root for details.

USE openbkn;

-- Environments installed from the original 0.2.4 snapshot already have the rule tables without the
-- enum conclusion columns. Add them idempotently so a re-run through data-migrator is safe.
ALTER TABLE t_rule_definition
  ADD COLUMN IF NOT EXISTS f_enum_options LONGTEXT DEFAULT NULL COMMENT '枚举结论候选值 JSON' AFTER f_conclusion_type,
  ADD COLUMN IF NOT EXISTS f_branches LONGTEXT DEFAULT NULL COMMENT '枚举结论有序分支 JSON' AFTER f_enum_options,
  ADD COLUMN IF NOT EXISTS f_default_result VARCHAR(64) NOT NULL DEFAULT '' COMMENT '枚举结论默认值' AFTER f_branches,
  DROP COLUMN IF EXISTS f_rule_category;

ALTER TABLE t_rule_execution
  ADD COLUMN IF NOT EXISTS f_result VARCHAR(64) NOT NULL DEFAULT '' COMMENT '枚举结果值' AFTER f_matched,
  ADD COLUMN IF NOT EXISTS f_result_label VARCHAR(128) NOT NULL DEFAULT '' COMMENT '枚举结果展示名快照' AFTER f_result,
  ADD COLUMN IF NOT EXISTS f_branch_index INT NOT NULL DEFAULT -1 COMMENT '命中的分支序号，-1表示默认值或通知规则' AFTER f_result_label;
