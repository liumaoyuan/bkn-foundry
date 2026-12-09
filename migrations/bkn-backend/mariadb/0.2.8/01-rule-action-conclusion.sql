-- Copyright 2026 openbkn.ai
--
-- Licensed under the Apache License, Version 2.0.
-- See the LICENSE file in the project root for details.

USE openbkn;

-- IRREVERSIBLE: rules no longer bind one object type or return an enum conclusion. Every existing
-- rule row uses the retired model and cannot be mapped to the new one, so all rule data is deleted.
-- Back up t_rule_definition before running this migration when the old rules must be retained.
DELETE FROM t_rule_definition;

ALTER TABLE t_rule_definition
  DROP INDEX IF EXISTS idx_rule_definition_object_type,
  DROP COLUMN IF EXISTS f_object_type_id,
  DROP COLUMN IF EXISTS f_condition,
  DROP COLUMN IF EXISTS f_enum_options,
  DROP COLUMN IF EXISTS f_default_result,
  DROP COLUMN IF EXISTS f_action_config,
  DROP COLUMN IF EXISTS f_title_template,
  DROP COLUMN IF EXISTS f_message_template,
  DROP COLUMN IF EXISTS f_trigger_condition,
  MODIFY COLUMN f_conclusion_type VARCHAR(32) NOT NULL DEFAULT 'action'
    COMMENT '结论类型，固定 action',
  MODIFY COLUMN f_branches LONGTEXT DEFAULT NULL
    COMMENT '有序分支 JSON：object_type_id（主体锚点）+ condition（叶子含对象类/关系/方向）+ action';
