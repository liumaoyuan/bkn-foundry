-- Copyright 2026 openbkn.ai
--
-- Licensed under the Apache License, Version 2.0.
-- See the LICENSE file in the project root for details.

USE openbkn;

-- 规则定义：绑定对象类，条件树兼容 common/condition 的 CondCfg JSON。
-- f_rule_version 在每次编辑后自增，执行记录与预警都保存生成时的版本快照，
-- 因此修改规则不会改写历史评估结果。
CREATE TABLE IF NOT EXISTS t_rule_definition (
  f_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '规则ID',
  f_name VARCHAR(40) NOT NULL DEFAULT '' COMMENT '规则名称',
  f_comment TEXT NOT NULL COMMENT '描述',
  f_tags VARCHAR(255) DEFAULT NULL COMMENT '标签',
  f_icon VARCHAR(255) NOT NULL DEFAULT '' COMMENT '图标',
  f_color VARCHAR(40) NOT NULL DEFAULT '' COMMENT '颜色',
  f_kn_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '业务知识网络ID',
  f_branch VARCHAR(40) NOT NULL DEFAULT '' COMMENT '分支',
  f_object_type_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '绑定的对象类ID',
  f_risk_type_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '预警分类，关联t_risk_type',
  f_trigger_condition TEXT DEFAULT NULL COMMENT '自然语言触发条件',
  f_condition LONGTEXT DEFAULT NULL COMMENT '结构化条件树 JSON，兼容 common/condition CondCfg',
  f_conclusion_type VARCHAR(32) NOT NULL DEFAULT 'alert' COMMENT '结论类型 alert|enum',
  f_enum_options LONGTEXT DEFAULT NULL COMMENT '枚举结论候选值 JSON',
  f_branches LONGTEXT DEFAULT NULL COMMENT '枚举结论有序分支 JSON',
  f_default_result VARCHAR(64) NOT NULL DEFAULT '' COMMENT '枚举结论默认值',
  f_action_config LONGTEXT DEFAULT NULL COMMENT '非alert结论动作配置 JSON（预留）',
  f_title_template VARCHAR(255) NOT NULL DEFAULT '' COMMENT '预警标题模板，支持 {{property}} 占位',
  f_message_template TEXT DEFAULT NULL COMMENT '预警正文模板，支持 {{property}} 占位',
  f_level VARCHAR(32) NOT NULL DEFAULT 'medium' COMMENT '预警等级 low|medium|high|critical',
  f_status VARCHAR(20) NOT NULL DEFAULT 'draft' COMMENT '状态 draft|enabled|disabled',
  f_rule_version INT NOT NULL DEFAULT 1 COMMENT '规则版本，每次编辑自增',
  f_creator VARCHAR(40) NOT NULL DEFAULT '' COMMENT '创建者id',
  f_creator_type VARCHAR(20) NOT NULL DEFAULT '' COMMENT '创建者类型',
  f_create_time BIGINT(20) NOT NULL DEFAULT 0 COMMENT '创建时间',
  f_updater VARCHAR(40) NOT NULL DEFAULT '' COMMENT '更新者id',
  f_updater_type VARCHAR(20) NOT NULL DEFAULT '' COMMENT '更新者类型',
  f_update_time BIGINT(20) NOT NULL DEFAULT 0 COMMENT '更新时间',
  PRIMARY KEY (f_kn_id, f_branch, f_id),
  UNIQUE KEY uk_rule_definition_name (f_kn_id, f_branch, f_name),
  KEY idx_rule_definition_object_type (f_kn_id, f_branch, f_object_type_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin COMMENT = '规则定义';

-- 规则执行记录：每次 execute 把命中的实例逐一落一行。
-- UNIQUE 约束保证 (规则版本, 实例, 评估刻度) 的重复执行幂等。
CREATE TABLE IF NOT EXISTS t_rule_execution (
  f_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '执行记录ID',
  f_kn_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '业务知识网络ID',
  f_branch VARCHAR(40) NOT NULL DEFAULT '' COMMENT '分支',
  f_batch_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '同一次执行的批次ID',
  f_rule_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '规则ID',
  f_rule_version INT NOT NULL DEFAULT 0 COMMENT '规则版本快照',
  f_instance_id VARCHAR(255) NOT NULL DEFAULT '' COMMENT '对象实例标识',
  f_evaluation_time BIGINT(20) NOT NULL DEFAULT 0 COMMENT '评估刻度（Unix毫秒）',
  f_trigger_source VARCHAR(20) NOT NULL DEFAULT 'manual' COMMENT '触发来源 manual|schedule',
  f_matched TINYINT(1) NOT NULL DEFAULT 0 COMMENT '是否命中',
  f_result VARCHAR(64) NOT NULL DEFAULT '' COMMENT '枚举结果值',
  f_result_label VARCHAR(128) NOT NULL DEFAULT '' COMMENT '枚举结果展示名快照',
  f_branch_index INT NOT NULL DEFAULT -1 COMMENT '命中的分支序号，-1表示默认值或通知规则',
  f_status VARCHAR(20) NOT NULL DEFAULT 'running' COMMENT '状态 running|succeeded|failed|skipped',
  f_error_message TEXT DEFAULT NULL COMMENT '失败原因',
  f_trace LONGTEXT DEFAULT NULL COMMENT '逐谓词执行明细 JSON（预留）',
  f_creator VARCHAR(40) NOT NULL DEFAULT '' COMMENT '创建者id',
  f_creator_type VARCHAR(20) NOT NULL DEFAULT '' COMMENT '创建者类型',
  f_create_time BIGINT(20) NOT NULL DEFAULT 0 COMMENT '创建时间',
  f_updater VARCHAR(40) NOT NULL DEFAULT '' COMMENT '更新者id',
  f_updater_type VARCHAR(20) NOT NULL DEFAULT '' COMMENT '更新者类型',
  f_update_time BIGINT(20) NOT NULL DEFAULT 0 COMMENT '更新时间',
  PRIMARY KEY (f_kn_id, f_branch, f_id),
  UNIQUE KEY uk_rule_execution (f_kn_id, f_branch, f_rule_id, f_rule_version, f_instance_id, f_evaluation_time),
  KEY idx_rule_execution_batch (f_kn_id, f_branch, f_batch_id),
  KEY idx_rule_execution_rule (f_kn_id, f_branch, f_rule_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin COMMENT = '规则执行记录';

-- 规则预警：规则命中实例后产出，按 (规则版本, 实例, 预警时间) 幂等去重。
CREATE TABLE IF NOT EXISTS t_rule_alert (
  f_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '预警ID',
  f_kn_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '业务知识网络ID',
  f_branch VARCHAR(40) NOT NULL DEFAULT '' COMMENT '分支',
  f_rule_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '规则ID',
  f_rule_version INT NOT NULL DEFAULT 0 COMMENT '规则版本快照',
  f_execution_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '产生该预警的执行记录ID',
  f_object_type_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '对象类ID',
  f_instance_id VARCHAR(255) NOT NULL DEFAULT '' COMMENT '对象实例标识',
  f_instance_display VARCHAR(255) NOT NULL DEFAULT '' COMMENT '实例展示名快照',
  f_risk_type_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '预警分类ID',
  f_level VARCHAR(32) NOT NULL DEFAULT 'medium' COMMENT '预警等级',
  f_title VARCHAR(255) NOT NULL DEFAULT '' COMMENT '预警标题',
  f_message TEXT DEFAULT NULL COMMENT '预警正文',
  f_alert_time BIGINT(20) NOT NULL DEFAULT 0 COMMENT '预警时间（Unix毫秒）',
  f_status VARCHAR(20) NOT NULL DEFAULT 'new' COMMENT '状态 new|confirmed|ignored',
  f_longitude DOUBLE DEFAULT NULL COMMENT '经度（预留）',
  f_latitude DOUBLE DEFAULT NULL COMMENT '纬度（预留）',
  f_creator VARCHAR(40) NOT NULL DEFAULT '' COMMENT '创建者id',
  f_creator_type VARCHAR(20) NOT NULL DEFAULT '' COMMENT '创建者类型',
  f_create_time BIGINT(20) NOT NULL DEFAULT 0 COMMENT '创建时间',
  f_updater VARCHAR(40) NOT NULL DEFAULT '' COMMENT '更新者id',
  f_updater_type VARCHAR(20) NOT NULL DEFAULT '' COMMENT '更新者类型',
  f_update_time BIGINT(20) NOT NULL DEFAULT 0 COMMENT '更新时间',
  PRIMARY KEY (f_kn_id, f_branch, f_id),
  UNIQUE KEY uk_rule_alert (f_kn_id, f_branch, f_rule_id, f_rule_version, f_instance_id, f_alert_time),
  KEY idx_rule_alert_status (f_kn_id, f_branch, f_status),
  KEY idx_rule_alert_object_type (f_kn_id, f_branch, f_object_type_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin COMMENT = '规则预警';
