-- Copyright 2026 openbkn.ai
--
-- Licensed under the Apache License, Version 2.0.
-- See the LICENSE file in the project root for details.

USE openbkn;

-- 实例写触发的规则运行队列：对象实例创建、更新成功后写入一行，
-- 后台 worker 认领后执行分支主体为该对象类的已启用规则。
-- 触发器与运行日志分表保存，触发事件成功或彻底失败后保留一段可观测时间。
CREATE TABLE IF NOT EXISTS t_rule_trigger_outbox (
  f_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '触发事件ID',
  f_kn_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '业务知识网络ID',
  f_branch VARCHAR(40) NOT NULL DEFAULT '' COMMENT '分支',
  f_object_type_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '被写入的对象类ID',
  f_event VARCHAR(20) NOT NULL DEFAULT '' COMMENT '实例写事件 create|update',
  f_instance_identity LONGTEXT DEFAULT NULL COMMENT '实例主键值 JSON',
  f_account_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '触发账号ID',
  f_account_type VARCHAR(20) NOT NULL DEFAULT '' COMMENT '触发账号类型',
  f_status VARCHAR(20) NOT NULL DEFAULT 'pending' COMMENT '状态 pending|processing|succeeded|failed',
  f_attempt_count INT NOT NULL DEFAULT 0 COMMENT '已认领次数',
  f_next_retry_at BIGINT(20) NOT NULL DEFAULT 0 COMMENT '下次可处理时间（毫秒）',
  f_lease_owner VARCHAR(255) NOT NULL DEFAULT '' COMMENT '租约持有者',
  f_lease_until BIGINT(20) NOT NULL DEFAULT 0 COMMENT '租约到期时间（毫秒）',
  f_last_error TEXT NOT NULL COMMENT '最后一次错误',
  f_create_time BIGINT(20) NOT NULL DEFAULT 0 COMMENT '创建时间',
  f_update_time BIGINT(20) NOT NULL DEFAULT 0 COMMENT '更新时间',
  PRIMARY KEY (f_id),
  KEY idx_rule_trigger_due (f_status, f_next_retry_at, f_lease_until)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin COMMENT = '实例写触发的规则运行队列';

-- 规则运行日志：一次实例写触发的每条规则一行。
-- uk_rule_run_log_trigger_rule 让 worker 重试时跳过已处理的规则，避免动作重复执行。
CREATE TABLE IF NOT EXISTS t_rule_run_log (
  f_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '运行日志ID',
  f_kn_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '业务知识网络ID',
  f_branch VARCHAR(40) NOT NULL DEFAULT '' COMMENT '分支',
  f_trigger_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '触发事件ID',
  f_rule_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '规则ID',
  f_rule_name VARCHAR(40) NOT NULL DEFAULT '' COMMENT '规则名称快照',
  f_rule_version INT NOT NULL DEFAULT 0 COMMENT '规则版本快照',
  f_trigger_source VARCHAR(32) NOT NULL DEFAULT '' COMMENT '触发来源 instance_crud',
  f_trigger_event VARCHAR(20) NOT NULL DEFAULT '' COMMENT '实例写事件 create|update',
  f_object_type_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '对象类ID',
  f_instance_id VARCHAR(512) NOT NULL DEFAULT '' COMMENT '实例ID',
  f_instance_display VARCHAR(512) NOT NULL DEFAULT '' COMMENT '实例展示名',
  f_status VARCHAR(20) NOT NULL DEFAULT '' COMMENT '状态 running|unmatched|succeeded|partial|failed|skipped|accepted|error',
  f_matched TINYINT(1) NOT NULL DEFAULT 0 COMMENT '是否命中分支',
  f_branch_index INT NOT NULL DEFAULT -1 COMMENT '命中分支下标',
  f_action_kind VARCHAR(40) NOT NULL DEFAULT '' COMMENT '动作类型',
  f_error TEXT NOT NULL COMMENT '错误信息',
  f_result LONGTEXT DEFAULT NULL COMMENT '执行结果 JSON',
  f_account_id VARCHAR(40) NOT NULL DEFAULT '' COMMENT '触发账号ID',
  f_account_type VARCHAR(20) NOT NULL DEFAULT '' COMMENT '触发账号类型',
  f_create_time BIGINT(20) NOT NULL DEFAULT 0 COMMENT '创建时间',
  f_update_time BIGINT(20) NOT NULL DEFAULT 0 COMMENT '更新时间',
  PRIMARY KEY (f_id),
  UNIQUE KEY uk_rule_run_log_trigger_rule (f_kn_id, f_branch, f_trigger_id, f_rule_id),
  KEY idx_rule_run_log_query (f_kn_id, f_branch, f_create_time),
  KEY idx_rule_run_log_rule (f_kn_id, f_branch, f_rule_id, f_create_time),
  KEY idx_rule_run_log_object (f_kn_id, f_branch, f_object_type_id, f_create_time)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin COMMENT = '实例触发规则运行日志';
