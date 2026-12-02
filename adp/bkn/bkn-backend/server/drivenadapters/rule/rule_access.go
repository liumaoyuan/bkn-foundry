// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"database/sql"
	"encoding/json"
	"sync"

	sq "github.com/Masterminds/squirrel"
	libCommon "github.com/openbkn-ai/bkn-foundry/comm-go/common"
	libdb "github.com/openbkn-ai/bkn-foundry/comm-go/db"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/otellog"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	attr "go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common"
	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

const (
	RULE_DEFINITION_TABLE_NAME = "t_rule_definition"
	RULE_EXECUTION_TABLE_NAME  = "t_rule_execution"
	RULE_ALERT_TABLE_NAME      = "t_rule_alert"

	ruleInsertBatchSize     = 200
	ruleAlertQueryBatchSize = 500
)

var (
	ruleAccessOnce sync.Once
	raAccess       interfaces.RuleAccess
)

type ruleAccess struct {
	appSetting *common.AppSetting
	db         *sql.DB
}

func NewRuleAccess(appSetting *common.AppSetting) interfaces.RuleAccess {
	ruleAccessOnce.Do(func() {
		raAccess = &ruleAccess{
			appSetting: appSetting,
			db:         libdb.NewDB(&appSetting.DBSetting),
		}
	})
	return raAccess
}

var ruleDefinitionColumns = []string{
	"f_id", "f_name", "f_comment", "f_tags", "f_icon", "f_color",
	"f_kn_id", "f_branch", "f_object_type_id", "f_risk_type_id",
	"f_trigger_condition", "f_condition", "f_conclusion_type",
	"f_enum_options", "f_branches", "f_default_result", "f_action_config",
	"f_title_template", "f_message_template", "f_level", "f_status", "f_rule_version",
	"f_creator", "f_creator_type", "f_create_time", "f_updater", "f_updater_type", "f_update_time",
}

var ruleExecutionColumns = []string{
	"f_id", "f_kn_id", "f_branch", "f_batch_id", "f_rule_id", "f_rule_version",
	"f_instance_id", "f_evaluation_time", "f_trigger_source", "f_matched",
	"f_result", "f_result_label", "f_branch_index", "f_status",
	"f_error_message", "f_trace",
	"f_creator", "f_creator_type", "f_create_time", "f_updater", "f_updater_type", "f_update_time",
}

var ruleAlertColumns = []string{
	"f_id", "f_kn_id", "f_branch", "f_rule_id", "f_rule_version", "f_execution_id",
	"f_object_type_id", "f_instance_id", "f_instance_display", "f_risk_type_id", "f_level",
	"f_title", "f_message", "f_alert_time", "f_status", "f_longitude", "f_latitude",
	"f_creator", "f_creator_type", "f_create_time", "f_updater", "f_updater_type", "f_update_time",
}

func (ra *ruleAccess) CheckRuleExistByID(ctx context.Context, knID string, branch string, ruleID string) (string, bool, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "CheckRuleExistByID")
	defer span.End()

	sqlStr, vals, err := sq.Select("f_name").From(RULE_DEFINITION_TABLE_NAME).
		Where(sq.Eq{"f_kn_id": knID}).
		Where(sq.Eq{"f_branch": branch}).
		Where(sq.Eq{"f_id": ruleID}).
		ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return "", false, err
	}

	var name string
	err = ra.db.QueryRow(sqlStr, vals...).Scan(&name)
	if err == sql.ErrNoRows {
		span.SetStatus(codes.Ok, "")
		return "", false, nil
	}
	if err != nil {
		span.SetStatus(codes.Error, "Query data failed")
		return "", false, err
	}
	span.SetStatus(codes.Ok, "")
	return name, true, nil
}

func (ra *ruleAccess) CheckRuleExistByName(ctx context.Context, knID string, branch string, ruleName string) (string, bool, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "CheckRuleExistByName")
	defer span.End()

	sqlStr, vals, err := sq.Select("f_id").From(RULE_DEFINITION_TABLE_NAME).
		Where(sq.Eq{"f_kn_id": knID}).
		Where(sq.Eq{"f_branch": branch}).
		Where(sq.Eq{"f_name": ruleName}).
		ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return "", false, err
	}

	var ruleID string
	err = ra.db.QueryRow(sqlStr, vals...).Scan(&ruleID)
	if err == sql.ErrNoRows {
		span.SetStatus(codes.Ok, "")
		return "", false, nil
	}
	if err != nil {
		span.SetStatus(codes.Error, "Query data failed")
		return "", false, err
	}
	span.SetStatus(codes.Ok, "")
	return ruleID, true, nil
}

func (ra *ruleAccess) CreateRules(ctx context.Context, tx *sql.Tx, rules []*interfaces.RuleDefinition) error {
	_, span := oteltrace.StartNamedClientSpan(ctx, "CreateRules")
	defer span.End()
	span.SetAttributes(attr.Int("rule_count", len(rules)))

	for start := 0; start < len(rules); start += ruleInsertBatchSize {
		end := min(start+ruleInsertBatchSize, len(rules))
		builder := sq.Insert(RULE_DEFINITION_TABLE_NAME).Columns(ruleDefinitionColumns...)
		for _, rule := range rules[start:end] {
			values, err := ruleDefinitionInsertValues(rule)
			if err != nil {
				span.SetStatus(codes.Error, "Encode rule definition failed")
				return err
			}
			builder = builder.Values(values...)
		}
		sqlStr, vals, err := builder.ToSql()
		if err != nil {
			span.SetStatus(codes.Error, "Build sql failed")
			return err
		}
		otellog.LogInfo(ctx, common.SafeQuerySummary(sqlStr, len(vals)))
		if _, err = tx.Exec(sqlStr, vals...); err != nil {
			span.SetStatus(codes.Error, "Insert data failed")
			return err
		}
	}
	span.SetStatus(codes.Ok, "")
	return nil
}

func ruleDefinitionInsertValues(rule *interfaces.RuleDefinition) ([]any, error) {
	condition, err := encodeRuleCondition(rule.Condition)
	if err != nil {
		return nil, err
	}
	actionConfig, err := encodeRuleActionConfig(rule.ActionConfig)
	if err != nil {
		return nil, err
	}
	enumOptions, err := encodeRuleEnumOptions(rule.EnumOptions)
	if err != nil {
		return nil, err
	}
	branches, err := encodeRuleBranches(rule.Branches)
	if err != nil {
		return nil, err
	}
	return []any{
		rule.RuleID, rule.RuleName, rule.Comment, libCommon.TagSlice2TagString(rule.Tags),
		rule.Icon, rule.Color, rule.KNID, rule.Branch, rule.ObjectTypeID,
		rule.RiskTypeID, rule.TriggerCondition, condition, rule.ConclusionType,
		enumOptions, branches, rule.DefaultResult, actionConfig,
		rule.TitleTemplate, rule.MessageTemplate, rule.Level, rule.Status, rule.RuleVersion,
		rule.Creator.ID, rule.Creator.Type, rule.CreateTime,
		rule.Updater.ID, rule.Updater.Type, rule.UpdateTime,
	}, nil
}

func (ra *ruleAccess) GetRulesByIDs(ctx context.Context, knID string, branch string, ruleIDs []string) ([]*interfaces.RuleDefinition, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "GetRulesByIDs")
	defer span.End()

	if len(ruleIDs) == 0 {
		span.SetStatus(codes.Ok, "")
		return []*interfaces.RuleDefinition{}, nil
	}

	sqlStr, vals, err := sq.Select(ruleDefinitionColumns...).From(RULE_DEFINITION_TABLE_NAME).
		Where(sq.Eq{"f_kn_id": knID}).
		Where(sq.Eq{"f_branch": branch}).
		Where(sq.Eq{"f_id": ruleIDs}).
		ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return nil, err
	}

	rows, err := ra.db.Query(sqlStr, vals...)
	if err != nil {
		span.SetStatus(codes.Error, "Query data failed")
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	rules := []*interfaces.RuleDefinition{}
	for rows.Next() {
		rule, err := scanRuleDefinition(rows)
		if err != nil {
			span.SetStatus(codes.Error, "Scan data failed")
			return nil, err
		}
		rules = append(rules, rule)
	}
	if err = rows.Err(); err != nil {
		span.SetStatus(codes.Error, "Iterate data failed")
		return nil, err
	}
	span.SetStatus(codes.Ok, "")
	return rules, nil
}

func (ra *ruleAccess) ListRules(ctx context.Context, query interfaces.RuleDefinitionsQueryParams) ([]*interfaces.RuleDefinition, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "ListRules")
	defer span.End()

	builder := processRuleDefinitionQueryCondition(query, sq.Select(ruleDefinitionColumns...).From(RULE_DEFINITION_TABLE_NAME))
	if query.Sort != "" {
		direction := query.Direction
		if direction == "" {
			direction = interfaces.DESC_DIRECTION
		}
		orderBy, err := common.SafeOrderBy(query.Sort, direction)
		if err != nil {
			return nil, err
		}
		builder = builder.OrderBy(orderBy)
	}
	if query.Limit > 0 {
		builder = builder.Limit(uint64(query.Limit))
		if query.Offset > 0 {
			builder = builder.Offset(uint64(query.Offset))
		}
	}

	sqlStr, vals, err := builder.ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return nil, err
	}

	rows, err := ra.db.Query(sqlStr, vals...)
	if err != nil {
		span.SetStatus(codes.Error, "Query data failed")
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	rules := []*interfaces.RuleDefinition{}
	for rows.Next() {
		rule, err := scanRuleDefinition(rows)
		if err != nil {
			span.SetStatus(codes.Error, "Scan data failed")
			return nil, err
		}
		rules = append(rules, rule)
	}
	if err = rows.Err(); err != nil {
		span.SetStatus(codes.Error, "Iterate data failed")
		return nil, err
	}
	span.SetStatus(codes.Ok, "")
	return rules, nil
}

func (ra *ruleAccess) GetRulesTotal(ctx context.Context, query interfaces.RuleDefinitionsQueryParams) (int, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "GetRulesTotal")
	defer span.End()

	builder := processRuleDefinitionQueryCondition(query, sq.Select("COUNT(f_id)").From(RULE_DEFINITION_TABLE_NAME))
	sqlStr, vals, err := builder.ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return 0, err
	}

	var total int
	if err = ra.db.QueryRow(sqlStr, vals...).Scan(&total); err != nil {
		span.SetStatus(codes.Error, "Query data failed")
		return 0, err
	}
	span.SetStatus(codes.Ok, "")
	return total, nil
}

func (ra *ruleAccess) UpdateRule(ctx context.Context, tx *sql.Tx, rule *interfaces.RuleDefinition) error {
	_, span := oteltrace.StartNamedClientSpan(ctx, "UpdateRule")
	defer span.End()

	condition, err := encodeRuleCondition(rule.Condition)
	if err != nil {
		span.SetStatus(codes.Error, "Encode rule condition failed")
		return err
	}
	actionConfig, err := encodeRuleActionConfig(rule.ActionConfig)
	if err != nil {
		span.SetStatus(codes.Error, "Encode rule action config failed")
		return err
	}
	enumOptions, err := encodeRuleEnumOptions(rule.EnumOptions)
	if err != nil {
		span.SetStatus(codes.Error, "Encode rule enum options failed")
		return err
	}
	branches, err := encodeRuleBranches(rule.Branches)
	if err != nil {
		span.SetStatus(codes.Error, "Encode rule branches failed")
		return err
	}

	sqlStr, vals, err := sq.Update(RULE_DEFINITION_TABLE_NAME).
		SetMap(map[string]any{
			"f_name":              rule.RuleName,
			"f_comment":           rule.Comment,
			"f_tags":              libCommon.TagSlice2TagString(rule.Tags),
			"f_icon":              rule.Icon,
			"f_color":             rule.Color,
			"f_object_type_id":    rule.ObjectTypeID,
			"f_risk_type_id":      rule.RiskTypeID,
			"f_trigger_condition": rule.TriggerCondition,
			"f_condition":         condition,
			"f_conclusion_type":   rule.ConclusionType,
			"f_enum_options":      enumOptions,
			"f_branches":          branches,
			"f_default_result":    rule.DefaultResult,
			"f_action_config":     actionConfig,
			"f_title_template":    rule.TitleTemplate,
			"f_message_template":  rule.MessageTemplate,
			"f_level":             rule.Level,
			"f_status":            rule.Status,
			"f_rule_version":      rule.RuleVersion,
			"f_updater":           rule.Updater.ID,
			"f_updater_type":      rule.Updater.Type,
			"f_update_time":       rule.UpdateTime,
		}).
		Where(sq.Eq{"f_id": rule.RuleID}).
		Where(sq.Eq{"f_kn_id": rule.KNID}).
		Where(sq.Eq{"f_branch": rule.Branch}).
		ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return err
	}

	if _, err = tx.Exec(sqlStr, vals...); err != nil {
		span.SetStatus(codes.Error, "Update data failed")
		return err
	}
	span.SetStatus(codes.Ok, "")
	return nil
}

func (ra *ruleAccess) DeleteRulesByIDs(ctx context.Context, tx *sql.Tx, knID string, branch string, ruleIDs []string) (int64, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "DeleteRulesByIDs")
	defer span.End()

	if len(ruleIDs) == 0 {
		span.SetStatus(codes.Ok, "")
		return 0, nil
	}

	sqlStr, vals, err := sq.Delete(RULE_DEFINITION_TABLE_NAME).
		Where(sq.Eq{"f_kn_id": knID}).
		Where(sq.Eq{"f_branch": branch}).
		Where(sq.Eq{"f_id": ruleIDs}).
		ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return 0, err
	}

	result, err := tx.Exec(sqlStr, vals...)
	if err != nil {
		span.SetStatus(codes.Error, "Delete data failed")
		return 0, err
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		span.SetStatus(codes.Error, "Get RowsAffected failed")
		return 0, err
	}
	span.SetStatus(codes.Ok, "")
	return rowsAffected, nil
}

func (ra *ruleAccess) BatchInsertRuleExecutions(ctx context.Context, tx *sql.Tx, executions []*interfaces.RuleExecution) error {
	_, span := oteltrace.StartNamedClientSpan(ctx, "BatchInsertRuleExecutions")
	defer span.End()
	span.SetAttributes(attr.Int("execution_count", len(executions)))

	for start := 0; start < len(executions); start += ruleInsertBatchSize {
		end := min(start+ruleInsertBatchSize, len(executions))
		builder := sq.Insert(RULE_EXECUTION_TABLE_NAME).Columns(ruleExecutionColumns...)
		for _, execution := range executions[start:end] {
			builder = builder.Values(ruleExecutionInsertValues(execution)...)
		}
		sqlStr, vals, err := builder.ToSql()
		if err != nil {
			span.SetStatus(codes.Error, "Build sql failed")
			return err
		}
		otellog.LogInfo(ctx, common.SafeQuerySummary(sqlStr, len(vals)))
		if _, err = tx.Exec(sqlStr, vals...); err != nil {
			span.SetStatus(codes.Error, "Insert data failed")
			return err
		}
	}
	span.SetStatus(codes.Ok, "")
	return nil
}

func ruleExecutionInsertValues(execution *interfaces.RuleExecution) []any {
	matched := 0
	if execution.Matched {
		matched = 1
	}
	return []any{
		execution.ExecutionID, execution.KNID, execution.Branch, execution.BatchID,
		execution.RuleID, execution.RuleVersion, execution.InstanceID, execution.EvaluationTime,
		execution.TriggerSource, matched,
		execution.Result, execution.ResultLabel, execution.BranchIndex,
		execution.Status, execution.ErrorMessage, execution.Trace,
		execution.Creator.ID, execution.Creator.Type, execution.CreateTime,
		execution.Updater.ID, execution.Updater.Type, execution.UpdateTime,
	}
}

func (ra *ruleAccess) ListRuleExecutions(ctx context.Context, query interfaces.RuleExecutionsQueryParams) ([]*interfaces.RuleExecution, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "ListRuleExecutions")
	defer span.End()

	subBuilder := sq.Select(ruleExecutionColumns...).From(RULE_EXECUTION_TABLE_NAME)
	builder := processRuleExecutionQueryCondition(query, subBuilder)
	if query.Sort != "" {
		direction := query.Direction
		if direction == "" {
			direction = interfaces.DESC_DIRECTION
		}
		orderBy, err := common.SafeOrderBy(query.Sort, direction)
		if err != nil {
			return nil, err
		}
		builder = builder.OrderBy(orderBy)
	}
	if query.Limit > 0 {
		builder = builder.Limit(uint64(query.Limit))
		if query.Offset > 0 {
			builder = builder.Offset(uint64(query.Offset))
		}
	}

	sqlStr, vals, err := builder.ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return nil, err
	}

	rows, err := ra.db.Query(sqlStr, vals...)
	if err != nil {
		span.SetStatus(codes.Error, "Query data failed")
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	executions := []*interfaces.RuleExecution{}
	for rows.Next() {
		execution := &interfaces.RuleExecution{}
		var matched int
		var errorMessage sql.NullString
		var trace sql.NullString
		if err = rows.Scan(
			&execution.ExecutionID, &execution.KNID, &execution.Branch, &execution.BatchID,
			&execution.RuleID, &execution.RuleVersion, &execution.InstanceID, &execution.EvaluationTime,
			&execution.TriggerSource, &matched,
			&execution.Result, &execution.ResultLabel, &execution.BranchIndex,
			&execution.Status, &errorMessage, &trace,
			&execution.Creator.ID, &execution.Creator.Type, &execution.CreateTime,
			&execution.Updater.ID, &execution.Updater.Type, &execution.UpdateTime,
		); err != nil {
			span.SetStatus(codes.Error, "Scan data failed")
			return nil, err
		}
		execution.Matched = matched == 1
		execution.ErrorMessage = errorMessage.String
		execution.Trace = trace.String
		executions = append(executions, execution)
	}
	if err = rows.Err(); err != nil {
		span.SetStatus(codes.Error, "Iterate data failed")
		return nil, err
	}
	span.SetStatus(codes.Ok, "")
	return executions, nil
}

func (ra *ruleAccess) GetRuleExecutionsTotal(ctx context.Context, query interfaces.RuleExecutionsQueryParams) (int, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "GetRuleExecutionsTotal")
	defer span.End()

	builder := processRuleExecutionQueryCondition(query, sq.Select("COUNT(f_id)").From(RULE_EXECUTION_TABLE_NAME))
	sqlStr, vals, err := builder.ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return 0, err
	}

	var total int
	if err = ra.db.QueryRow(sqlStr, vals...).Scan(&total); err != nil {
		span.SetStatus(codes.Error, "Query data failed")
		return 0, err
	}
	span.SetStatus(codes.Ok, "")
	return total, nil
}

func (ra *ruleAccess) FindRuleAlertKeys(ctx context.Context, knID string, branch string, ruleID string,
	ruleVersion int, alertTime int64, instanceIDs []string) (map[string]struct{}, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "FindRuleAlertKeys")
	defer span.End()

	result := make(map[string]struct{}, len(instanceIDs))
	for start := 0; start < len(instanceIDs); start += ruleAlertQueryBatchSize {
		end := min(start+ruleAlertQueryBatchSize, len(instanceIDs))
		sqlStr, vals, err := sq.Select("f_instance_id").From(RULE_ALERT_TABLE_NAME).
			Where(sq.Eq{"f_kn_id": knID}).
			Where(sq.Eq{"f_branch": branch}).
			Where(sq.Eq{"f_rule_id": ruleID}).
			Where(sq.Eq{"f_rule_version": ruleVersion}).
			Where(sq.Eq{"f_alert_time": alertTime}).
			Where(sq.Eq{"f_instance_id": instanceIDs[start:end]}).
			ToSql()
		if err != nil {
			span.SetStatus(codes.Error, "Build sql failed")
			return nil, err
		}
		rows, err := ra.db.Query(sqlStr, vals...)
		if err != nil {
			span.SetStatus(codes.Error, "Query data failed")
			return nil, err
		}
		for rows.Next() {
			var instanceID string
			if err = rows.Scan(&instanceID); err != nil {
				_ = rows.Close()
				span.SetStatus(codes.Error, "Scan data failed")
				return nil, err
			}
			result[instanceID] = struct{}{}
		}
		if err = rows.Err(); err != nil {
			_ = rows.Close()
			span.SetStatus(codes.Error, "Iterate data failed")
			return nil, err
		}
		_ = rows.Close()
	}
	span.SetStatus(codes.Ok, "")
	return result, nil
}

func (ra *ruleAccess) FindRuleExecutionKeys(ctx context.Context, knID string, branch string, ruleID string,
	ruleVersion int, evaluationTime int64, instanceIDs []string) (map[string]struct{}, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "FindRuleExecutionKeys")
	defer span.End()

	result := make(map[string]struct{}, len(instanceIDs))
	for start := 0; start < len(instanceIDs); start += ruleAlertQueryBatchSize {
		end := min(start+ruleAlertQueryBatchSize, len(instanceIDs))
		sqlStr, vals, err := sq.Select("f_instance_id").From(RULE_EXECUTION_TABLE_NAME).
			Where(sq.Eq{"f_kn_id": knID}).
			Where(sq.Eq{"f_branch": branch}).
			Where(sq.Eq{"f_rule_id": ruleID}).
			Where(sq.Eq{"f_rule_version": ruleVersion}).
			Where(sq.Eq{"f_evaluation_time": evaluationTime}).
			Where(sq.Eq{"f_instance_id": instanceIDs[start:end]}).
			ToSql()
		if err != nil {
			span.SetStatus(codes.Error, "Build sql failed")
			return nil, err
		}
		rows, err := ra.db.Query(sqlStr, vals...)
		if err != nil {
			span.SetStatus(codes.Error, "Query data failed")
			return nil, err
		}
		for rows.Next() {
			var instanceID string
			if err = rows.Scan(&instanceID); err != nil {
				_ = rows.Close()
				span.SetStatus(codes.Error, "Scan data failed")
				return nil, err
			}
			result[instanceID] = struct{}{}
		}
		if err = rows.Err(); err != nil {
			_ = rows.Close()
			span.SetStatus(codes.Error, "Iterate data failed")
			return nil, err
		}
		_ = rows.Close()
	}
	span.SetStatus(codes.Ok, "")
	return result, nil
}

func (ra *ruleAccess) BatchInsertRuleAlerts(ctx context.Context, tx *sql.Tx, alerts []*interfaces.RuleAlert) error {
	_, span := oteltrace.StartNamedClientSpan(ctx, "BatchInsertRuleAlerts")
	defer span.End()
	span.SetAttributes(attr.Int("alert_count", len(alerts)))

	for start := 0; start < len(alerts); start += ruleInsertBatchSize {
		end := min(start+ruleInsertBatchSize, len(alerts))
		builder := sq.Insert(RULE_ALERT_TABLE_NAME).Columns(ruleAlertColumns...)
		for _, alert := range alerts[start:end] {
			builder = builder.Values(ruleAlertInsertValues(alert)...)
		}
		sqlStr, vals, err := builder.ToSql()
		if err != nil {
			span.SetStatus(codes.Error, "Build sql failed")
			return err
		}
		otellog.LogInfo(ctx, common.SafeQuerySummary(sqlStr, len(vals)))
		if _, err = tx.Exec(sqlStr, vals...); err != nil {
			span.SetStatus(codes.Error, "Insert data failed")
			return err
		}
	}
	span.SetStatus(codes.Ok, "")
	return nil
}

func ruleAlertInsertValues(alert *interfaces.RuleAlert) []any {
	return []any{
		alert.AlertID, alert.KNID, alert.Branch, alert.RuleID, alert.RuleVersion,
		alert.ExecutionID, alert.ObjectTypeID, alert.InstanceID, alert.InstanceDisplay,
		alert.RiskTypeID, alert.Level, alert.Title, alert.Message, alert.AlertTime,
		alert.Status, alert.Longitude, alert.Latitude,
		alert.Creator.ID, alert.Creator.Type, alert.CreateTime,
		alert.Updater.ID, alert.Updater.Type, alert.UpdateTime,
	}
}

func (ra *ruleAccess) ListRuleAlerts(ctx context.Context, query interfaces.RuleAlertsQueryParams) ([]*interfaces.RuleAlert, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "ListRuleAlerts")
	defer span.End()

	builder := processRuleAlertQueryCondition(query, sq.Select(ruleAlertColumns...).From(RULE_ALERT_TABLE_NAME))
	if query.Sort != "" {
		direction := query.Direction
		if direction == "" {
			direction = interfaces.DESC_DIRECTION
		}
		orderBy, err := common.SafeOrderBy(query.Sort, direction)
		if err != nil {
			return nil, err
		}
		builder = builder.OrderBy(orderBy)
	}
	if query.Limit > 0 {
		builder = builder.Limit(uint64(query.Limit))
		if query.Offset > 0 {
			builder = builder.Offset(uint64(query.Offset))
		}
	}

	sqlStr, vals, err := builder.ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return nil, err
	}

	rows, err := ra.db.Query(sqlStr, vals...)
	if err != nil {
		span.SetStatus(codes.Error, "Query data failed")
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	alerts := []*interfaces.RuleAlert{}
	for rows.Next() {
		alert, err := scanRuleAlert(rows)
		if err != nil {
			span.SetStatus(codes.Error, "Scan data failed")
			return nil, err
		}
		alerts = append(alerts, alert)
	}
	if err = rows.Err(); err != nil {
		span.SetStatus(codes.Error, "Iterate data failed")
		return nil, err
	}
	span.SetStatus(codes.Ok, "")
	return alerts, nil
}

func (ra *ruleAccess) GetRuleAlertsTotal(ctx context.Context, query interfaces.RuleAlertsQueryParams) (int, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "GetRuleAlertsTotal")
	defer span.End()

	builder := processRuleAlertQueryCondition(query, sq.Select("COUNT(f_id)").From(RULE_ALERT_TABLE_NAME))
	sqlStr, vals, err := builder.ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return 0, err
	}

	var total int
	if err = ra.db.QueryRow(sqlStr, vals...).Scan(&total); err != nil {
		span.SetStatus(codes.Error, "Query data failed")
		return 0, err
	}
	span.SetStatus(codes.Ok, "")
	return total, nil
}

func (ra *ruleAccess) GetRuleAlertByID(ctx context.Context, knID string, branch string, alertID string) (*interfaces.RuleAlert, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "GetRuleAlertByID")
	defer span.End()

	sqlStr, vals, err := sq.Select(ruleAlertColumns...).From(RULE_ALERT_TABLE_NAME).
		Where(sq.Eq{"f_kn_id": knID}).
		Where(sq.Eq{"f_branch": branch}).
		Where(sq.Eq{"f_id": alertID}).
		ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return nil, err
	}

	rows, err := ra.db.Query(sqlStr, vals...)
	if err != nil {
		span.SetStatus(codes.Error, "Query data failed")
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	if !rows.Next() {
		span.SetStatus(codes.Ok, "")
		return nil, nil
	}
	alert, err := scanRuleAlert(rows)
	if err != nil {
		span.SetStatus(codes.Error, "Scan data failed")
		return nil, err
	}
	span.SetStatus(codes.Ok, "")
	return alert, nil
}

func (ra *ruleAccess) UpdateRuleAlert(ctx context.Context, tx *sql.Tx, alert *interfaces.RuleAlert) error {
	_, span := oteltrace.StartNamedClientSpan(ctx, "UpdateRuleAlert")
	defer span.End()

	sqlStr, vals, err := sq.Update(RULE_ALERT_TABLE_NAME).
		SetMap(map[string]any{
			"f_status":       alert.Status,
			"f_updater":      alert.Updater.ID,
			"f_updater_type": alert.Updater.Type,
			"f_update_time":  alert.UpdateTime,
		}).
		Where(sq.Eq{"f_id": alert.AlertID}).
		Where(sq.Eq{"f_kn_id": alert.KNID}).
		Where(sq.Eq{"f_branch": alert.Branch}).
		ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return err
	}

	if _, err = tx.Exec(sqlStr, vals...); err != nil {
		span.SetStatus(codes.Error, "Update data failed")
		return err
	}
	span.SetStatus(codes.Ok, "")
	return nil
}

func processRuleDefinitionQueryCondition(query interfaces.RuleDefinitionsQueryParams, builder sq.SelectBuilder) sq.SelectBuilder {
	if query.NamePattern != "" {
		builder = builder.Where(sq.Expr("(instr(f_name, ?) > 0 OR instr(f_id, ?) > 0)", query.NamePattern, query.NamePattern))
	}
	if query.ObjectTypeID != "" {
		builder = builder.Where(sq.Eq{"f_object_type_id": query.ObjectTypeID})
	}
	if query.Status != "" {
		builder = builder.Where(sq.Eq{"f_status": query.Status})
	}
	if query.KNID != "" {
		builder = builder.Where(sq.Eq{"f_kn_id": query.KNID})
	}
	if query.Branch != "" {
		builder = builder.Where(sq.Eq{"f_branch": query.Branch})
	} else {
		builder = builder.Where(sq.Eq{"f_branch": interfaces.MAIN_BRANCH})
	}
	return builder
}

func processRuleExecutionQueryCondition(query interfaces.RuleExecutionsQueryParams, builder sq.SelectBuilder) sq.SelectBuilder {
	if query.RuleID != "" {
		builder = builder.Where(sq.Eq{"f_rule_id": query.RuleID})
	}
	if query.BatchID != "" {
		builder = builder.Where(sq.Eq{"f_batch_id": query.BatchID})
	}
	if query.Status != "" {
		builder = builder.Where(sq.Eq{"f_status": query.Status})
	}
	if query.KNID != "" {
		builder = builder.Where(sq.Eq{"f_kn_id": query.KNID})
	}
	if query.Branch != "" {
		builder = builder.Where(sq.Eq{"f_branch": query.Branch})
	} else {
		builder = builder.Where(sq.Eq{"f_branch": interfaces.MAIN_BRANCH})
	}
	return builder
}

func processRuleAlertQueryCondition(query interfaces.RuleAlertsQueryParams, builder sq.SelectBuilder) sq.SelectBuilder {
	if query.RuleID != "" {
		builder = builder.Where(sq.Eq{"f_rule_id": query.RuleID})
	}
	if query.ObjectTypeID != "" {
		builder = builder.Where(sq.Eq{"f_object_type_id": query.ObjectTypeID})
	}
	if query.Status != "" {
		builder = builder.Where(sq.Eq{"f_status": query.Status})
	}
	if query.Level != "" {
		builder = builder.Where(sq.Eq{"f_level": query.Level})
	}
	if query.KNID != "" {
		builder = builder.Where(sq.Eq{"f_kn_id": query.KNID})
	}
	if query.Branch != "" {
		builder = builder.Where(sq.Eq{"f_branch": query.Branch})
	} else {
		builder = builder.Where(sq.Eq{"f_branch": interfaces.MAIN_BRANCH})
	}
	return builder
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanRuleDefinition(row rowScanner) (*interfaces.RuleDefinition, error) {
	rule := &interfaces.RuleDefinition{ModuleType: interfaces.MODULE_TYPE_RULE}
	var tagsStr string
	var triggerCondition sql.NullString
	var conditionJSON []byte
	var enumOptionsJSON []byte
	var branchesJSON []byte
	var actionConfigJSON []byte
	var messageTemplate sql.NullString

	if err := row.Scan(
		&rule.RuleID, &rule.RuleName, &rule.Comment, &tagsStr, &rule.Icon, &rule.Color,
		&rule.KNID, &rule.Branch, &rule.ObjectTypeID, &rule.RiskTypeID,
		&triggerCondition, &conditionJSON, &rule.ConclusionType,
		&enumOptionsJSON, &branchesJSON, &rule.DefaultResult, &actionConfigJSON,
		&rule.TitleTemplate, &messageTemplate, &rule.Level, &rule.Status, &rule.RuleVersion,
		&rule.Creator.ID, &rule.Creator.Type, &rule.CreateTime,
		&rule.Updater.ID, &rule.Updater.Type, &rule.UpdateTime,
	); err != nil {
		return nil, err
	}

	rule.Tags = libCommon.TagString2TagSlice(tagsStr)
	rule.TriggerCondition = triggerCondition.String
	rule.MessageTemplate = messageTemplate.String

	if len(conditionJSON) > 0 {
		var condition cond.CondCfg
		if err := json.Unmarshal(conditionJSON, &condition); err != nil {
			return nil, err
		}
		rule.Condition = &condition
	}
	if len(enumOptionsJSON) > 0 {
		if err := json.Unmarshal(enumOptionsJSON, &rule.EnumOptions); err != nil {
			return nil, err
		}
	}
	if len(branchesJSON) > 0 {
		if err := json.Unmarshal(branchesJSON, &rule.Branches); err != nil {
			return nil, err
		}
	}
	if len(actionConfigJSON) > 0 {
		var actionConfig map[string]any
		if err := json.Unmarshal(actionConfigJSON, &actionConfig); err != nil {
			return nil, err
		}
		rule.ActionConfig = actionConfig
	}
	return rule, nil
}

func scanRuleAlert(row rowScanner) (*interfaces.RuleAlert, error) {
	alert := &interfaces.RuleAlert{}
	var longitude sql.NullFloat64
	var latitude sql.NullFloat64

	if err := row.Scan(
		&alert.AlertID, &alert.KNID, &alert.Branch, &alert.RuleID, &alert.RuleVersion,
		&alert.ExecutionID, &alert.ObjectTypeID, &alert.InstanceID, &alert.InstanceDisplay,
		&alert.RiskTypeID, &alert.Level, &alert.Title, &alert.Message, &alert.AlertTime,
		&alert.Status, &longitude, &latitude,
		&alert.Creator.ID, &alert.Creator.Type, &alert.CreateTime,
		&alert.Updater.ID, &alert.Updater.Type, &alert.UpdateTime,
	); err != nil {
		return nil, err
	}
	if longitude.Valid {
		alert.Longitude = &longitude.Float64
	}
	if latitude.Valid {
		alert.Latitude = &latitude.Float64
	}
	return alert, nil
}

func encodeRuleCondition(condition *cond.CondCfg) (any, error) {
	if condition == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(condition)
	if err != nil {
		return nil, err
	}
	return string(encoded), nil
}

func encodeRuleActionConfig(actionConfig map[string]any) (any, error) {
	if len(actionConfig) == 0 {
		return nil, nil
	}
	encoded, err := json.Marshal(actionConfig)
	if err != nil {
		return nil, err
	}
	return string(encoded), nil
}

func encodeRuleEnumOptions(options []*interfaces.RuleEnumOption) (any, error) {
	if len(options) == 0 {
		return nil, nil
	}
	encoded, err := json.Marshal(options)
	if err != nil {
		return nil, err
	}
	return string(encoded), nil
}

func encodeRuleBranches(branches []*interfaces.RuleBranch) (any, error) {
	if len(branches) == 0 {
		return nil, nil
	}
	encoded, err := json.Marshal(branches)
	if err != nil {
		return nil, err
	}
	return string(encoded), nil
}
