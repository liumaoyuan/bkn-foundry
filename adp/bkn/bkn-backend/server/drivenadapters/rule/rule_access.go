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
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

const (
	RULE_DEFINITION_TABLE_NAME = "t_rule_definition"

	ruleInsertBatchSize = 200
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
	"f_kn_id", "f_branch", "f_risk_type_id", "f_conclusion_type",
	"f_branches", "f_level", "f_status", "f_rule_version",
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
	branches, err := encodeRuleBranches(rule.Branches)
	if err != nil {
		return nil, err
	}
	return []any{
		rule.RuleID, rule.RuleName, rule.Comment, libCommon.TagSlice2TagString(rule.Tags),
		rule.Icon, rule.Color, rule.KNID, rule.Branch,
		rule.RiskTypeID, rule.ConclusionType,
		branches, rule.Level, rule.Status, rule.RuleVersion,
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

	branches, err := encodeRuleBranches(rule.Branches)
	if err != nil {
		span.SetStatus(codes.Error, "Encode rule branches failed")
		return err
	}

	sqlStr, vals, err := sq.Update(RULE_DEFINITION_TABLE_NAME).
		SetMap(map[string]any{
			"f_name":            rule.RuleName,
			"f_comment":         rule.Comment,
			"f_tags":            libCommon.TagSlice2TagString(rule.Tags),
			"f_icon":            rule.Icon,
			"f_color":           rule.Color,
			"f_risk_type_id":    rule.RiskTypeID,
			"f_conclusion_type": rule.ConclusionType,
			"f_branches":        branches,
			"f_level":           rule.Level,
			"f_status":          rule.Status,
			"f_rule_version":    rule.RuleVersion,
			"f_updater":         rule.Updater.ID,
			"f_updater_type":    rule.Updater.Type,
			"f_update_time":     rule.UpdateTime,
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

func processRuleDefinitionQueryCondition(query interfaces.RuleDefinitionsQueryParams, builder sq.SelectBuilder) sq.SelectBuilder {
	if query.TransitionOnly {
		// The optional flag is omitted on ordinary branches. Decode and verify
		// the candidates in the caller, including their exact subject and flag.
		builder = builder.Where(sq.Expr("instr(f_branches, ?) > 0", `"only_on_enter"`))
	}
	if query.NamePattern != "" {
		builder = builder.Where(sq.Expr("(instr(f_name, ?) > 0 OR instr(f_id, ?) > 0)", query.NamePattern, query.NamePattern))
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

type rowScanner interface {
	Scan(dest ...any) error
}

func scanRuleDefinition(row rowScanner) (*interfaces.RuleDefinition, error) {
	rule := &interfaces.RuleDefinition{ModuleType: interfaces.MODULE_TYPE_RULE}
	var tagsStr string
	var branchesJSON []byte

	if err := row.Scan(
		&rule.RuleID, &rule.RuleName, &rule.Comment, &tagsStr, &rule.Icon, &rule.Color,
		&rule.KNID, &rule.Branch, &rule.RiskTypeID,
		&rule.ConclusionType,
		&branchesJSON, &rule.Level, &rule.Status, &rule.RuleVersion,
		&rule.Creator.ID, &rule.Creator.Type, &rule.CreateTime,
		&rule.Updater.ID, &rule.Updater.Type, &rule.UpdateTime,
	); err != nil {
		return nil, err
	}

	rule.Tags = libCommon.TagString2TagSlice(tagsStr)

	if len(branchesJSON) > 0 {
		if err := json.Unmarshal(branchesJSON, &rule.Branches); err != nil {
			return nil, err
		}
	}
	return rule, nil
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
