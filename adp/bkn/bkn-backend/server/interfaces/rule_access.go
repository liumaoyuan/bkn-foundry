// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package interfaces

import (
	"context"
	"database/sql"
)

// RuleAccess defines rule data access: definitions, executions, and alerts.
//
//go:generate mockgen -source rule_access.go -destination mock/mock_rule_access.go
type RuleAccess interface {
	CheckRuleExistByID(ctx context.Context, knID string, branch string, ruleID string) (string, bool, error)
	CheckRuleExistByName(ctx context.Context, knID string, branch string, ruleName string) (string, bool, error)
	CreateRules(ctx context.Context, tx *sql.Tx, rules []*RuleDefinition) error
	GetRulesByIDs(ctx context.Context, knID string, branch string, ruleIDs []string) ([]*RuleDefinition, error)
	ListRules(ctx context.Context, query RuleDefinitionsQueryParams) ([]*RuleDefinition, error)
	GetRulesTotal(ctx context.Context, query RuleDefinitionsQueryParams) (int, error)
	UpdateRule(ctx context.Context, tx *sql.Tx, rule *RuleDefinition) error
	DeleteRulesByIDs(ctx context.Context, tx *sql.Tx, knID string, branch string, ruleIDs []string) (int64, error)

	BatchInsertRuleExecutions(ctx context.Context, tx *sql.Tx, executions []*RuleExecution) error
	// FindRuleExecutionKeys returns the set of instance IDs that already have an execution row for
	// the given rule version at the given evaluation time.
	FindRuleExecutionKeys(ctx context.Context, knID string, branch string, ruleID string, ruleVersion int,
		evaluationTime int64, instanceIDs []string) (map[string]struct{}, error)
	ListRuleExecutions(ctx context.Context, query RuleExecutionsQueryParams) ([]*RuleExecution, error)
	GetRuleExecutionsTotal(ctx context.Context, query RuleExecutionsQueryParams) (int, error)

	// FindRuleAlertKeys returns the set of instance IDs that already have an alert for the
	// given rule version at the given evaluation time. It is the idempotency check of execute.
	FindRuleAlertKeys(ctx context.Context, knID string, branch string, ruleID string, ruleVersion int,
		alertTime int64, instanceIDs []string) (map[string]struct{}, error)
	BatchInsertRuleAlerts(ctx context.Context, tx *sql.Tx, alerts []*RuleAlert) error
	ListRuleAlerts(ctx context.Context, query RuleAlertsQueryParams) ([]*RuleAlert, error)
	GetRuleAlertsTotal(ctx context.Context, query RuleAlertsQueryParams) (int, error)
	GetRuleAlertByID(ctx context.Context, knID string, branch string, alertID string) (*RuleAlert, error)
	UpdateRuleAlert(ctx context.Context, tx *sql.Tx, alert *RuleAlert) error
}
