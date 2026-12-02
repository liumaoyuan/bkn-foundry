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

// RuleService defines rule-definition management and the simplified evaluation engine.
//
//go:generate mockgen -source rule_service.go -destination mock/mock_rule_service.go
type RuleService interface {
	CheckRuleExistByID(ctx context.Context, knID string, branch string, ruleID string) (string, bool, error)
	CheckRuleExistByName(ctx context.Context, knID string, branch string, ruleName string) (string, bool, error)
	CreateRules(ctx context.Context, tx *sql.Tx, rules []*RuleDefinition, mode string) ([]string, error)
	ListRules(ctx context.Context, query RuleDefinitionsQueryParams) ([]*RuleDefinition, int, error)
	GetRulesByIDs(ctx context.Context, knID string, branch string, ruleIDs []string) ([]*RuleDefinition, error)
	UpdateRule(ctx context.Context, tx *sql.Tx, rule *RuleDefinition) error
	DeleteRulesByIDs(ctx context.Context, tx *sql.Tx, knID string, branch string, ruleIDs []string) error

	// EvaluateRule runs one rule against the object type's instance index without persisting.
	EvaluateRule(ctx context.Context, knID string, ruleID string, request RuleEvaluateRequest) (*RuleEvaluateResult, error)
	// ExecuteRule evaluates one rule and persists executions and alerts for matched instances.
	ExecuteRule(ctx context.Context, knID string, ruleID string, request RuleExecuteRequest) (*RuleExecuteResult, error)

	ListRuleExecutions(ctx context.Context, query RuleExecutionsQueryParams) (*RuleExecutions, error)

	ListRuleAlerts(ctx context.Context, query RuleAlertsQueryParams) (*RuleAlerts, error)
	UpdateRuleAlertStatus(ctx context.Context, knID string, branch string, alertID string, status string) error
}
