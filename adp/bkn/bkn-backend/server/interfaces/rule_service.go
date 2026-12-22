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

	// RunRule is a trial run: it evaluates one rule against the listed object instances and returns
	// the matched action previews without persisting anything. Every identity must address an
	// existing instance; a missing one fails the whole run.
	RunRule(ctx context.Context, knID string, ruleID string, request RuleRunRequest) (*RuleRunResult, error)

	ExecuteFixedAction(ctx context.Context, knID, branch string, request FixedActionRequest) (*RuleActionExecution, error)

	// ExecuteRule performs a real execution: every action of every matched instance is applied.
	// Execution is not atomic; each instance and each write target reports its own outcome.
	ExecuteRule(ctx context.Context, knID string, ruleID string, request RuleExecuteRequest) (*RuleExecuteResult, error)
}
