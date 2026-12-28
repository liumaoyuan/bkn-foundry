// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// Delete is opt-in for the entire rule. Existing rules never execute against deleted data.
func isDeleteRule(r *interfaces.RuleDefinition) bool {
	return r != nil && len(r.Branches) > 0 && r.Branches[0] != nil && r.Branches[0].TriggerEvent == interfaces.RULE_TRIGGER_EVENT_DELETE
}

// A deleted row cannot participate in a fresh index or relationship query. Reject unsupported
// conditions at definition time rather than silently approximating the search engine.
func validSnapshotCondition(c *interfaces.RuleCondition) bool {
	if c == nil || c.RelationTypeID != "" {
		return false
	}
	if c.IsGroup() {
		if c.Operation != "and" && c.Operation != "or" {
			return false
		}
		for _, child := range c.SubConds {
			if !validSnapshotCondition(child) {
				return false
			}
		}
		return true
	}
	if c.Field == "" || (c.ValueFrom != "" && c.ValueFrom != "const") {
		return false
	}
	switch c.Operation {
	case "exist", "not_exist", "null", "not_null":
		return true
	case "==", "!=", ">", ">=", "<", "<=":
		switch c.Value.(type) {
		case string, bool, int, int64, float64, json.Number:
			return true
		}
	}
	return false
}

func matchesSnapshot(c *interfaces.RuleCondition, source map[string]any) bool {
	if c.IsGroup() {
		for _, child := range c.SubConds {
			if matchesSnapshot(child, source) == (c.Operation == "or") {
				return c.Operation == "or"
			}
		}
		return c.Operation == "and"
	}
	v, ok := source[c.Field]
	switch c.Operation {
	case "exist":
		return ok && v != nil
	case "not_exist":
		return !ok || v == nil
	case "null":
		return ok && v == nil
	case "not_null":
		return ok && v != nil
	}
	if !ok || v == nil {
		return false
	}
	var cmp int
	switch v.(type) {
	case int, int64, float64, json.Number:
		a, okA := new(big.Rat).SetString(fmt.Sprint(v))
		b, okB := new(big.Rat).SetString(fmt.Sprint(c.Value))
		if !okA || !okB {
			return false
		}
		cmp = a.Cmp(b)
	case string, bool:
		if c.Operation != "==" && c.Operation != "!=" {
			return false
		}
		if fmt.Sprint(v) != fmt.Sprint(c.Value) {
			cmp = 1
		}
	default:
		return false
	}
	return matchesRuleComparison(c.Operation, cmp)
}

func matchesRuleComparison(operation string, cmp int) bool {
	switch operation {
	case "==":
		return cmp == 0
	case "!=":
		return cmp != 0
	case ">":
		return cmp > 0
	case ">=":
		return cmp >= 0
	case "<":
		return cmp < 0
	case "<=":
		return cmp <= 0
	}
	return false
}

func (rs *ruleService) executeDeleteRule(ctx context.Context, kn, branch, id string, req interfaces.RuleExecuteRequest) (*interfaces.RuleExecuteResult, error) {
	rules, err := rs.ra.GetRulesByIDs(ctx, kn, branch, []string{id})
	if err != nil {
		return nil, err
	}
	if len(rules) != 1 || !isDeleteRule(rules[0]) || rules[0].Status != interfaces.RULE_STATUS_ENABLED || len(req.InstanceIdentities) != 1 {
		return nil, errors.New("delete rule no longer available")
	}
	ot, err := rs.loadRuleObjectType(ctx, kn, branch, req.ObjectTypeID, newRuleValidationCache())
	if err != nil {
		return nil, err
	}
	if err = rs.checkRuleObjectTypeWritePermission(ctx, kn, ot.OTID); err != nil {
		return nil, err
	}
	keys, err := normalizeRulePrimaryKeyValues(ctx, ot, req.InstanceIdentities[0])
	if err != nil {
		return nil, err
	}
	instance := &ruleInstanceResult{InstanceID: ruleIdentityKey(ot, keys), PrimaryKeyValues: keys, Display: formatRuleIdentityDisplay(ot, keys), Source: req.DeletedSnapshot, BranchIndex: -1}
	for index, b := range rules[0].Branches {
		if b == nil || b.ObjectTypeID != ot.OTID {
			continue
		}
		for _, action := range b.ActionList() {
			if action.Kind == interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY {
				return nil, errors.New("unsupported delete action")
			}
		}
		if b.TriggerEvent != interfaces.RULE_TRIGGER_EVENT_DELETE || len(b.ActionList()) == 0 || !validSnapshotCondition(b.Condition) {
			return nil, errors.New("unsupported delete rule")
		}
		if matchesSnapshot(b.Condition, instance.Source) {
			instance.Matched = true
			instance.BranchIndex = index
			break
		}
	}
	evaluation := &ruleEvaluationContext{rule: rules[0], objectType: ot, instances: []*ruleInstanceResult{instance}, mapping: map[string]string{}}
	plans, err := rs.buildRuleExecutionPlans(ctx, kn, branch, evaluation)
	if err != nil {
		return nil, err
	}
	if err = rs.preflightRuleExecution(ctx, kn, branch, plans); err != nil {
		return nil, err
	}
	return rs.applyRuleExecution(ctx, kn, branch, evaluation, plans, true), nil
}
