// Copyright openbkn.ai
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package rule

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"strconv"
	"time"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func validPropertyComparison(c *interfaces.RuleCondition) bool {
	p := c.CompareProperty
	if p == nil || c.ValueFrom != interfaces.RULE_CONDITION_VALUE_PROPERTY || c.Value != nil ||
		c.RelationTypeID != "" || c.RelationDirection != "" || p.Field == "" || len(p.Path) > 2 {
		return false
	}
	switch c.Operation {
	case ">", ">=", "<", "<=", "==", "!=":
	default:
		return false
	}
	for _, hop := range p.Path {
		if hop.ObjectTypeID == "" || hop.RelationTypeID == "" ||
			(hop.RelationDirection != "forward" && hop.RelationDirection != "backward") {
			return false
		}
	}
	switch p.Aggregate {
	case "single":
		return p.LatestBy == "" && len(p.GroupBy) == 0
	case "sum":
		return len(p.Path) != 0 && len(p.GroupBy) <= 8 && (len(p.GroupBy) == 0) == (p.LatestBy == "")
	}
	return false
}

func numericRuleField(p *interfaces.DataProperty) bool {
	if p != nil {
		switch p.Type {
		case "int", "integer", "long", "bigint", "float", "double", "decimal", "number":
			return true
		}
	}
	return false
}

func validOperandFields(c *interfaces.RuleCondition, subject, target *interfaces.ObjectType) bool {
	p := c.CompareProperty
	fields := ruleObjectTypeProperties(target)
	if !numericRuleField(ruleObjectTypeProperties(subject)[c.Field]) || !numericRuleField(fields[p.Field]) {
		return false
	}
	for _, key := range p.GroupBy {
		if fields[key] == nil {
			return false
		}
	}
	if p.LatestBy != "" {
		stamp := fields[p.LatestBy]
		if stamp == nil || (stamp.Type != "datetime" && stamp.Type != "date" && stamp.Type != "timestamp") {
			return false
		}
	}
	return true
}

func (rs *ruleService) validatePropertyOperand(ctx context.Context, kn, branch string, c *interfaces.RuleCondition,
	subject *interfaces.ObjectType, cache *ruleValidationCache) error {
	target := subject
	for _, hop := range c.CompareProperty.Path {
		rel, err := rs.loadRuleRelationType(ctx, kn, branch, hop.RelationTypeID, cache)
		if err != nil {
			return err
		}
		if rel == nil || rel.Type != interfaces.RELATION_TYPE_DIRECT {
			return fixedInvalid(ctx, "ConditionPropertyInvalid", "")
		}
		if err := validateRuleRelationEndpoint(ctx, target.OTID, hop, rel); err != nil {
			return err
		}
		target, err = rs.loadRuleObjectType(ctx, kn, branch, hop.ObjectTypeID, cache)
		if err != nil {
			return err
		}
	}
	if !validOperandFields(c, subject, target) {
		return fixedInvalid(ctx, "ConditionPropertyInvalid", "")
	}
	return nil
}

// Each hop is a batched join. Carry the original subjects through the intermediate
// rows and deduplicate endpoints per subject, even for converging paths.
func (e *ruleConditionEvaluator) comparisonRows(c *interfaces.RuleCondition) (map[string]map[string]*ruleRelatedInstance, error) {
	resolver, base := e.resolver, e.baseInstances
	rows := make(map[string]map[string]*ruleRelatedInstance, len(base))
	for _, item := range base {
		rows[item.InstanceID] = map[string]*ruleRelatedInstance{
			item.InstanceID: {InstanceID: item.InstanceID, Source: item.Source, Mapping: e.subjectMapping},
		}
	}
	for _, hop := range c.CompareProperty.Path {
		scope, err := resolver.resolve(hop)
		if err != nil {
			return nil, err
		}
		if err := validateRuleRelationEndpoint(e.ctx, resolver.subject.OTID, hop, scope.Relation); err != nil {
			return nil, err
		}
		joined, err := resolver.relatedInstances(scope, nil, base)
		if err != nil {
			return nil, err
		}
		next := make(map[string]*ruleInstanceResult)
		count := 0
		for id, sources := range rows {
			hits := make(map[string]*ruleRelatedInstance)
			for sourceID := range sources {
				for key, hit := range joined[sourceID] {
					if hits[key] != nil {
						continue
					}
					count++
					if count > interfaces.RuleRunBindingsLimitMax {
						return nil, rest.NewHTTPError(e.ctx, http.StatusBadRequest, berrors.BknBackend_Rule_BindingsLimitExceeded).
							WithDescription(map[string]any{"max": interfaces.RuleRunBindingsLimitMax})
					}
					hits[key] = hit
					next[key] = &ruleInstanceResult{InstanceID: key, Source: hit.Source}
				}
			}
			rows[id] = hits
		}
		base = make([]*ruleInstanceResult, 0, len(next))
		for _, row := range next {
			base = append(base, row)
		}
		resolver = newRuleRelationResolver(e.ctx, e.service, resolver.knID, resolver.branch,
			scope.RelatedObjectType, scope.RelatedMapping)
	}
	if !validOperandFields(c, e.subjectObjectType, resolver.subject) {
		return nil, resolver.invalid("ConditionPropertyInvalid", nil)
	}
	return rows, nil
}

func ruleNumber(v any) *big.Rat {
	raw := fmt.Sprint(v)
	if len(raw) > 96 || !json.Valid([]byte(raw)) {
		return nil
	}
	if _, err := strconv.ParseFloat(raw, 64); err != nil {
		return nil
	}
	n, _ := new(big.Rat).SetString(raw)
	return n
}

func ruleSnapshotTime(v any) (time.Time, bool) {
	raw := fmt.Sprint(v)
	for _, format := range []string{time.RFC3339Nano, "2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02"} {
		if stamp, err := time.Parse(format, raw); err == nil {
			return stamp, true
		}
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.UnixMilli(ms), true
}

// Missing data, ambiguous scalar matches and conflicting latest snapshots are
// unknown, never implicit zeros. An explicit quantity of zero is valid.
func comparisonTotal(p *interfaces.RulePropertyOperand, rows map[string]*ruleRelatedInstance) *big.Rat {
	if len(rows) == 0 || (p.Aggregate == "single" && len(rows) != 1) {
		return nil
	}
	type snapshot struct {
		at    time.Time
		value *big.Rat
	}
	groups := map[string]snapshot{}
	total := new(big.Rat)
	for _, row := range rows {
		value := ruleNumber(lookupRuleSourceValue(row.Source, p.Field, row.Mapping))
		if p.LatestBy == "" {
			if value == nil {
				return nil
			}
			total.Add(total, value)
			continue
		}
		keys := make([]string, 0, len(p.GroupBy))
		for _, field := range p.GroupBy {
			key := lookupRuleSourceValue(row.Source, field, row.Mapping)
			if isBlankRuleValue(key) {
				return nil
			}
			keys = append(keys, ruleJoinValueKey(key))
		}
		encoded, _ := json.Marshal(keys)
		key := string(encoded)
		at, ok := ruleSnapshotTime(lookupRuleSourceValue(row.Source, p.LatestBy, row.Mapping))
		if !ok {
			return nil
		}
		prev, seen := groups[key]
		if !seen || at.After(prev.at) {
			groups[key] = snapshot{at, value}
		} else if at.Equal(prev.at) && (prev.value == nil || value == nil || prev.value.Cmp(value) != 0) {
			groups[key] = snapshot{at, nil}
		}
	}
	for _, current := range groups {
		if current.value == nil {
			return nil
		}
		total.Add(total, current.value)
	}
	return total
}

func (e *ruleConditionEvaluator) evaluatePropertyComparison(c *interfaces.RuleCondition) (*ruleEvalResult, error) {
	if !validPropertyComparison(c) {
		return nil, e.resolver.invalid("ConditionPropertyInvalid", nil)
	}
	rows, err := e.comparisonRows(c)
	if err != nil {
		return nil, err
	}
	result := newRuleEvalResult()
	for _, item := range e.baseInstances {
		left := ruleNumber(lookupRuleSourceValue(item.Source, c.Field, e.subjectMapping))
		right := comparisonTotal(c.CompareProperty, rows[item.InstanceID])
		if left != nil && right != nil && matchesRuleComparison(c.Operation, left.Cmp(right)) {
			if item.comparisonLimits == nil {
				item.comparisonLimits = make(map[*interfaces.RuleCondition]*big.Rat)
			}
			item.comparisonLimits[c] = right
			result.addMatched(item.InstanceID)
		}
	}
	return result, nil
}

// Only the subject value changes in this transition. Related existence checks
// bind action arguments and the right operand stays fixed at evaluation time.
func propertyTransitionLeaf(c *interfaces.RuleCondition) *interfaces.RuleCondition {
	if c == nil || (c.IsGroup() && c.Operation != "and") {
		return nil
	}
	parts := []*interfaces.RuleCondition{c}
	if c.IsGroup() {
		parts = c.SubConds
	}
	var comparison *interfaces.RuleCondition
	for _, leaf := range parts {
		if leaf == nil {
			return nil
		}
		if leaf.IsGroup() {
			return nil
		}
		if leaf.RelationTypeID != "" && leaf.Operation == "exist" {
			continue
		}
		if comparison != nil || !validPropertyComparison(leaf) || len(leaf.CompareProperty.Path) == 0 {
			return nil
		}
		comparison = leaf
	}
	return comparison
}

func skipRuleTransition(branch *interfaces.RuleBranch, event *interfaces.RuleTriggerEvent, item *ruleInstanceResult) bool {
	if !branch.OnlyOnEnter || event == nil || event.Event != interfaces.RULE_TRIGGER_EVENT_UPDATE {
		return false
	}
	c := propertyTransitionLeaf(branch.Condition)
	if c == nil {
		return skipUnchangedBranch(branch, event)
	}
	limit := item.comparisonLimits[c]
	after := ruleNumber(event.Changes[c.Field])
	if limit == nil || after == nil || !matchesRuleComparison(c.Operation, after.Cmp(limit)) {
		return true
	}
	before := ruleNumber(event.Before[c.Field])
	return before == nil || matchesRuleComparison(c.Operation, before.Cmp(limit))
}
