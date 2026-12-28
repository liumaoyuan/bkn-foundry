// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"net/http"
	"strings"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// ruleScopeOf returns the scope one condition leaf belongs to. Group nodes have no scope.
func ruleScopeOf(leaf *interfaces.RuleCondition) interfaces.RuleScope {
	if leaf == nil {
		return interfaces.RuleScope{}
	}
	return interfaces.RuleScope{
		ObjectTypeID:      strings.TrimSpace(leaf.ObjectTypeID),
		RelationTypeID:    strings.TrimSpace(leaf.RelationTypeID),
		RelationDirection: strings.TrimSpace(leaf.RelationDirection),
	}
}

// A property must belong to the exact path used in this branch, including self-relation direction.
func branchHasActionProperty(leaves []*interfaces.RuleCondition, subject string, source *interfaces.RuleActionValueSource) bool {
	scope := interfaces.RuleScope{ObjectTypeID: subject}
	if source.Scope != nil {
		scope = *source.Scope
		if scope.IsSubject() {
			return false
		}
	}
	for _, leaf := range leaves {
		if ruleScopeOf(leaf) == scope && strings.TrimSpace(leaf.Field) == source.Property {
			return true
		}
	}
	return false
}

// collectRuleConditionLeaves returns every leaf of the condition tree in depth-first order.
func collectRuleConditionLeaves(cfg *interfaces.RuleCondition) []*interfaces.RuleCondition {
	leaves := make([]*interfaces.RuleCondition, 0)
	var walk func(node *interfaces.RuleCondition)
	walk = func(node *interfaces.RuleCondition) {
		if node == nil {
			return
		}
		if node.IsGroup() {
			for _, sub := range node.SubConds {
				walk(sub)
			}
			return
		}
		leaves = append(leaves, node)
	}
	walk(cfg)
	return leaves
}

// ruleConditionHasAssociatedLeaf reports whether any leaf resolves through a direct relation.
func ruleConditionHasAssociatedLeaf(cfg *interfaces.RuleCondition) bool {
	for _, leaf := range collectRuleConditionLeaves(cfg) {
		if !ruleScopeOf(leaf).IsSubject() {
			return true
		}
	}
	return false
}

// collectRuleConditionScopes returns the distinct scopes of a condition tree in first-seen order.
func collectRuleConditionScopes(cfg *interfaces.RuleCondition) []interfaces.RuleScope {
	scopes := make([]interfaces.RuleScope, 0)
	seen := make(map[string]struct{})
	for _, leaf := range collectRuleConditionLeaves(cfg) {
		scope := ruleScopeOf(leaf)
		if _, duplicate := seen[scope.Key()]; duplicate {
			continue
		}
		seen[scope.Key()] = struct{}{}
		scopes = append(scopes, scope)
	}
	return scopes
}

// ruleConditionScopeKeys returns the scope keys a condition tree references. Update actions use it
// to tell whether a target scope already participated in the match or must be resolved in full.
func ruleConditionScopeKeys(cfg *interfaces.RuleCondition) map[string]struct{} {
	keys := make(map[string]struct{})
	for _, scope := range collectRuleConditionScopes(cfg) {
		keys[scope.Key()] = struct{}{}
	}
	return keys
}

// ruleConditionSubjectLeaves returns the subject-scope leaves of a condition tree.
func ruleConditionSubjectLeaves(cfg *interfaces.RuleCondition) []*interfaces.RuleCondition {
	leaves := make([]*interfaces.RuleCondition, 0)
	for _, leaf := range collectRuleConditionLeaves(cfg) {
		if ruleScopeOf(leaf).IsSubject() {
			leaves = append(leaves, leaf)
		}
	}
	return leaves
}

// deriveRuleBranchSubject reads the subject anchor from the first leaf of a branch condition and
// validates that the leaf addresses the subject scope. The anchor is persisted on the branch so
// later edits cannot silently move the subject by reordering or deleting a leaf.
func deriveRuleBranchSubject(ctx context.Context, cfg *interfaces.RuleCondition) (string, error) {
	invalid := func(key string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, key, data))
	}

	if cfg == nil {
		return "", invalid("BranchConditionRequired", nil)
	}
	leaves := collectRuleConditionLeaves(cfg)
	if len(leaves) == 0 {
		return "", invalid("ConditionEmpty", nil)
	}
	first := ruleScopeOf(leaves[0])
	if !first.IsSubject() {
		return "", invalid("BranchFirstConditionMustBeSubject", nil)
	}
	if first.ObjectTypeID == "" {
		return "", invalid("ConditionObjectTypeRequired", nil)
	}
	return first.ObjectTypeID, nil
}

// validateRuleConditionTree checks the shape of a condition tree and that every subject leaf
// addresses the branch subject. Relation existence, direction endpoints and field ownership are
// checked by the service layer, which can read the knowledge network catalogs.
func validateRuleConditionTree(ctx context.Context, cfg *interfaces.RuleCondition,
	subjectObjectTypeID string) error {
	invalid := func(key string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, key, data))
	}

	if cfg == nil {
		return invalid("BranchConditionRequired", nil)
	}
	if cfg.IsGroup() {
		operation := strings.TrimSpace(cfg.Operation)
		if operation != cond.OperationAnd && operation != cond.OperationOr {
			return invalid("ConditionGroupInvalid", nil)
		}
		if strings.TrimSpace(cfg.ObjectTypeID) != "" || strings.TrimSpace(cfg.RelationTypeID) != "" ||
			strings.TrimSpace(cfg.RelationDirection) != "" || strings.TrimSpace(cfg.Field) != "" ||
			cfg.Value != nil || cfg.CompareProperty != nil || strings.TrimSpace(cfg.ValueFrom) != "" {
			return invalid("ConditionGroupInvalid", nil)
		}
		for _, sub := range cfg.SubConds {
			if err := validateRuleConditionTree(ctx, sub, subjectObjectTypeID); err != nil {
				return err
			}
		}
		return nil
	}

	scope := ruleScopeOf(cfg)
	if scope.ObjectTypeID == "" {
		return invalid("ConditionObjectTypeRequired", nil)
	}
	operation := strings.TrimSpace(cfg.Operation)
	if operation == "" {
		return invalid("ConditionEmpty", nil)
	}
	if _, supported := cond.OperationMap[operation]; !supported ||
		operation == cond.OperationAnd || operation == cond.OperationOr {
		return invalid("ConditionOperationInvalid", map[string]any{"operation": operation})
	}
	if cfg.ValueFrom == interfaces.RULE_CONDITION_VALUE_PROPERTY || cfg.CompareProperty != nil {
		if !validPropertyComparison(cfg) {
			return invalid("ConditionPropertyInvalid", nil)
		}
	} else if valueFrom := strings.TrimSpace(cfg.ValueFrom); valueFrom != "" && valueFrom != cond.ValueFrom_Const {
		return invalid("ActionValueSourceInvalid", nil)
	}
	if scope.IsSubject() {
		if scope.RelationDirection != "" {
			return invalid("ConditionRelationDirectionInvalid", nil)
		}
		if subjectObjectTypeID != "" && scope.ObjectTypeID != subjectObjectTypeID {
			return invalid("BranchSubjectMismatch", map[string]any{
				"field":        strings.TrimSpace(cfg.Field),
				"objectTypeID": subjectObjectTypeID,
			})
		}
		return nil
	}
	switch scope.RelationDirection {
	case interfaces.RULE_RELATION_DIRECTION_FORWARD, interfaces.RULE_RELATION_DIRECTION_BACKWARD:
	default:
		return invalid("ConditionRelationDirectionInvalid", nil)
	}
	return nil
}

// ruleConditionToCondCfg converts a scoped condition tree into the condition engine's tree. Scope
// fields are dropped; the caller rewrites property names with the object type owning each leaf.
func ruleConditionToCondCfg(ctx context.Context, cfg *interfaces.RuleCondition) (*cond.CondCfg, error) {
	if cfg == nil {
		return nil, nil
	}
	if cfg.IsGroup() {
		subConds := make([]*cond.CondCfg, 0, len(cfg.SubConds))
		for _, sub := range cfg.SubConds {
			converted, err := ruleConditionToCondCfg(ctx, sub)
			if err != nil {
				return nil, err
			}
			if converted != nil {
				subConds = append(subConds, converted)
			}
		}
		return &cond.CondCfg{Operation: strings.TrimSpace(cfg.Operation), SubConds: subConds}, nil
	}
	valueFrom := strings.TrimSpace(cfg.ValueFrom)
	if valueFrom == "" {
		valueFrom = cond.ValueFrom_Const
	}
	return &cond.CondCfg{
		Field:     strings.TrimSpace(cfg.Field),
		Operation: strings.TrimSpace(cfg.Operation),
		ValueOptCfg: cond.ValueOptCfg{
			ValueFrom: valueFrom,
			Value:     cfg.Value,
		},
	}, nil
}

// cloneRuleCondition deep-copies a condition tree so evaluation can rewrite fields without
// mutating the rule definition held by the caller.
func cloneRuleCondition(in *interfaces.RuleCondition) *interfaces.RuleCondition {
	if in == nil {
		return nil
	}
	out := *in
	if len(in.SubConds) > 0 {
		out.SubConds = make([]*interfaces.RuleCondition, len(in.SubConds))
		for index, sub := range in.SubConds {
			out.SubConds[index] = cloneRuleCondition(sub)
		}
	}
	return &out
}

// collectRuleScopeLeaves groups the direct leaf children of an AND node by scope. Nested groups are
// returned separately because they must be evaluated recursively.
func splitRuleAndChildren(cfg *interfaces.RuleCondition) (map[string]*interfaces.RuleCondition,
	[]*interfaces.RuleCondition) {
	leavesByScope := make(map[string]*interfaces.RuleCondition)
	groupChildren := make([]*interfaces.RuleCondition, 0)
	for _, sub := range cfg.SubConds {
		if sub == nil {
			continue
		}
		if sub.IsGroup() {
			groupChildren = append(groupChildren, sub)
			continue
		}
		key := ruleScopeOf(sub).Key()
		if existing, exists := leavesByScope[key]; exists {
			leavesByScope[key] = &interfaces.RuleCondition{
				Operation: cond.OperationAnd,
				SubConds:  []*interfaces.RuleCondition{existing, sub},
			}
			continue
		}
		leavesByScope[key] = sub
	}
	return leavesByScope, groupChildren
}
