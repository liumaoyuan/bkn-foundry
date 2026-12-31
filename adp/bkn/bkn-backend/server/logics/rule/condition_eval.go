// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"

	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// ruleEvalResult is the set of subjects that satisfy one condition node plus, for every satisfied
// subject, the related instances that witnessed each associated scope.
type ruleEvalResult struct {
	matched   map[string]struct{}
	witnesses map[string]map[string]map[string]*ruleRelatedInstance
}

func newRuleEvalResult() *ruleEvalResult {
	return &ruleEvalResult{
		matched:   map[string]struct{}{},
		witnesses: map[string]map[string]map[string]*ruleRelatedInstance{},
	}
}

func (result *ruleEvalResult) addMatched(subjectID string) {
	result.matched[subjectID] = struct{}{}
}

func (result *ruleEvalResult) addWitness(subjectID string, scopeKey string,
	instance *ruleRelatedInstance) {
	if result.witnesses[subjectID] == nil {
		result.witnesses[subjectID] = map[string]map[string]*ruleRelatedInstance{}
	}
	if result.witnesses[subjectID][scopeKey] == nil {
		result.witnesses[subjectID][scopeKey] = map[string]*ruleRelatedInstance{}
	}
	result.witnesses[subjectID][scopeKey][instance.InstanceID] = instance
}

// Constant predicates use OpenSearch. Numeric field comparisons use the same indexed
// instances and relation joins, evaluated separately from constant query partitions.
type ruleConditionEvaluator struct {
	service           *ruleService
	ctx               context.Context
	subjectObjectType *interfaces.ObjectType
	subjectIndexName  string
	subjectFieldsMap  map[string]*cond.ViewField
	subjectMapping    map[string]string
	base              *cond.CondCfg
	baseInstances     []*ruleInstanceResult
	resolver          *ruleRelationResolver
}

func newRuleConditionEvaluator(ctx context.Context, service *ruleService,
	subjectObjectType *interfaces.ObjectType, subjectIndexName string,
	subjectFieldsMap map[string]*cond.ViewField, subjectMapping map[string]string,
	base *cond.CondCfg, baseInstances []*ruleInstanceResult,
	resolver *ruleRelationResolver) *ruleConditionEvaluator {
	return &ruleConditionEvaluator{
		service:           service,
		ctx:               ctx,
		subjectObjectType: subjectObjectType,
		subjectIndexName:  subjectIndexName,
		subjectFieldsMap:  subjectFieldsMap,
		subjectMapping:    subjectMapping,
		base:              base,
		baseInstances:     baseInstances,
		resolver:          resolver,
	}
}

// evaluate returns the subjects that satisfy cfg.
func (evaluator *ruleConditionEvaluator) evaluate(cfg *interfaces.RuleCondition) (*ruleEvalResult, error) {
	if cfg == nil {
		return nil, evaluator.resolver.invalid("BranchConditionRequired", nil)
	}
	if !cfg.IsGroup() {
		if cfg.CompareProperty != nil {
			return evaluator.evaluatePropertyComparison(cfg)
		}
		return evaluator.evaluateScope(ruleScopeOf(cfg), cfg)
	}

	operation := cfg.Operation
	children := flattenRuleGroup(cfg, operation)
	if operation == cond.OperationOr {
		return evaluator.evaluateOr(children)
	}
	return evaluator.evaluateAnd(children)
}

func flattenRuleGroup(cfg *interfaces.RuleCondition, operation string) []*interfaces.RuleCondition {
	children := make([]*interfaces.RuleCondition, 0, len(cfg.SubConds))
	for _, sub := range cfg.SubConds {
		if sub == nil {
			continue
		}
		if sub.IsGroup() && sub.Operation == operation {
			children = append(children, flattenRuleGroup(sub, operation)...)
			continue
		}
		children = append(children, sub)
	}
	return children
}

// evaluateAnd merges direct leaf children of the same scope into one query, so several conditions
// on the same related object must be satisfied by one instance.
func (evaluator *ruleConditionEvaluator) evaluateAnd(children []*interfaces.RuleCondition) (*ruleEvalResult, error) {
	leavesByScope := map[string]*interfaces.RuleCondition{}
	scopeOrder := make([]interfaces.RuleScope, 0)
	groupChildren := make([]*interfaces.RuleCondition, 0)
	for _, child := range children {
		if child.IsGroup() || child.CompareProperty != nil {
			groupChildren = append(groupChildren, child)
			continue
		}
		scope := ruleScopeOf(child)
		key := scope.Key()
		if existing, exists := leavesByScope[key]; exists {
			leavesByScope[key] = &interfaces.RuleCondition{
				Operation: cond.OperationAnd,
				SubConds:  []*interfaces.RuleCondition{existing, child},
			}
			continue
		}
		leavesByScope[key] = child
		scopeOrder = append(scopeOrder, scope)
	}

	results := make([]*ruleEvalResult, 0, len(scopeOrder)+len(groupChildren))
	for _, scope := range scopeOrder {
		// A synthetic AND node has no scope. Keep the original related path.
		result, err := evaluator.evaluateScope(scope, leavesByScope[scope.Key()])
		if err != nil {
			return nil, err
		}
		results = append(results, result)
	}
	for _, child := range groupChildren {
		result, err := evaluator.evaluate(child)
		if err != nil {
			return nil, err
		}
		results = append(results, result)
	}
	return intersectRuleEvalResults(results), nil
}

func (evaluator *ruleConditionEvaluator) evaluateOr(children []*interfaces.RuleCondition) (*ruleEvalResult, error) {
	result := newRuleEvalResult()
	for _, child := range children {
		childResult, err := evaluator.evaluate(child)
		if err != nil {
			return nil, err
		}
		unionRuleEvalResult(result, childResult)
	}
	return result, nil
}

// evaluateScope evaluates one scope partition. The subject scope narrows the base instances; an
// associated scope queries the related index and maps the hits back to subjects.
func (evaluator *ruleConditionEvaluator) evaluateScope(scope interfaces.RuleScope,
	cfg *interfaces.RuleCondition) (*ruleEvalResult, error) {
	result := newRuleEvalResult()
	if scope.IsSubject() {
		condition, err := ruleConditionToCondCfg(evaluator.ctx, cfg)
		if err != nil {
			return nil, err
		}
		combined := combineRuleConditions(evaluator.base, condition)
		rewriteConditionFields(combined, evaluator.subjectMapping)
		matches, err := evaluator.service.searchRuleInstances(evaluator.ctx,
			evaluator.subjectObjectType, evaluator.subjectIndexName, evaluator.subjectMapping,
			combined, evaluator.subjectFieldsMap, evaluator.subjectQueryLimit())
		if err != nil {
			return nil, err
		}
		for _, match := range matches {
			result.addMatched(match.InstanceID)
		}
		return result, nil
	}

	resolved, err := evaluator.resolver.resolve(scope)
	if err != nil {
		return nil, err
	}
	condition, err := ruleConditionToCondCfg(evaluator.ctx, cfg)
	if err != nil {
		return nil, err
	}
	rewriteConditionFields(condition, resolved.RelatedMapping)
	bindings, err := evaluator.resolver.relatedInstances(resolved, condition, evaluator.baseInstances)
	if err != nil {
		return nil, err
	}
	for subjectID, instances := range bindings {
		result.addMatched(subjectID)
		for _, instance := range instances {
			result.addWitness(subjectID, scope.Key(), instance)
		}
	}
	return result, nil
}

func (evaluator *ruleConditionEvaluator) subjectQueryLimit() int {
	limit := len(evaluator.baseInstances)
	if limit <= 0 {
		limit = 1
	}
	return limit
}

// intersectRuleEvalResults keeps subjects matched by every child and unions the witnesses each child
// contributed for them.
func intersectRuleEvalResults(results []*ruleEvalResult) *ruleEvalResult {
	if len(results) == 0 {
		return newRuleEvalResult()
	}
	merged := newRuleEvalResult()
	for subjectID := range results[0].matched {
		matchedEverywhere := true
		for _, result := range results[1:] {
			if _, exists := result.matched[subjectID]; !exists {
				matchedEverywhere = false
				break
			}
		}
		if !matchedEverywhere {
			continue
		}
		merged.addMatched(subjectID)
		for _, result := range results {
			mergeRuleWitnesses(merged, result, subjectID)
		}
	}
	return merged
}

func unionRuleEvalResult(destination *ruleEvalResult, source *ruleEvalResult) {
	for subjectID := range source.matched {
		destination.addMatched(subjectID)
		mergeRuleWitnesses(destination, source, subjectID)
	}
}

func mergeRuleWitnesses(destination *ruleEvalResult, source *ruleEvalResult, subjectID string) {
	for scopeKey, instances := range source.witnesses[subjectID] {
		for _, instance := range instances {
			destination.addWitness(subjectID, scopeKey, instance)
		}
	}
}
