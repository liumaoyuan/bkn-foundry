// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"github.com/google/uuid"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"go.opentelemetry.io/otel/codes"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// One preflight plan per fixed action of a matched instance.
type ruleExecutionPlan struct {
	instance *ruleInstanceResult
	action   *interfaces.RuleAction
	fixed    *FixedAction
	subject  string
}

// ExecuteRule performs a real execution: every matched instance runs its branch actions and the
// outcome of each write is returned. Execution is not atomic; a failure is reported per instance and
// per target, and earlier writes are kept. The trial run path (RunRule) stays read-only.
func (rs *ruleService) ExecuteRule(ctx context.Context, knID string, ruleID string,
	request interfaces.RuleExecuteRequest) (*interfaces.RuleExecuteResult, error) {
	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "ExecuteRule")
	defer span.End()

	runRequest := interfaces.RuleRunRequest{
		ObjectTypeID:       request.ObjectTypeID,
		InstanceIdentities: request.InstanceIdentities,
	}
	if err := validateRuleRunRequest(ctx, runRequest); err != nil {
		return nil, err
	}

	branch := request.Branch
	if branch == "" {
		branch = interfaces.MAIN_BRANCH
	}
	if err := rs.checkKNPermission(ctx, knID, interfaces.OPERATION_TYPE_MODIFY); err != nil {
		return nil, err
	}

	if request.DeletedSnapshot != nil {
		return rs.executeDeleteRule(ctx, knID, branch, ruleID, request)
	}
	// Evaluation is shared with the trial run, so the instances that execute are exactly the
	// instances the trial run matched. Nothing is written here.
	evaluation, identities, err := rs.runEvaluation(ctx, knID, branch, ruleID, runRequest)
	if err != nil {
		return nil, err
	}
	// The definition could have changed since the worker selected the target.
	if event := request.Trigger; event != nil && event.Event == interfaces.RULE_TRIGGER_EVENT_EXISTING &&
		!matchesInitialRule(evaluation.rule, event.Target) {
		return nil, fmt.Errorf("rule changed during initial evaluation")
	}
	if missing := missingRuleIdentities(evaluation, identities); len(missing) > 0 {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_InstanceNotFound).
			WithDescription(map[string]any{
				"objectTypeID": evaluation.objectType.OTID,
				"count":        len(missing),
				"identities":   strings.Join(missingDisplayed(missing, 10), ", "),
			})
	}

	// Preserve the winning branch even when it does not need to fire again.
	// A lower-priority branch must not run instead.
	for _, instance := range evaluation.instances {
		if instance.Matched && instance.BranchIndex >= 0 && instance.BranchIndex < len(evaluation.rule.Branches) {
			instance.skipTransition = skipRuleTransition(evaluation.rule.Branches[instance.BranchIndex], request.Trigger, instance)
		}
	}
	plans, err := rs.buildRuleExecutionPlans(ctx, knID, branch, evaluation)
	if err != nil {
		return nil, err
	}
	if err = rs.preflightRuleExecution(ctx, knID, branch, plans); err != nil {
		return nil, err
	}

	result := rs.applyRuleExecution(ctx, knID, branch, evaluation, plans, len(identities) == 1)
	span.SetStatus(codes.Ok, "")
	return result, nil
}

// missingRuleIdentities lists requested identities that the evaluation did not return.
func missingRuleIdentities(evaluation *ruleEvaluationContext,
	identities []ruleRunIdentity) []string {
	found := make(map[string]struct{}, len(evaluation.instances))
	for _, instance := range evaluation.instances {
		found[instance.InstanceID] = struct{}{}
	}
	missing := make([]string, 0)
	for _, identity := range identities {
		if _, exists := found[identity.Key]; !exists {
			missing = append(missing, identity.Display)
		}
	}
	return missing
}

// buildRuleExecutionPlans resolves one branch for every match.
func (rs *ruleService) buildRuleExecutionPlans(ctx context.Context, knID string, branch string,
	evaluation *ruleEvaluationContext) ([]*ruleExecutionPlan, error) {
	plans := make([]*ruleExecutionPlan, 0, len(evaluation.instances))
	for _, instance := range evaluation.instances {
		if !instance.Matched || instance.skipTransition {
			continue
		}
		if instance.BranchIndex < 0 || instance.BranchIndex >= len(evaluation.rule.Branches) {
			return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError_ExecuteFailed).
				WithErrorDetails(fmt.Sprintf("matched instance %s has an invalid branch index %d",
					instance.InstanceID, instance.BranchIndex))
		}
		branchDef := evaluation.rule.Branches[instance.BranchIndex]
		if len(branchDef.ActionList()) == 0 {
			return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError_ExecuteFailed).
				WithErrorDetails(fmt.Sprintf("branch %d has no action", instance.BranchIndex))
		}
		for _, action := range branchDef.ActionList() {
			plans = append(plans, &ruleExecutionPlan{instance: instance, action: action, subject: branchDef.ObjectTypeID})
		}
	}
	return plans, nil
}

// preflightRuleExecution rejects an execution before its first write: it checks the write target
// count, the fixed action schema and modify permission on each bound object type.
func (rs *ruleService) preflightRuleExecution(ctx context.Context, knID string, branch string,
	plans []*ruleExecutionPlan) error {
	writeTargets := len(plans)
	if writeTargets > interfaces.RuleRunBindingsLimitMax {
		return rest.NewHTTPError(ctx, http.StatusBadRequest,
			berrors.BknBackend_Rule_ExecuteWriteLimitExceeded).
			WithDescription(map[string]any{
				"total": writeTargets,
				"max":   interfaces.RuleRunBindingsLimitMax,
			})
	}

	objectTypeIDs := map[string]struct{}{}
	cache := newRuleValidationCache()
	schemas := map[*interfaces.RuleAction]*FixedAction{}
	for _, plan := range plans {
		schema := schemas[plan.action]
		if schema == nil {
			var err error
			schema, err = rs.resolveFixedAction(ctx, knID, branch, plan.action, cache)
			if err != nil {
				return err
			}
			if schema.link != nil {
				if err := rs.authorizeRelation(ctx, knID, schema.link, plan.subject, plan.action); err != nil {
					return err
				}
			}
			schemas[plan.action] = schema
		}
		plan.fixed = schema
		if schema.ObjectTypeID != "" {
			objectTypeIDs[schema.ObjectTypeID] = struct{}{}
		}
	}

	for _, objectTypeID := range sortedRuleKeys(objectTypeIDs) {
		if err := rs.checkRuleObjectTypeWritePermission(ctx, knID, objectTypeID); err != nil {
			return err
		}
	}

	return nil
}

// checkRuleObjectTypeWritePermission enforces modify permission on a target object type. The write
// service checks it again; checking here makes an unauthorized target stop the whole execution
// before the first write instead of leaving earlier writes behind.
func (rs *ruleService) checkRuleObjectTypeWritePermission(ctx context.Context, knID string,
	objectTypeID string) error {
	if rs.ps == nil {
		return nil
	}
	return rs.ps.CheckPermission(ctx,
		interfaces.KNChildPermissionResource(interfaces.RESOURCE_TYPE_OBJECT_TYPE, knID, objectTypeID),
		[]string{interfaces.OPERATION_TYPE_MODIFY})
}

func sortedRuleKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// applyRuleExecution applies every plan and aggregates the per-instance outcomes.
func (rs *ruleService) applyRuleExecution(ctx context.Context, knID string, branch string,
	evaluation *ruleEvaluationContext, plans []*ruleExecutionPlan,
	singleMode bool) *interfaces.RuleExecuteResult {
	byInstance := make(map[*ruleInstanceResult][]*ruleExecutionPlan, len(evaluation.instances))
	for _, plan := range plans {
		byInstance[plan.instance] = append(byInstance[plan.instance], plan)
	}

	rule := evaluation.rule
	objectTypeID := evaluation.objectType.OTID
	results := make([]*interfaces.RuleExecuteInstanceResult, 0, len(evaluation.instances))
	succeeded, partial, failed, skipped, accepted, matched := 0, 0, 0, 0, 0, 0

	for _, instance := range evaluation.instances {
		entry := &interfaces.RuleExecuteInstanceResult{
			InstanceID:      instance.InstanceID,
			InstanceDisplay: instance.Display,
			Matched:         instance.Matched,
			ObjectTypeID:    objectTypeID,
			BranchIndex:     instance.BranchIndex,
		}
		if instance.Matched {
			matched++
			if instance.skipTransition {
				skipped++
				var outcomes []*interfaces.RuleActionExecution
				for _, action := range rule.Branches[instance.BranchIndex].ActionList() {
					outcomes = append(outcomes, skippedAction(action, "no_condition_transition"))
				}
				setActionResults(entry, outcomes)
			} else if group := byInstance[instance]; len(group) > 0 {
				outcomes := rs.applyCascadeActions(ctx, knID, branch, rule, group, evaluation.mapping)
				switch setActionResults(entry, outcomes) {
				case interfaces.RULE_EXECUTE_STATUS_SUCCEEDED:
					succeeded++
				case interfaces.RULE_EXECUTE_STATUS_PARTIAL:
					partial++
				case interfaces.RULE_EXECUTE_STATUS_FAILED:
					failed++
				case interfaces.RULE_EXECUTE_STATUS_ACCEPTED:
					accepted++
				default:
					skipped++
				}
			}
		}
		results = append(results, entry)
	}

	mode := interfaces.RULE_RUN_MODE_LIST
	if singleMode {
		mode = interfaces.RULE_RUN_MODE_SINGLE
	}
	return &interfaces.RuleExecuteResult{
		Mode:         mode,
		RuleID:       rule.RuleID,
		RuleVersion:  rule.RuleVersion,
		ObjectTypeID: objectTypeID,
		IndexName:    evaluation.indexName,
		Scanned:      len(evaluation.instances),
		Matched:      matched,
		Unmatched:    len(evaluation.instances) - matched,
		Succeeded:    succeeded,
		Partial:      partial,
		Failed:       failed,
		Skipped:      skipped,
		Accepted:     accepted,
		Results:      results,
	}
}

// Counts remain per instance, while the log retains each step in execution order.
func setActionResults(entry *interfaces.RuleExecuteInstanceResult, outcomes []*interfaces.RuleActionExecution) string {
	if len(outcomes) == 1 {
		entry.Action = outcomes[0]
		return entry.Action.Status
	}
	entry.Actions = outcomes
	status := interfaces.RULE_EXECUTE_STATUS_SKIPPED
	for _, outcome := range outcomes {
		switch outcome.Status {
		case interfaces.RULE_EXECUTE_STATUS_FAILED:
			if status == interfaces.RULE_EXECUTE_STATUS_SKIPPED {
				return interfaces.RULE_EXECUTE_STATUS_FAILED
			}
			return interfaces.RULE_EXECUTE_STATUS_PARTIAL
		case interfaces.RULE_EXECUTE_STATUS_PARTIAL:
			return interfaces.RULE_EXECUTE_STATUS_PARTIAL
		case interfaces.RULE_EXECUTE_STATUS_ACCEPTED:
			status = outcome.Status
		case interfaces.RULE_EXECUTE_STATUS_SUCCEEDED:
			if status != interfaces.RULE_EXECUTE_STATUS_ACCEPTED {
				status = outcome.Status
			}
		}
	}
	return status
}

func skippedAction(action *interfaces.RuleAction, reason string) *interfaces.RuleActionExecution {
	return &interfaces.RuleActionExecution{
		Kind: action.Kind, ActionTypeID: action.ActionTypeID,
		Status: interfaces.RULE_EXECUTE_STATUS_SKIPPED, Warnings: []string{reason},
	}
}

// Resolve all steps from the same match. Successful external writes cannot be rolled back.
func (rs *ruleService) applyActions(ctx context.Context, kn, branch string, plans []*ruleExecutionPlan,
	mapping map[string]string, skipReason string) []*interfaces.RuleActionExecution {
	outcomes := make([]*interfaces.RuleActionExecution, 0, len(plans))
	written := map[string]any{}
	for _, plan := range plans {
		if skipReason != "" {
			outcomes = append(outcomes, skippedAction(plan.action, skipReason))
			continue
		}
		out := rs.applyRuleAction(ctx, kn, branch, plan, mapping, written)
		outcomes = append(outcomes, out)
		if out.Status == interfaces.RULE_EXECUTE_STATUS_FAILED || out.Status == interfaces.RULE_EXECUTE_STATUS_PARTIAL {
			skipReason = "previous_action_failed"
		}
	}
	return outcomes
}

// applyRuleAction resolves all inputs before dispatch. Never submit a partial set of values.
func (rs *ruleService) applyRuleAction(ctx context.Context, knID, branch string,
	plan *ruleExecutionPlan, mapping map[string]string, written map[string]any) *interfaces.RuleActionExecution {
	action := plan.action
	execution := &interfaces.RuleActionExecution{Kind: action.Kind, ActionTypeID: action.ActionTypeID}
	parameters := make(map[string]any, len(action.Parameters))
	warnings := make([]string, 0)
	for _, entry := range action.Parameters {
		if entry == nil {
			continue
		}
		if entry.Value != nil && entry.Value.Kind == interfaces.RULE_ACTION_VALUE_SOURCE_AUTO_ID {
			id, err := uuid.NewV7()
			if err != nil {
				execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
				execution.Error = err.Error()
				return execution
			}
			parameters[entry.Name] = id.String()
			continue
		}
		value, warning := resolveBranchActionValue(entry.Value, plan.instance.Source, mapping, plan.instance.Witnesses, plan.instance.PrimaryKeyValues)
		if warning != "" {
			warnings = append(warnings, warning)
			continue
		}
		parameters[strings.TrimSpace(entry.Name)] = value
	}
	execution.Warnings = uniqueRuleActionWarnings(warnings)
	if len(warnings) > 0 {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
		execution.Error = fmt.Sprintf("unresolved_parameter:%s", strings.Join(execution.Warnings, ", "))
		return execution
	}

	if plan.fixed == nil {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
		execution.Error = "missing fixed action preflight"
		return execution
	}
	execution.Status = interfaces.RULE_EXECUTE_STATUS_SUCCEEDED
	expected := plan.expectedValues(parameters, mapping)
	// Earlier writes only advance the subject's optimistic lock. Parameter sources
	// still read the same snapshot as the trial run.
	for field := range expected {
		if value, ok := written[field]; ok {
			expected[field] = value
		}
	}
	if err := rs.executeFixed(ctx, knID, branch, plan.fixed, parameters, expected, execution); err != nil {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
		execution.Error = err.Error()
	} else if expected != nil && written != nil {
		for _, update := range execution.Updates {
			for _, field := range update.Properties {
				written[field.Property] = field.Value
			}
		}
	}
	return execution
}

// Preserve optimistic concurrency when an action maps back to the evaluated subject.
// A different instance must never inherit the subject's old values.
func (plan *ruleExecutionPlan) expectedValues(args map[string]any, mapping map[string]string) map[string]any {
	op, id := fixedOperation(plan.fixed.ID)
	if op != updateInstance || id != plan.subject {
		return nil
	}
	expected := map[string]any{}
	for _, input := range plan.fixed.Parameters {
		if input.PrimaryKey {
			if fmt.Sprint(plan.instance.PrimaryKeyValues[input.Name]) != fmt.Sprint(args[input.Name]) {
				return nil
			}
			continue
		}
		if _, written := args[input.Name]; written {
			if previous, ok := lookupRuleActionSourceValue(plan.instance.Source, input.Name, mapping); ok {
				expected[input.Name] = previous
			}
		}
	}
	return expected
}

// The live evaluation already matched. Check both sides of this particular
// write, so a later update cannot turn an unrelated edit into a transition.
func skipUnchangedBranch(branch *interfaces.RuleBranch, event *interfaces.RuleTriggerEvent) bool {
	if branch == nil || !branch.OnlyOnEnter || event == nil || event.Event != interfaces.RULE_TRIGGER_EVENT_UPDATE {
		return false
	}
	if event.Before == nil || len(event.Changes) == 0 || !validTransitionCondition(branch.Condition) {
		return true
	}
	after := make(map[string]any, len(event.Before))
	for name, value := range event.Before {
		after[name] = value
	}
	for name, value := range event.Changes {
		after[name] = value
	}
	return matchesSnapshot(branch.Condition, event.Before) || !matchesSnapshot(branch.Condition, after)
}
