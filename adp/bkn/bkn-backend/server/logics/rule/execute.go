// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"go.opentelemetry.io/otel/codes"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// ruleFunctionExecutionTimeoutSeconds is the execution-factory proxy timeout for a rule-invoked
// function. Functions called from a rule are synchronous and may run longer than an HTTP request.
const ruleFunctionExecutionTimeoutSeconds = 300

// ruleExecutionPlan is one matched instance and the action it will apply. Targets are resolved once,
// before any write, so the write-limit preflight and the apply pass agree.
type ruleExecutionPlan struct {
	instance *ruleInstanceResult
	action   *interfaces.RuleAction
	targets  []*ruleUpdateTarget
}

// ExecuteRule performs a real execution: every matched instance runs its branch action and the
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
	if missing := missingRuleIdentities(evaluation, identities); len(missing) > 0 {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_InstanceNotFound).
			WithDescription(map[string]any{
				"objectTypeID": evaluation.objectType.OTID,
				"count":        len(missing),
				"identities":   strings.Join(missingDisplayed(missing, 10), ", "),
			})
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

// buildRuleExecutionPlans resolves the action of every matched instance. An update_property action
// resolves all of its targets here, before the write-limit check, so the count is exact.
func (rs *ruleService) buildRuleExecutionPlans(ctx context.Context, knID string, branch string,
	evaluation *ruleEvaluationContext) ([]*ruleExecutionPlan, error) {
	resolver := evaluation.resolver
	if resolver == nil {
		resolver = newRuleRelationResolver(ctx, rs, knID, branch, evaluation.objectType, evaluation.mapping)
	}

	plans := make([]*ruleExecutionPlan, 0, len(evaluation.instances))
	for _, instance := range evaluation.instances {
		if !instance.Matched {
			continue
		}
		if instance.BranchIndex < 0 || instance.BranchIndex >= len(evaluation.rule.Branches) {
			return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError_ExecuteFailed).
				WithErrorDetails(fmt.Sprintf("matched instance %s has an invalid branch index %d",
					instance.InstanceID, instance.BranchIndex))
		}
		branchDef := evaluation.rule.Branches[instance.BranchIndex]
		if branchDef == nil || branchDef.Action == nil {
			return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError_ExecuteFailed).
				WithErrorDetails(fmt.Sprintf("branch %d has no action", instance.BranchIndex))
		}
		plan := &ruleExecutionPlan{instance: instance, action: branchDef.Action}
		if branchDef.Action.Kind == interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY {
			targets, err := resolveRuleUpdateTargets(ctx, branchDef.Action, instance,
				evaluation.objectType, evaluation.mapping, instance.ConditionScopes,
				instance.Witnesses, resolver)
			if err != nil {
				return nil, err
			}
			plan.targets = targets
		}
		plans = append(plans, plan)
	}
	return plans, nil
}

// preflightRuleExecution rejects an execution before its first write: it checks the write target
// count, modify permission on every target object type, and the action type / function references.
func (rs *ruleService) preflightRuleExecution(ctx context.Context, knID string, branch string,
	plans []*ruleExecutionPlan) error {
	writeTargets := 0
	objectTypeIDs := map[string]struct{}{}
	actionTypeIDs := map[string]struct{}{}
	functions := map[string]*interfaces.RuleActionFunctionRef{}

	for _, plan := range plans {
		action := plan.action
		switch action.Kind {
		case interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY:
			writeTargets += len(plan.targets)
			for _, target := range plan.targets {
				objectTypeIDs[target.ObjectTypeID] = struct{}{}
			}
		case interfaces.RULE_ACTION_KIND_CREATE_OBJECT:
			writeTargets++
			if target := strings.TrimSpace(action.ObjectTypeID); target != "" {
				objectTypeIDs[target] = struct{}{}
			}
		case interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION:
			if ruleOperationTargetsFunction(action) {
				if action.Function != nil {
					functions[action.Function.BoxID+"\x00"+action.Function.ToolID] = action.Function
				}
				continue
			}
			if actionTypeID := strings.TrimSpace(action.ActionTypeID); actionTypeID != "" {
				actionTypeIDs[actionTypeID] = struct{}{}
			}
		}
	}

	if writeTargets > interfaces.RuleRunBindingsLimitMax {
		return rest.NewHTTPError(ctx, http.StatusBadRequest,
			berrors.BknBackend_Rule_ExecuteWriteLimitExceeded).
			WithDescription(map[string]any{
				"total": writeTargets,
				"max":   interfaces.RuleRunBindingsLimitMax,
			})
	}

	for _, objectTypeID := range sortedRuleKeys(objectTypeIDs) {
		if err := rs.checkRuleObjectTypeWritePermission(ctx, knID, objectTypeID); err != nil {
			return err
		}
	}

	cache := newRuleValidationCache()
	for _, actionTypeID := range sortedRuleKeys(actionTypeIDs) {
		if _, err := rs.loadRuleActionType(ctx, knID, branch, actionTypeID, cache); err != nil {
			return err
		}
	}
	for _, key := range sortedRuleKeys(functions) {
		if err := rs.validateRuleActionFunction(ctx, functions[key]); err != nil {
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
	planByInstance := make(map[string]*ruleExecutionPlan, len(plans))
	for _, plan := range plans {
		planByInstance[plan.instance.InstanceID] = plan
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
			if plan := planByInstance[instance.InstanceID]; plan != nil {
				entry.Action = rs.applyRuleAction(ctx, knID, branch, plan, evaluation.mapping)
				switch entry.Action.Status {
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

// applyRuleAction applies one resolved plan. It never returns an error: a failure is part of the
// result so the caller can continue with the remaining instances.
func (rs *ruleService) applyRuleAction(ctx context.Context, knID string, branch string,
	plan *ruleExecutionPlan, mapping map[string]string) *interfaces.RuleActionExecution {
	action := plan.action
	switch action.Kind {
	case interfaces.RULE_ACTION_KIND_TEXT:
		execution := &interfaces.RuleActionExecution{
			Kind:   action.Kind,
			Status: interfaces.RULE_EXECUTE_STATUS_SKIPPED,
		}
		if plan.instance.Action != nil {
			execution.Warnings = plan.instance.Action.Warnings
		}
		return execution
	case interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY:
		return rs.applyRuleUpdateProperty(ctx, knID, branch, plan, mapping)
	case interfaces.RULE_ACTION_KIND_CREATE_OBJECT:
		return rs.applyRuleCreateObject(ctx, knID, branch, plan, mapping)
	case interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION:
		return rs.applyRuleOperation(ctx, knID, plan, mapping)
	default:
		return &interfaces.RuleActionExecution{
			Kind:   action.Kind,
			Status: interfaces.RULE_EXECUTE_STATUS_FAILED,
			Error:  fmt.Sprintf("unsupported action kind %q", action.Kind),
		}
	}
}

// applyRuleUpdateProperty writes every resolved target. Each target keeps its own status, and a
// property whose value could not be resolved is skipped rather than written as null.
func (rs *ruleService) applyRuleUpdateProperty(ctx context.Context, knID string, branch string,
	plan *ruleExecutionPlan, subjectMapping map[string]string) *interfaces.RuleActionExecution {
	action := plan.action
	subject := plan.instance
	execution := &interfaces.RuleActionExecution{Kind: action.Kind}
	if len(plan.targets) == 0 {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_SKIPPED
		execution.Warnings = []string{
			fmt.Sprintf("update_target_empty:%s", ruleUpdateTargetScopeKey(action)),
		}
		return execution
	}

	execution.UpdateTotal = len(plan.targets)
	execution.Updates = make([]*interfaces.RuleActionExecutionUpdate, 0, len(plan.targets))
	if rs.ots == nil {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
		execution.Error = "object type service is not configured"
		return execution
	}

	for _, target := range plan.targets {
		update := &interfaces.RuleActionExecutionUpdate{
			RuleActionPreviewUpdate: &interfaces.RuleActionPreviewUpdate{
				TargetKind:        target.Kind,
				ObjectTypeID:      target.ObjectTypeID,
				RelationTypeID:    target.RelationTypeID,
				RelationDirection: target.RelationDirection,
				InstanceID:        target.InstanceID,
				InstanceDisplay:   target.Display,
				PrimaryKeyValues:  target.PrimaryKeyValues,
				Properties:        make([]*interfaces.RuleActionPreviewUpdateValue, 0, len(action.Properties)),
			},
		}
		values := make(map[string]any, len(action.Properties))
		expected := make(map[string]any, len(action.Properties))
		skippedValues := 0
		for _, entry := range action.Properties {
			if entry == nil {
				continue
			}
			property := strings.TrimSpace(entry.Property)
			previous, previousExists := lookupRuleActionSourceValue(target.Source, property, target.Mapping)
			sourceKind := ruleActionValueSourceKind(entry.Value)
			value, warning := resolveRuleActionValue(entry.Value, subject.Source, subjectMapping)
			if sourceKind == interfaces.RULE_ACTION_VALUE_SOURCE_TARGET_PROPERTY {
				value, warning = resolveRuleTargetPropertyValue(entry.Value, target)
			}
			update.Properties = append(update.Properties, &interfaces.RuleActionPreviewUpdateValue{
				Property:   property,
				Previous:   previous,
				Value:      value,
				SourceKind: sourceKind,
				Warning:    warning,
			})
			if warning != "" {
				skippedValues++
				continue
			}
			values[property] = value
			if previousExists {
				expected[property] = previous
			}
		}

		if len(values) == 0 {
			update.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
			update.Error = "no property value could be resolved"
		} else {
			_, err := rs.ots.UpdateObjectInstanceProperties(ctx, knID, branch, target.ObjectTypeID,
				&interfaces.ObjectInstancePropertyUpdateRequest{
					Branch:                branch,
					PrimaryKeyValues:      target.PrimaryKeyValues,
					Properties:            values,
					ExpectedCurrentValues: expected,
				})
			switch {
			case err != nil:
				update.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
				update.Error = err.Error()
			case skippedValues > 0:
				update.Status = interfaces.RULE_EXECUTE_STATUS_PARTIAL
			default:
				update.Status = interfaces.RULE_EXECUTE_STATUS_SUCCEEDED
			}
		}
		execution.Updates = append(execution.Updates, update)
	}

	succeeded, partialCount := 0, 0
	for _, update := range execution.Updates {
		switch update.Status {
		case interfaces.RULE_EXECUTE_STATUS_SUCCEEDED:
			succeeded++
		case interfaces.RULE_EXECUTE_STATUS_PARTIAL:
			partialCount++
		}
	}
	switch {
	case succeeded == len(execution.Updates):
		execution.Status = interfaces.RULE_EXECUTE_STATUS_SUCCEEDED
	case succeeded == 0 && partialCount == 0:
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
	default:
		execution.Status = interfaces.RULE_EXECUTE_STATUS_PARTIAL
	}
	return execution
}

// applyRuleCreateObject creates one instance per matched subject. A property that cannot be
// resolved aborts the creation: a partially filled object is worse than no object.
func (rs *ruleService) applyRuleCreateObject(ctx context.Context, knID string, branch string,
	plan *ruleExecutionPlan, mapping map[string]string) *interfaces.RuleActionExecution {
	action := plan.action
	execution := &interfaces.RuleActionExecution{Kind: action.Kind}
	properties := make(map[string]any, len(action.Properties))
	warnings := make([]string, 0)
	for _, entry := range action.Properties {
		if entry == nil {
			continue
		}
		value, warning := resolveRuleActionValue(entry.Value, plan.instance.Source, mapping)
		if warning != "" {
			warnings = append(warnings, warning)
			continue
		}
		properties[strings.TrimSpace(entry.Property)] = value
	}
	execution.Warnings = uniqueRuleActionWarnings(warnings)
	if len(warnings) > 0 {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
		execution.Error = fmt.Sprintf("unresolved_property:%s", strings.Join(execution.Warnings, ", "))
		return execution
	}
	if rs.ots == nil {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
		execution.Error = "object type service is not configured"
		return execution
	}

	result, err := rs.ots.CreateObjectInstance(ctx, knID, branch, strings.TrimSpace(action.ObjectTypeID),
		&interfaces.ObjectInstanceCreateRequest{Branch: branch, Properties: properties})
	if err != nil {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
		execution.Error = err.Error()
		return execution
	}
	execution.Status = interfaces.RULE_EXECUTE_STATUS_SUCCEEDED
	execution.Created = &interfaces.RuleCreatedInstance{
		ObjectTypeID:     strings.TrimSpace(action.ObjectTypeID),
		InstanceID:       result.InstanceID,
		PrimaryKeyValues: result.PrimaryKeyValues,
	}
	return execution
}

// applyRuleOperation runs an action type or a function once per matched instance. An action type is
// asynchronous: being accepted is the result, and the final outcome lives in its execution record.
func (rs *ruleService) applyRuleOperation(ctx context.Context, knID string,
	plan *ruleExecutionPlan, mapping map[string]string) *interfaces.RuleActionExecution {
	action := plan.action
	execution := &interfaces.RuleActionExecution{Kind: action.Kind}
	parameters := make(map[string]any, len(action.Parameters))
	warnings := make([]string, 0)
	for _, entry := range action.Parameters {
		if entry == nil {
			continue
		}
		value, warning := resolveRuleActionValue(entry.Value, plan.instance.Source, mapping)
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

	if ruleOperationTargetsFunction(action) {
		return rs.applyRuleFunction(ctx, plan, parameters, execution)
	}
	if rs.aea == nil {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
		execution.Error = "action execution access is not configured"
		return execution
	}
	result, err := rs.aea.ExecuteAction(ctx, interfaces.ActionExecutionRequest{
		KNID:               knID,
		ActionTypeID:       strings.TrimSpace(action.ActionTypeID),
		TriggerType:        interfaces.RULE_EXECUTE_TRIGGER_TYPE,
		InstanceIdentities: []map[string]any{plan.instance.PrimaryKeyValues},
		DynamicParams:      parameters,
	})
	if err != nil {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
		execution.Error = err.Error()
		return execution
	}
	execution.Status = interfaces.RULE_EXECUTE_STATUS_ACCEPTED
	if result != nil {
		execution.ExecutionID = result.ExecutionID
	}
	return execution
}

// applyRuleFunction calls an execution-factory tool through the tool proxy. The proxy reports the
// tool answer, which may carry an exit code; a non-zero exit code is a failure.
func (rs *ruleService) applyRuleFunction(ctx context.Context, plan *ruleExecutionPlan,
	parameters map[string]any, execution *interfaces.RuleActionExecution) *interfaces.RuleActionExecution {
	action := plan.action
	if action.Function == nil || strings.TrimSpace(action.Function.BoxID) == "" ||
		strings.TrimSpace(action.Function.ToolID) == "" {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
		execution.Error = "function reference is incomplete"
		return execution
	}
	if rs.aoa == nil {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
		execution.Error = "agent operator access is not configured"
		return execution
	}
	body, err := rs.aoa.ExecuteTool(ctx, action.Function.BoxID, action.Function.ToolID,
		interfaces.ToolExecutionRequest{
			Body:    parameters,
			Timeout: ruleFunctionExecutionTimeoutSeconds,
		})
	if err != nil {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
		execution.Error = err.Error()
		return execution
	}
	if failure := ruleFunctionExitFailure(body); failure != "" {
		execution.Status = interfaces.RULE_EXECUTE_STATUS_FAILED
		execution.Error = failure
		return execution
	}
	execution.Status = interfaces.RULE_EXECUTE_STATUS_SUCCEEDED
	return execution
}

func ruleOperationTargetsFunction(action *interfaces.RuleAction) bool {
	targetType := action.TargetType
	if targetType == "" {
		targetType = interfaces.RULE_ACTION_TARGET_ACTION_TYPE
	}
	return targetType == interfaces.RULE_ACTION_TARGET_FUNCTION
}

// ruleFunctionExitFailure reports a non-zero exit code in a function answer, or "" when the answer
// carries no exit code.
func ruleFunctionExitFailure(body any) string {
	values, ok := body.(map[string]any)
	if !ok {
		return ""
	}
	for _, key := range []string{"exit_code", "exitCode"} {
		value, exists := values[key]
		if !exists {
			continue
		}
		if code, parsed := ruleExitCode(value); parsed && code != 0 {
			return fmt.Sprintf("function exited with code %d", code)
		}
	}
	return ""
}

func ruleExitCode(value any) (int64, bool) {
	switch typed := value.(type) {
	case json.Number:
		code, err := typed.Int64()
		return code, err == nil
	case float64:
		return int64(typed), true
	case float32:
		return int64(typed), true
	case int:
		return int64(typed), true
	case int32:
		return int64(typed), true
	case int64:
		return typed, true
	case string:
		code, err := strconv.ParseInt(strings.TrimSpace(typed), 10, 64)
		return code, err == nil
	default:
		return 0, false
	}
}
