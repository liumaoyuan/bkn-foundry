// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"strconv"
	"strings"

	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/otellog"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"go.opentelemetry.io/otel/codes"

	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
)

// ruleInstanceResult is one evaluated object instance and its conclusion.
//
// ConditionScopes and Witnesses are kept for a real execution: they tell it which relation scopes
// the matched branch referenced and which related instances witnessed the match, so update targets
// resolve to the same instances the trial run previewed. They are never serialised.
type ruleInstanceResult struct {
	skipTransition   bool
	comparisonLimits map[*interfaces.RuleCondition]*big.Rat
	InstanceID       string
	PrimaryKeyValues map[string]any
	Display          string
	Source           map[string]any
	Matched          bool
	BranchIndex      int
	Action           *interfaces.RuleActionPreview
	Actions          []*interfaces.RuleActionPreview
	ConditionScopes  map[string]struct{}
	Witnesses        map[string]map[string]*ruleRelatedInstance
}

// ruleEvaluationContext carries everything one run needs.
type ruleEvaluationContext struct {
	rule       *interfaces.RuleDefinition
	objectType *interfaces.ObjectType
	indexName  string
	mapping    map[string]string
	instances  []*ruleInstanceResult
	resolver   *ruleRelationResolver
}

// ruleRunIdentity is one requested instance: the canonical key used to match returned instances,
// and a readable form for error messages.
type ruleRunIdentity struct {
	Key     string
	Display string
}

func (rs *ruleService) RunRule(ctx context.Context, knID string, ruleID string,
	request interfaces.RuleRunRequest) (*interfaces.RuleRunResult, error) {
	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "RunRule")
	defer span.End()

	if err := validateRuleRunRequest(ctx, request); err != nil {
		return nil, err
	}

	branch := request.Branch
	if branch == "" {
		branch = interfaces.MAIN_BRANCH
	}
	if err := rs.checkKNPermission(ctx, knID, interfaces.OPERATION_TYPE_VIEW_DETAIL); err != nil {
		return nil, err
	}

	evaluation, identities, err := rs.runEvaluation(ctx, knID, branch, ruleID, request)
	if err != nil {
		return nil, err
	}

	missing := missingRuleIdentities(evaluation, identities)
	if len(missing) > 0 {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_InstanceNotFound).
			WithDescription(map[string]any{
				"objectTypeID": evaluation.objectType.OTID,
				"count":        len(missing),
				"identities":   strings.Join(missingDisplayed(missing, 10), ", "),
			})
	}

	span.SetStatus(codes.Ok, "")
	return buildRuleRunResult(evaluation, request, len(identities) == 1), nil
}

// validateRuleRunRequest rejects empty or oversized identity lists before any I/O.
func validateRuleRunRequest(ctx context.Context, request interfaces.RuleRunRequest) error {
	invalid := func(name string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, name, data))
	}

	if len(request.InstanceIdentities) == 0 {
		return invalid("InstanceIdentitiesRequired", nil)
	}
	if len(request.InstanceIdentities) > interfaces.RuleRunInstanceLimitMax {
		return invalid("InstanceIdentitiesLimitExceeded", map[string]any{
			"max": interfaces.RuleRunInstanceLimitMax,
		})
	}
	if request.TraceLimit != nil && *request.TraceLimit < 0 {
		return invalid("TraceLimitInvalid", nil)
	}
	return nil
}

// missingDisplayed caps how many missing identities one error message lists.
func missingDisplayed(missing []string, max int) []string {
	if len(missing) <= max {
		return missing
	}
	return missing[:max]
}

// runEvaluation loads the rule and the target object type, then evaluates the branches that address
// that object type. Identities are validated and deduplicated before any query runs.
func (rs *ruleService) runEvaluation(ctx context.Context, knID string, branch string,
	ruleID string, request interfaces.RuleRunRequest) (*ruleEvaluationContext, []ruleRunIdentity, error) {
	rules, err := rs.ra.GetRulesByIDs(ctx, knID, branch, []string{ruleID})
	if err != nil {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_GetRulesByIDsFailed).WithErrorDetails(err.Error())
	}
	if len(rules) == 0 {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_RuleNotFound)
	}
	rule := rules[0]
	if isDeleteRule(rule) {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "BranchInvalid", nil))
	}
	if rule.Status != interfaces.RULE_STATUS_ENABLED {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_RuleNotEnabled).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "RuleNotEnabled", nil))
	}
	if rule.ConclusionType != interfaces.RULE_CONCLUSION_TYPE_ACTION {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "ConclusionTypeInvalid", nil))
	}

	targetObjectTypeID, resolveErr := resolveRuleRunObjectType(ctx, rule, request.ObjectTypeID)
	if resolveErr != nil {
		return nil, nil, resolveErr
	}

	objectTypes, err := rs.ota.GetObjectTypesByIDs(ctx, nil, knID, branch, []string{targetObjectTypeID})
	if err != nil {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	if len(objectTypes) == 0 {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_ObjectTypeNotFound).
			WithDescription(map[string]any{"objectTypeID": targetObjectTypeID})
	}
	objectType := objectTypes[0]
	indexName, resolveErr := rs.objectTypeIndexName(ctx, objectType)
	if resolveErr != nil {
		return nil, nil, resolveErr
	}
	if indexName == "" {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_ObjectTypeIndexNotFound).
			WithDescription(map[string]any{"objectTypeID": targetObjectTypeID})
	}

	fieldsMap, mapping := buildRuleConditionFields(objectType)

	// The base condition selects exactly the requested instances and narrows every branch query.
	base, unique, err := buildRuleInstanceBase(ctx, objectType, mapping, request.InstanceIdentities)
	if err != nil {
		return nil, nil, err
	}

	// Every requested instance is read before any branch runs, so an instance that matches no
	// branch is reported as unmatched rather than as a "not found" error.
	baseInstances, err := rs.searchRuleInstances(ctx, objectType, indexName, mapping, base,
		fieldsMap, len(unique))
	if err != nil {
		return nil, nil, err
	}

	evaluation := &ruleEvaluationContext{
		rule:       rule,
		objectType: objectType,
		indexName:  indexName,
		mapping:    mapping,
	}

	var instances []*ruleInstanceResult
	if ruleRunNeedsSetEvaluation(rule, targetObjectTypeID) {
		resolver := newRuleRelationResolver(ctx, rs, knID, branch, objectType, mapping)
		instances, err = rs.evaluateScopedBranches(ctx, knID, branch, rule,
			targetObjectTypeID, objectType, indexName, fieldsMap, mapping, base, baseInstances, resolver)
		// Keep the resolver so execution can reuse the cached relation metadata.
		evaluation.resolver = resolver
	} else {
		instances, err = rs.evaluateSubjectBranches(ctx, knID, branch, rule,
			targetObjectTypeID, objectType, indexName, fieldsMap, mapping, base, baseInstances)
	}
	if err != nil {
		return nil, nil, err
	}
	evaluation.instances = instances
	return evaluation, unique, nil
}

// ruleRunNeedsSetEvaluation reports whether the run must use set/witness evaluation. Only rules
// whose conditions and update targets stay on the subject can keep the single-query path.
func ruleRunNeedsSetEvaluation(rule *interfaces.RuleDefinition, objectTypeID string) bool {
	for _, branch := range rule.Branches {
		if branch == nil || strings.TrimSpace(branch.ObjectTypeID) != objectTypeID {
			continue
		}
		if ruleConditionHasAssociatedLeaf(branch.Condition) {
			return true
		}
		for _, leaf := range collectRuleConditionLeaves(branch.Condition) {
			if leaf.CompareProperty != nil {
				return true
			}
		}
		for _, action := range branch.ActionList() {
			if ruleActionUpdatesRelatedTarget(action) {
				return true
			}
		}
	}
	return false
}

func ruleActionUpdatesRelatedTarget(action *interfaces.RuleAction) bool {
	return action != nil && action.Kind == interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY &&
		strings.TrimSpace(action.UpdateTargetRelationTypeID) != ""
}

// resolveRuleRunObjectType picks the object type one run evaluates. A caller-supplied type must be
// addressed by at least one branch; otherwise a rule spanning several object types requires an
// explicit selection.
func resolveRuleRunObjectType(ctx context.Context, rule *interfaces.RuleDefinition,
	requested string) (string, error) {
	invalid := func(key string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, key, data))
	}

	objectTypeIDs := ruleBranchObjectTypeIDs(rule.Branches)
	requested = strings.TrimSpace(requested)
	if requested != "" {
		for _, objectTypeID := range objectTypeIDs {
			if objectTypeID == requested {
				return requested, nil
			}
		}
		return "", invalid("RunObjectTypeNotUsed", map[string]any{"objectTypeID": requested})
	}
	switch len(objectTypeIDs) {
	case 0:
		return "", invalid("BranchRequired", nil)
	case 1:
		return objectTypeIDs[0], nil
	default:
		return "", invalid("RunObjectTypeRequired", nil)
	}
}

// ruleBranchObjectTypeIDs lists the distinct object types the branches address, in order.
func ruleBranchObjectTypeIDs(branches []*interfaces.RuleBranch) []string {
	objectTypeIDs := make([]string, 0, len(branches))
	seen := make(map[string]struct{}, len(branches))
	for _, branch := range branches {
		if branch == nil {
			continue
		}
		objectTypeID := strings.TrimSpace(branch.ObjectTypeID)
		if objectTypeID == "" {
			continue
		}
		if _, duplicate := seen[objectTypeID]; duplicate {
			continue
		}
		seen[objectTypeID] = struct{}{}
		objectTypeIDs = append(objectTypeIDs, objectTypeID)
	}
	return objectTypeIDs
}

// buildRuleInstanceBase turns the requested identities into one condition that selects exactly
// them: an identity is an equality (AND for composite keys) and several identities are OR-ed.
// Identities that address the same instance are deduplicated silently, and the canonical keys are
// returned in request order.
func buildRuleInstanceBase(ctx context.Context, objectType *interfaces.ObjectType,
	mapping map[string]string, identities []map[string]any) (*cond.CondCfg, []ruleRunIdentity, error) {
	subConds := make([]*cond.CondCfg, 0, len(identities))
	unique := make([]ruleRunIdentity, 0, len(identities))
	seen := make(map[string]struct{}, len(identities))
	for _, identity := range identities {
		normalized, err := normalizeRulePrimaryKeyValues(ctx, objectType, identity)
		if err != nil {
			return nil, nil, err
		}
		key := ruleIdentityKey(objectType, normalized)
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		unique = append(unique, ruleRunIdentity{
			Key:     key,
			Display: formatRuleIdentityDisplay(objectType, normalized),
		})
		condition, err := buildRulePrimaryKeyCondition(ctx, objectType, mapping, normalized)
		if err != nil {
			return nil, nil, err
		}
		subConds = append(subConds, condition)
	}
	if len(subConds) == 1 {
		return subConds[0], unique, nil
	}
	return &cond.CondCfg{Operation: cond.OperationOr, SubConds: subConds}, unique, nil
}

// ruleIdentityKey derives the identity string ruleInstanceIdentity produces for a source document,
// so requested identities can be matched against returned instances.
func ruleIdentityKey(objectType *interfaces.ObjectType, normalized map[string]any) string {
	values := make([]string, 0, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		values = append(values, fmt.Sprint(normalized[primaryKey]))
	}
	return strings.Join(values, "|")
}

// formatRuleIdentityDisplay renders an identity for an error message, e.g. "order_id=o-1".
func formatRuleIdentityDisplay(objectType *interfaces.ObjectType, normalized map[string]any) string {
	parts := make([]string, 0, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		parts = append(parts, fmt.Sprintf("%s=%v", primaryKey, normalized[primaryKey]))
	}
	return strings.Join(parts, ",")
}

// objectTypeIndexName resolves the OpenSearch index that stores the object type's instances. The
// instances live in the local index of the data resource the object type is bound to; BKN does not
// maintain a separate per-object-type index. An empty name means the object type has no readable,
// available resource index.
func (rs *ruleService) objectTypeIndexName(ctx context.Context,
	objectType *interfaces.ObjectType) (string, error) {
	if objectType.DataSource == nil || objectType.DataSource.ID == "" ||
		objectType.DataSource.Type != interfaces.DATA_SOURCE_TYPE_RESOURCE || rs.vba == nil {
		return "", nil
	}
	resource, err := rs.vba.GetResourceByID(ctx, objectType.DataSource.ID)
	if err != nil {
		otellog.LogWarn(ctx, fmt.Sprintf("Rule evaluation could not read vega Resource %s, error: %v",
			objectType.DataSource.ID, err))
		return "", rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	if resource == nil || resource.LocalIndexStatus != interfaces.ResourceLocalIndexStatusAvailable {
		return "", nil
	}
	return strings.TrimSpace(resource.LocalIndexName), nil
}

// evaluateSubjectBranches applies the ordered branches that address the target object type when
// neither the conditions nor their update targets leave the subject. Every query keeps the base
// condition, so only requested instances can match.
func (rs *ruleService) evaluateSubjectBranches(ctx context.Context, knID string, branch string,
	rule *interfaces.RuleDefinition, targetObjectTypeID string, objectType *interfaces.ObjectType,
	indexName string, fieldsMap map[string]*cond.ViewField, mapping map[string]string,
	base *cond.CondCfg, baseInstances []*ruleInstanceResult) ([]*ruleInstanceResult, error) {
	byID := make(map[string]*ruleInstanceResult, len(baseInstances))
	ordered := make([]*ruleInstanceResult, 0, len(baseInstances))
	for _, instance := range baseInstances {
		instance.Matched = false
		instance.BranchIndex = -1
		instance.Action, instance.Actions = nil, nil
		byID[instance.InstanceID] = instance
		ordered = append(ordered, instance)
	}

	matchedCount := 0
	for index, branchDef := range rule.Branches {
		if matchedCount >= len(baseInstances) {
			break
		}
		if branchDef == nil || branchDef.Condition == nil ||
			strings.TrimSpace(branchDef.ObjectTypeID) != targetObjectTypeID {
			continue
		}
		converted, err := ruleConditionToCondCfg(ctx, branchDef.Condition)
		if err != nil {
			return nil, err
		}
		rewriteConditionFields(converted, mapping)
		matches, err := rs.searchRuleInstances(ctx, objectType, indexName, mapping,
			combineRuleConditions(base, converted), fieldsMap, len(baseInstances))
		if err != nil {
			return nil, err
		}
		conditionScopes := ruleConditionScopeKeys(branchDef.Condition)
		for _, match := range matches {
			instance := byID[match.InstanceID]
			if instance == nil || instance.Matched {
				continue
			}
			previewErr := rs.previewBranchActions(ctx, knID, branch, branchDef.ActionList(),
				instance, objectType, mapping, conditionScopes, nil, nil)
			if previewErr != nil {
				return nil, previewErr
			}
			instance.Matched = true
			instance.BranchIndex = index
			instance.ConditionScopes = conditionScopes
			matchedCount++
		}
	}
	return ordered, nil
}

// ruleBranchMatch is one subject already assigned to a branch by set evaluation.
type ruleBranchMatch struct {
	branchIndex     int
	actions         []*interfaces.RuleAction
	conditionScopes map[string]struct{}
	witnesses       map[string]map[string]*ruleRelatedInstance
}

// evaluateScopedBranches evaluates a rule whose conditions or update targets reach a related
// object type. Leaf truth values still come from OpenSearch; memory only combines result sets and
// keeps the related instances that witnessed each match.
func (rs *ruleService) evaluateScopedBranches(ctx context.Context, knID string, branch string,
	rule *interfaces.RuleDefinition, targetObjectTypeID string, objectType *interfaces.ObjectType,
	indexName string, fieldsMap map[string]*cond.ViewField, mapping map[string]string,
	base *cond.CondCfg, baseInstances []*ruleInstanceResult,
	resolver *ruleRelationResolver) ([]*ruleInstanceResult, error) {
	evaluator := newRuleConditionEvaluator(ctx, rs, objectType, indexName, fieldsMap, mapping, base,
		baseInstances, resolver)

	byID := make(map[string]*ruleInstanceResult, len(baseInstances))
	ordered := make([]*ruleInstanceResult, 0, len(baseInstances))
	for _, instance := range baseInstances {
		instance.Matched = false
		instance.BranchIndex = -1
		instance.Action, instance.Actions = nil, nil
		byID[instance.InstanceID] = instance
		ordered = append(ordered, instance)
	}

	matches := make(map[string]*ruleBranchMatch, len(baseInstances))
	for index, branchDef := range rule.Branches {
		if len(matches) >= len(baseInstances) {
			break
		}
		if branchDef == nil || branchDef.Condition == nil ||
			strings.TrimSpace(branchDef.ObjectTypeID) != targetObjectTypeID {
			continue
		}
		result, err := evaluator.evaluate(branchDef.Condition)
		if err != nil {
			return nil, err
		}
		for subjectID := range result.matched {
			if _, assigned := matches[subjectID]; assigned {
				continue
			}
			matches[subjectID] = &ruleBranchMatch{
				branchIndex:     index,
				actions:         branchDef.ActionList(),
				conditionScopes: ruleConditionScopeKeys(branchDef.Condition),
				witnesses:       result.witnesses[subjectID],
			}
		}
	}

	for subjectID, match := range matches {
		instance := byID[subjectID]
		if instance == nil {
			continue
		}
		err := rs.previewBranchActions(ctx, knID, branch, match.actions, instance,
			objectType, mapping, match.conditionScopes, match.witnesses, resolver)
		if err != nil {
			return nil, err
		}
		instance.Matched = true
		instance.BranchIndex = match.branchIndex
		instance.ConditionScopes = match.conditionScopes
		instance.Witnesses = match.witnesses
	}
	return ordered, nil
}

func (rs *ruleService) previewBranchActions(ctx context.Context, knID string, branch string,
	actions []*interfaces.RuleAction, instance *ruleInstanceResult,
	objectType *interfaces.ObjectType, mapping map[string]string,
	conditionScopes map[string]struct{},
	witnesses map[string]map[string]*ruleRelatedInstance,
	resolver *ruleRelationResolver) error {
	for _, action := range actions {
		preview, err := rs.buildRuleMatchedActionPreview(ctx, knID, branch, action, instance,
			objectType, mapping, conditionScopes, witnesses, resolver)
		if err != nil {
			return err
		}
		if len(actions) == 1 {
			instance.Action = preview
		} else {
			instance.Actions = append(instance.Actions, preview)
		}
	}
	return nil
}

// buildRuleMatchedActionPreview renders one action for one matched instance. An update_property
// action additionally resolves its targets, using the related instances that witnessed the match.
func (rs *ruleService) buildRuleMatchedActionPreview(ctx context.Context, knID string, branch string,
	action *interfaces.RuleAction, instance *ruleInstanceResult,
	objectType *interfaces.ObjectType, mapping map[string]string,
	conditionScopes map[string]struct{},
	witnesses map[string]map[string]*ruleRelatedInstance,
	resolver *ruleRelationResolver) (*interfaces.RuleActionPreview, error) {
	preview := buildRuleActionPreviewWithWitnesses(action, mapping, instance.Source, witnesses, instance.PrimaryKeyValues)
	if preview == nil || action.Kind != interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY {
		return preview, nil
	}
	if resolver == nil {
		resolver = newRuleRelationResolver(ctx, rs, knID, branch, objectType, mapping)
	}
	if err := rs.buildRuleUpdatePreview(ctx, preview, action, instance, objectType, mapping,
		conditionScopes, witnesses, resolver); err != nil {
		return nil, err
	}
	preview.Warnings = uniqueRuleActionWarnings(preview.Warnings)
	return preview, nil
}

// buildRuleActionPreview resolves one action against an instance's source document. Missing
// instance properties stay as {{property}} placeholders and are reported in Warnings. Building a
// preview never creates an object, runs an action type, or calls the execution factory.
func buildRuleActionPreview(action *interfaces.RuleAction, mapping map[string]string,
	source map[string]any) *interfaces.RuleActionPreview {
	return buildRuleActionPreviewWithWitnesses(action, mapping, source, nil, nil)
}

func buildRuleActionPreviewWithWitnesses(action *interfaces.RuleAction, mapping map[string]string,
	source map[string]any, witnesses map[string]map[string]*ruleRelatedInstance, keys map[string]any) *interfaces.RuleActionPreview {
	if action == nil {
		return nil
	}
	preview := &interfaces.RuleActionPreview{Kind: action.Kind}
	switch action.Kind {
	case interfaces.RULE_ACTION_KIND_TEXT:
		preview.Text, preview.Warnings = renderRuleActionTemplate(action.Template, source, mapping)
	case interfaces.RULE_ACTION_KIND_CREATE_OBJECT:
		preview.ObjectTypeID = action.ObjectTypeID
		preview.Properties = make([]*interfaces.RuleActionPreviewValue, 0, len(action.Properties))
		for _, entry := range action.Properties {
			if entry == nil {
				continue
			}
			value, warning := resolveRuleActionValue(entry.Value, source, mapping)
			if warning != "" {
				preview.Warnings = append(preview.Warnings, warning)
			}
			preview.Properties = append(preview.Properties, &interfaces.RuleActionPreviewValue{
				Property: entry.Property,
				Value:    value,
			})
		}
	case interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION:
		preview.TargetType = action.TargetType
		if preview.TargetType == "" {
			preview.TargetType = interfaces.RULE_ACTION_TARGET_ACTION_TYPE
		}
		preview.ActionTypeID = action.ActionTypeID
		preview.Function = action.Function
		preview.Parameters = make([]*interfaces.RuleActionPreviewValue, 0, len(action.Parameters))
		for _, entry := range action.Parameters {
			if entry == nil {
				continue
			}
			value, warning := resolveBranchActionValue(entry.Value, source, mapping, witnesses, keys)
			if warning != "" {
				preview.Warnings = append(preview.Warnings, warning)
			}
			preview.Parameters = append(preview.Parameters, &interfaces.RuleActionPreviewValue{
				Name:  entry.Name,
				Value: value,
			})
		}
	}
	preview.Warnings = uniqueRuleActionWarnings(preview.Warnings)
	return preview
}

// renderRuleActionTemplate replaces {{property}} placeholders with instance values. Unknown
// properties keep their placeholder and are reported as warnings.
func renderRuleActionTemplate(template string, source map[string]any,
	mapping map[string]string) (string, []string) {
	if !strings.Contains(template, "{{") {
		return template, nil
	}
	warnings := make([]string, 0)
	rendered := ruleActionTemplatePattern.ReplaceAllStringFunc(template, func(placeholder string) string {
		match := ruleActionTemplatePattern.FindStringSubmatch(placeholder)
		if len(match) < 2 {
			return placeholder
		}
		property := strings.TrimSpace(match[1])
		value, exists := lookupRuleActionSourceValue(source, property, mapping)
		if !exists || value == nil {
			warnings = append(warnings, property)
			return placeholder
		}
		return formatRuleActionValue(value)
	})
	return rendered, warnings
}

// A scalar input cannot select an arbitrary related instance when several witnesses match.
func resolveBranchActionValue(value *interfaces.RuleActionValueSource, source map[string]any,
	mapping map[string]string, witnesses map[string]map[string]*ruleRelatedInstance, keys map[string]any) (any, string) {
	if value != nil && value.Kind == interfaces.RULE_ACTION_VALUE_SOURCE_AUTO_ID {
		// Previews are read-only. The execution path generates the real ID.
		return "{{auto_id}}", ""
	}
	if value != nil && value.Kind == interfaces.RULE_ACTION_VALUE_SOURCE_BRANCH_INSTANCE {
		if value.Scope == nil {
			return nil, "missing instance scope"
		}
		if value.Scope.IsSubject() {
			if len(keys) == 0 {
				return nil, "missing subject identity"
			}
			return keys, ""
		}
	} else if value == nil || value.Kind != interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY || value.Scope == nil {
		return resolveRuleActionValue(value, source, mapping)
	}
	scope := value.Scope
	matches := witnesses[scope.Key()]
	if len(matches) == 1 {
		for _, match := range matches {
			if match != nil && match.ObjectTypeID == scope.ObjectTypeID {
				if value.Kind == interfaces.RULE_ACTION_VALUE_SOURCE_BRANCH_INSTANCE {
					if len(match.PrimaryKeyValues) == 0 {
						return nil, "missing related identity"
					}
					return match.PrimaryKeyValues, ""
				}
				return resolveRuleActionValue(value, match.Source, match.Mapping)
			}
		}
	}
	return nil, fmt.Sprintf("%s.%s (matches=%d)", scope.Key(), value.Property, len(matches))
}

// resolveRuleActionValue resolves one action value to a constant or an instance property value. The
// second return value names the property whose value could not be resolved, if any.
func resolveRuleActionValue(value *interfaces.RuleActionValueSource, source map[string]any,
	mapping map[string]string) (any, string) {
	if value == nil {
		return nil, ""
	}
	switch value.Kind {
	case "", interfaces.RULE_ACTION_VALUE_SOURCE_CONST:
		return value.Value, ""
	case interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY:
		resolved, exists := lookupRuleActionSourceValue(source, value.Property, mapping)
		if !exists || resolved == nil {
			return nil, value.Property
		}
		return resolved, ""
	default:
		return value.Value, ""
	}
}

// lookupRuleActionSourceValue reads a property from a source document using the property-to-index
// field mapping.
func lookupRuleActionSourceValue(source map[string]any, property string,
	mapping map[string]string) (any, bool) {
	property = strings.TrimSpace(property)
	if property == "" {
		return nil, false
	}
	if mapping != nil {
		if indexFieldName, exists := mapping[property]; exists {
			if value, found := source[indexFieldName]; found {
				return value, true
			}
		}
	}
	value, exists := source[property]
	return value, exists
}

// formatRuleActionValue renders a resolved instance value for template interpolation.
func formatRuleActionValue(value any) string {
	switch typed := value.(type) {
	case string:
		return typed
	case json.Number:
		return typed.String()
	case bool:
		return strconv.FormatBool(typed)
	case float64:
		return strconv.FormatFloat(typed, 'f', -1, 64)
	default:
		encoded, err := json.Marshal(value)
		if err != nil {
			return fmt.Sprint(value)
		}
		return string(encoded)
	}
}

// uniqueRuleActionWarnings removes duplicate warnings while keeping their first-seen order.
func uniqueRuleActionWarnings(warnings []string) []string {
	if len(warnings) < 2 {
		return warnings
	}
	unique := make([]string, 0, len(warnings))
	seen := make(map[string]struct{}, len(warnings))
	for _, warning := range warnings {
		if _, duplicate := seen[warning]; duplicate {
			continue
		}
		seen[warning] = struct{}{}
		unique = append(unique, warning)
	}
	return unique
}

// searchRuleInstances converts one condition tree into an OpenSearch query and maps the hits to
// instance results. A nil condition queries every instance.
func (rs *ruleService) searchRuleInstances(ctx context.Context, objectType *interfaces.ObjectType,
	indexName string, mapping map[string]string, cfg *cond.CondCfg,
	fieldsMap map[string]*cond.ViewField, size int) ([]*ruleInstanceResult, error) {
	query, err := buildRuleSearchQuery(ctx, cfg, fieldsMap, size)
	if err != nil {
		return nil, err
	}
	hits, err := rs.osa.SearchData(ctx, indexName, query)
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_RunFailed).WithErrorDetails(err.Error())
	}
	instances := make([]*ruleInstanceResult, 0, len(hits))
	for _, hit := range hits {
		instanceID, display := ruleInstanceIdentity(objectType, hit.Source, mapping)
		instances = append(instances, &ruleInstanceResult{
			InstanceID:       instanceID,
			PrimaryKeyValues: rulePrimaryKeyValues(objectType, hit.Source, mapping),
			Display:          display,
			Source:           hit.Source,
			BranchIndex:      -1,
		})
	}
	return instances, nil
}

func buildRuleSearchQuery(ctx context.Context, cfg *cond.CondCfg,
	fieldsMap map[string]*cond.ViewField, size int) (map[string]any, error) {
	query := map[string]any{"size": size, "_source": true, "query": map[string]any{"match_all": map[string]any{}}}
	if cfg == nil {
		return query, nil
	}

	condition, err := cond.NewCondition(ctx, cfg, cond.CUSTOM, fieldsMap)
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_ConditionInvalid).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "ConditionInvalid", map[string]any{"reason": err.Error()}))
	}
	if condition == nil {
		return query, nil
	}
	dsl, err := condition.Convert(ctx, nil)
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_ConditionInvalid).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "ConditionInvalid", map[string]any{"reason": err.Error()}))
	}
	if strings.TrimSpace(dsl) == "" || strings.TrimSpace(dsl) == "{}" {
		return query, nil
	}
	var dslValue map[string]any
	if err = json.Unmarshal([]byte(dsl), &dslValue); err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_ConditionInvalid).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "ConditionInvalid", map[string]any{"reason": err.Error()}))
	}
	query["query"] = dslValue
	return query, nil
}

// buildRulePrimaryKeyCondition turns a primary key map into an equality condition over the mapped
// index fields. Composite keys become an AND of one equality per key.
func buildRulePrimaryKeyCondition(ctx context.Context, objectType *interfaces.ObjectType,
	mapping map[string]string, primaryKeyValues map[string]any) (*cond.CondCfg, error) {
	invalid := func(name string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, name, data))
	}

	normalized, err := normalizeRulePrimaryKeyValues(ctx, objectType, primaryKeyValues)
	if err != nil {
		return nil, err
	}

	subConds := make([]*cond.CondCfg, 0, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		indexField, exists := mapping[primaryKey]
		if !exists {
			return nil, invalid("PrimaryKeyInvalid", map[string]any{"key": primaryKey})
		}
		subConds = append(subConds, &cond.CondCfg{
			Field:     indexField,
			Operation: cond.OperationEq,
			ValueOptCfg: cond.ValueOptCfg{
				ValueFrom: cond.ValueFrom_Const,
				Value:     normalized[primaryKey],
			},
		})
	}

	if len(subConds) == 1 {
		return subConds[0], nil
	}
	return &cond.CondCfg{Operation: cond.OperationAnd, SubConds: subConds}, nil
}

// normalizeRulePrimaryKeyValues validates one identity against the object type's primary keys and
// coerces every value to the type its data property declares.
func normalizeRulePrimaryKeyValues(ctx context.Context, objectType *interfaces.ObjectType,
	primaryKeyValues map[string]any) (map[string]any, error) {
	invalid := func(name string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, name, data))
	}

	if len(objectType.PrimaryKeys) == 0 {
		return nil, invalid("PrimaryKeyUnsupported", nil)
	}

	properties := make(map[string]*interfaces.DataProperty, len(objectType.DataProperties))
	for _, property := range objectType.DataProperties {
		if property != nil && strings.TrimSpace(property.Name) != "" {
			properties[property.Name] = property
		}
	}
	primaryKeys := make(map[string]struct{}, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		primaryKeys[primaryKey] = struct{}{}
	}
	for key := range primaryKeyValues {
		if _, known := primaryKeys[key]; !known {
			return nil, invalid("PrimaryKeyInvalid", map[string]any{"key": key})
		}
	}

	normalized := make(map[string]any, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		value, exists := primaryKeyValues[primaryKey]
		if !exists || isBlankRuleValue(value) {
			return nil, invalid("PrimaryKeyRequired", map[string]any{"key": primaryKey})
		}
		propertyType := ""
		if property := properties[primaryKey]; property != nil {
			propertyType = property.Type
		}
		converted, normErr := normalizeRulePrimaryKeyValue(propertyType, value)
		if normErr != nil {
			return nil, invalid("PrimaryKeyInvalid", map[string]any{"key": primaryKey})
		}
		normalized[primaryKey] = converted
	}
	return normalized, nil
}

// normalizeRulePrimaryKeyValue coerces a caller-supplied primary key value to the type the index
// mapping expects. Callers may send numbers as JSON strings, which is common for identifiers.
func normalizeRulePrimaryKeyValue(propertyType string, value any) (any, error) {
	switch strings.ToLower(strings.TrimSpace(propertyType)) {
	case "integer", "int", "long", "bigint", "unsigned integer", "unsigned_integer":
		return logics.NormalizeInstanceInteger(value)
	case "float", "double", "decimal", "number":
		return normalizeRuleFloat(value)
	case "boolean", "bool":
		return normalizeRuleBool(value)
	default:
		return normalizeRuleString(value)
	}
}

func normalizeRuleFloat(value any) (any, error) {
	switch typed := value.(type) {
	case json.Number:
		return typed.Float64()
	case float64:
		return typed, nil
	case float32:
		return float64(typed), nil
	case int:
		return float64(typed), nil
	case int64:
		return float64(typed), nil
	case string:
		return strconv.ParseFloat(strings.TrimSpace(typed), 64)
	default:
		return nil, fmt.Errorf("unsupported float value type %T", value)
	}
}

func normalizeRuleBool(value any) (any, error) {
	switch typed := value.(type) {
	case bool:
		return typed, nil
	case string:
		parsed, err := strconv.ParseBool(strings.TrimSpace(typed))
		if err != nil {
			return nil, err
		}
		return parsed, nil
	default:
		return nil, fmt.Errorf("unsupported boolean value type %T", value)
	}
}

func normalizeRuleString(value any) (any, error) {
	switch typed := value.(type) {
	case string:
		return typed, nil
	case json.Number:
		return typed.String(), nil
	case bool:
		return strconv.FormatBool(typed), nil
	case float64:
		return strconv.FormatFloat(typed, 'f', -1, 64), nil
	case int:
		return strconv.Itoa(typed), nil
	case int64:
		return strconv.FormatInt(typed, 10), nil
	default:
		return nil, fmt.Errorf("unsupported string value type %T", value)
	}
}

func isBlankRuleValue(value any) bool {
	if value == nil {
		return true
	}
	if text, ok := value.(string); ok {
		return strings.TrimSpace(text) == ""
	}
	return false
}

// cloneCondCfg deep-copies a condition tree. rewriteConditionFields mutates fields in place, so
// every caller-supplied or rule-owned condition must be cloned before it is combined or rewritten.
func cloneCondCfg(in *cond.CondCfg) *cond.CondCfg {
	if in == nil {
		return nil
	}
	out := *in
	out.SubConds = make([]*cond.CondCfg, len(in.SubConds))
	for index, sub := range in.SubConds {
		out.SubConds[index] = cloneCondCfg(sub)
	}
	return &out
}

// combineRuleConditions ANDs a base condition with a branch condition without mutating either.
func combineRuleConditions(base, branch *cond.CondCfg) *cond.CondCfg {
	if base == nil {
		return cloneCondCfg(branch)
	}
	if branch == nil {
		return cloneCondCfg(base)
	}
	return &cond.CondCfg{
		Operation: cond.OperationAnd,
		SubConds:  []*cond.CondCfg{cloneCondCfg(base), cloneCondCfg(branch)},
	}
}

// buildRuleRunResult aggregates instance conclusions into counts plus a bounded trace. The counters
// keep scanned = matched + unmatched. Only matched branches appear in branch_counts.
func buildRuleRunResult(evaluation *ruleEvaluationContext, request interfaces.RuleRunRequest,
	singleMode bool) *interfaces.RuleRunResult {
	rule := evaluation.rule
	objectTypeID := evaluation.objectType.OTID
	branchCounts := make(map[string]int)
	matched := 0
	for _, instance := range evaluation.instances {
		if !instance.Matched {
			continue
		}
		matched++
		branchCounts[strconv.Itoa(instance.BranchIndex)]++
	}
	scanned := len(evaluation.instances)

	traceLimit := interfaces.RuleRunTraceLimitDefault
	if request.TraceLimit != nil {
		traceLimit = *request.TraceLimit
	}
	if traceLimit > interfaces.RuleRunTraceLimitMax {
		traceLimit = interfaces.RuleRunTraceLimitMax
	}
	traceSize := len(evaluation.instances)
	if traceLimit < traceSize {
		traceSize = traceLimit
	}
	trace := make([]*interfaces.RuleRunTraceEntry, 0, traceSize)
	for _, instance := range evaluation.instances[:traceSize] {
		trace = append(trace, &interfaces.RuleRunTraceEntry{
			InstanceID:      instance.InstanceID,
			InstanceDisplay: instance.Display,
			Matched:         instance.Matched,
			ObjectTypeID:    objectTypeID,
			BranchIndex:     instance.BranchIndex,
			Action:          instance.Action,
			Actions:         instance.Actions,
		})
	}

	mode := interfaces.RULE_RUN_MODE_LIST
	if singleMode {
		mode = interfaces.RULE_RUN_MODE_SINGLE
	}
	result := &interfaces.RuleRunResult{
		Mode:           mode,
		RuleID:         rule.RuleID,
		RuleVersion:    rule.RuleVersion,
		ObjectTypeID:   objectTypeID,
		IndexName:      evaluation.indexName,
		Scanned:        scanned,
		Matched:        matched,
		Unmatched:      scanned - matched,
		BranchCounts:   branchCounts,
		TraceTotal:     scanned,
		TraceTruncated: traceSize < scanned,
		Trace:          trace,
	}

	if singleMode && len(evaluation.instances) == 1 {
		instance := evaluation.instances[0]
		result.Instance = &interfaces.RuleRunInstance{
			InstanceID:       instance.InstanceID,
			PrimaryKeyValues: instance.PrimaryKeyValues,
			InstanceDisplay:  instance.Display,
			Matched:          instance.Matched,
			ObjectTypeID:     objectTypeID,
			BranchIndex:      instance.BranchIndex,
			Action:           instance.Action,
			Actions:          instance.Actions,
		}
		if request.IncludeSource {
			result.Instance.Source = instance.Source
		}
	}
	return result
}

// buildRuleConditionFields maps every data property to a condition view field. The returned
// mapping translates property names used by the UI into index field names.
func buildRuleConditionFields(objectType *interfaces.ObjectType) (map[string]*cond.ViewField, map[string]string) {
	fieldsMap := make(map[string]*cond.ViewField, len(objectType.DataProperties))
	mapping := make(map[string]string, len(objectType.DataProperties))
	for _, property := range objectType.DataProperties {
		if property == nil || strings.TrimSpace(property.Name) == "" {
			continue
		}
		indexFieldName := property.Name
		if property.MappedField != nil && strings.TrimSpace(property.MappedField.Name) != "" {
			indexFieldName = property.MappedField.Name
		}
		fieldsMap[indexFieldName] = &cond.ViewField{
			Name:         indexFieldName,
			Type:         property.Type,
			DisplayName:  property.DisplayName,
			OriginalName: property.Name,
		}
		mapping[property.Name] = indexFieldName
	}
	return fieldsMap, mapping
}

// rewriteConditionFields replaces property names in leaf conditions with their index field names.
func rewriteConditionFields(cfg *cond.CondCfg, mapping map[string]string) {
	if cfg == nil {
		return
	}
	if len(cfg.SubConds) > 0 {
		for _, sub := range cfg.SubConds {
			rewriteConditionFields(sub, mapping)
		}
		return
	}
	if mapped, ok := mapping[cfg.Field]; ok {
		cfg.Field = mapped
	}
}

// ruleInstanceIdentity derives a stable identity and display name for one instance from its source
// document, using the object type's primary keys and display key.
func ruleInstanceIdentity(objectType *interfaces.ObjectType, source map[string]any,
	mapping map[string]string) (string, string) {
	primaryValues := make([]string, 0, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		primaryValues = append(primaryValues, fmt.Sprint(lookupRuleSourceValue(source, primaryKey, mapping)))
	}
	instanceID := strings.Join(primaryValues, "|")
	if instanceID == "" {
		encoded, err := json.Marshal(source)
		if err == nil {
			sum := md5.Sum(encoded)
			instanceID = "md5:" + hex.EncodeToString(sum[:])
		}
	}
	display := ""
	if objectType.DisplayKey != "" {
		display = fmt.Sprint(lookupRuleSourceValue(source, objectType.DisplayKey, mapping))
	}
	if display == "" || display == "<nil>" {
		display = instanceID
	}
	return instanceID, display
}

// rulePrimaryKeyValues extracts the primary key values used to address one instance.
func rulePrimaryKeyValues(objectType *interfaces.ObjectType, source map[string]any,
	mapping map[string]string) map[string]any {
	if len(objectType.PrimaryKeys) == 0 {
		return nil
	}
	values := make(map[string]any, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		values[primaryKey] = lookupRuleSourceValue(source, primaryKey, mapping)
	}
	return values
}

func lookupRuleSourceValue(source map[string]any, propertyName string, mapping map[string]string) any {
	if mapping != nil {
		if indexFieldName, ok := mapping[propertyName]; ok {
			if value, exist := source[indexFieldName]; exist {
				return value
			}
		}
	}
	return source[propertyName]
}
