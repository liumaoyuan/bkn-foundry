// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/openbkn-ai/bkn-foundry/comm-go/i18n"
	"github.com/openbkn-ai/bkn-foundry/comm-go/logger"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/otellog"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"go.opentelemetry.io/otel/codes"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/object_type"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/permission"
)

var (
	rulesOnce sync.Once
	rules     interfaces.RuleService
)

type ruleService struct {
	appSetting *common.AppSetting
	db         *sql.DB
	ra         interfaces.RuleAccess
	ota        interfaces.ObjectTypeAccess
	osa        interfaces.OpenSearchAccess
	vba        interfaces.VegaBackendAccess
	ata        interfaces.ActionTypeAccess
	aoa        interfaces.AgentOperatorAccess
	rta        interfaces.RelationTypeAccess
	ots        interfaces.ObjectTypeService
	ps         interfaces.PermissionService
	triggers    interfaces.RuleTriggerAccess
	modelWriter ModelActionWriter
}

func NewRuleService(appSetting *common.AppSetting) interfaces.RuleService {
	rulesOnce.Do(func() {
		rules = &ruleService{
			appSetting: appSetting,
			db:         logics.DB,
			ra:         logics.RA,
			triggers:   logics.RTrigA,
			ota:        logics.OTA,
			osa:        logics.OSA,
			vba:        logics.VBA,
			ata:        logics.ATA,
			aoa:        logics.AOA,
			rta:        logics.RTA,
			ots:        object_type.NewObjectTypeService(appSetting),
			ps:         permission.NewPermissionService(appSetting),
		}
	})
	return rules
}

// checkKNPermission enforces knowledge-network level authorization. Fine-grained per-rule
// resource grants are reserved for a later iteration; rules inherit the network's operations.
func (rs *ruleService) checkKNPermission(ctx context.Context, knID string, operations ...string) error {
	if rs.ps == nil {
		return nil
	}
	return rs.ps.CheckPermission(ctx, interfaces.PermissionResource{
		Type: interfaces.RESOURCE_TYPE_KN,
		ID:   knID,
	}, operations)
}

func ruleInvalidParameterDetail(ctx context.Context, name string, templateData map[string]any) string {
	return i18n.Translate(rest.GetLanguageByCtx(ctx), "BknBackend.Rule.InvalidParameter.Detail."+name, templateData)
}

func ruleAccountInfo(ctx context.Context) interfaces.AccountInfo {
	accountInfo := interfaces.AccountInfo{}
	if value := ctx.Value(interfaces.ACCOUNT_INFO_KEY); value != nil {
		accountInfo = value.(interfaces.AccountInfo)
	}
	return accountInfo
}

func isValidRuleStatus(status string) bool {
	switch status {
	case interfaces.RULE_STATUS_DRAFT, interfaces.RULE_STATUS_ENABLED, interfaces.RULE_STATUS_DISABLED:
		return true
	default:
		return false
	}
}

func isValidRuleLevel(level string) bool {
	switch level {
	case "low", "medium", "high", "critical":
		return true
	default:
		return false
	}
}

// applyRuleDefaults fills optional fields and normalizes the branch actions. The rules always use
// the action conclusion; branch object types and actions are mandatory.
func applyRuleDefaults(ctx context.Context, rule *interfaces.RuleDefinition) error {
	invalid := func(key string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, key, data))
	}

	if strings.TrimSpace(rule.RuleName) == "" {
		return invalid("NameRequired", nil)
	}
	rule.ConclusionType = interfaces.RULE_CONCLUSION_TYPE_ACTION

	if len(rule.Branches) == 0 {
		return invalid("BranchRequired", nil)
	}
	for _, branch := range rule.Branches {
		if branch == nil {
			return invalid("BranchInvalid", nil)
		}
		if branch.Condition == nil {
			return invalid("BranchConditionRequired", nil)
		}
		if len(branch.ActionList()) == 0 {
			return invalid("ActionRequired", nil)
		}

		// The first condition leaf owns the branch subject. A client-supplied anchor is only
		// accepted when it agrees, so a stale anchor cannot silently move the subject.
		derived, err := deriveRuleBranchSubject(ctx, branch.Condition)
		if err != nil {
			return err
		}
		declared := strings.TrimSpace(branch.ObjectTypeID)
		if declared != "" && declared != derived {
			leaves := collectRuleConditionLeaves(branch.Condition)
			field := ""
			if len(leaves) > 0 {
				field = strings.TrimSpace(leaves[0].Field)
			}
			return invalid("BranchSubjectMismatch", map[string]any{
				"field":        field,
				"objectTypeID": declared,
			})
		}
		branch.ObjectTypeID = derived
		if err = validateRuleConditionTree(ctx, branch.Condition, derived); err != nil {
			return err
		}
		for _, action := range branch.ActionList() {
			normalizeRuleAction(action)
			if isDeleteRule(rule) && action.Kind == interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY {
				return invalid("BranchInvalid", nil)
			}
		}
		if branch.TriggerEvent != rule.Branches[0].TriggerEvent || (branch.TriggerEvent != "" && branch.TriggerEvent != interfaces.RULE_TRIGGER_EVENT_DELETE) {
			return invalid("BranchInvalid", nil)
		}
		if branch.OnlyOnEnter && (isDeleteRule(rule) || !validTransitionCondition(branch.Condition)) {
			return invalid("BranchInvalid", nil)
		}
		if isDeleteRule(rule) && !validSnapshotCondition(branch.Condition) {
			return invalid("BranchInvalid", nil)
		}
	}

	if rule.Level == "" {
		rule.Level = "medium"
	}
	if !isValidRuleLevel(rule.Level) {
		return invalid("LevelInvalid", nil)
	}
	if rule.Status == "" {
		rule.Status = interfaces.RULE_STATUS_DRAFT
	}
	if !isValidRuleStatus(rule.Status) {
		return invalid("StatusInvalid", nil)
	}
	return nil
}

// normalizeRuleAction trims identifying fields and applies defaults that do not depend on the
// knowledge network's catalogs.
func normalizeRuleAction(action *interfaces.RuleAction) {
	action.Kind = strings.TrimSpace(action.Kind)
	switch action.Kind {
	case interfaces.RULE_ACTION_KIND_CREATE_OBJECT:
		action.ObjectTypeID = strings.TrimSpace(action.ObjectTypeID)
	case interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION:
		if action.TargetType == "" {
			action.TargetType = interfaces.RULE_ACTION_TARGET_ACTION_TYPE
		}
		action.ActionTypeID = strings.TrimSpace(action.ActionTypeID)
		if action.Function != nil {
			action.Function.BoxID = strings.TrimSpace(action.Function.BoxID)
			action.Function.ToolID = strings.TrimSpace(action.Function.ToolID)
		}
	case interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY:
		action.UpdateTargetTypeID = strings.TrimSpace(action.UpdateTargetTypeID)
		action.UpdateTargetRelationTypeID = strings.TrimSpace(action.UpdateTargetRelationTypeID)
		action.UpdateTargetRelationDirection = strings.TrimSpace(action.UpdateTargetRelationDirection)
	}
}

// ruleValidationCache memoizes the object types and action types one save request references.
type ruleValidationCache struct {
	objectTypes map[string]*interfaces.ObjectType
	actionTypes map[string]*interfaces.ActionType
	relations   map[string]*interfaces.RelationType
}

type importModelKey struct{}

// WithImportModel makes pending definitions visible before the network transaction commits.
func WithImportModel(ctx context.Context, kn *interfaces.KN) context.Context {
	return context.WithValue(ctx, importModelKey{}, kn)
}

func newRuleValidationCache() *ruleValidationCache {
	return &ruleValidationCache{
		objectTypes: map[string]*interfaces.ObjectType{},
		actionTypes: map[string]*interfaces.ActionType{},
		relations:   map[string]*interfaces.RelationType{},
	}
}

func (rs *ruleService) loadRuleObjectType(ctx context.Context, knID string, branch string,
	objectTypeID string, cache *ruleValidationCache) (*interfaces.ObjectType, error) {
	if cached, exists := cache.objectTypes[objectTypeID]; exists {
		return cached, nil
	}
	objectTypes, err := rs.ota.GetObjectTypesByIDs(ctx, nil, knID, branch, []string{objectTypeID})
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	if len(objectTypes) == 0 {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_ObjectTypeNotFound).
			WithDescription(map[string]any{"objectTypeID": objectTypeID})
	}
	cache.objectTypes[objectTypeID] = objectTypes[0]
	return objectTypes[0], nil
}

func (rs *ruleService) loadRuleRelationType(ctx context.Context, knID string, branch string,
	relationTypeID string, cache *ruleValidationCache) (*interfaces.RelationType, error) {
	if cached, exists := cache.relations[relationTypeID]; exists {
		return cached, nil
	}
	if rs.rta == nil {
		return nil, nil
	}
	relations, err := rs.rta.GetRelationTypesByIDs(ctx, knID, branch, []string{relationTypeID})
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	if len(relations) == 0 {
		cache.relations[relationTypeID] = nil
		return nil, nil
	}
	cache.relations[relationTypeID] = relations[0]
	return relations[0], nil
}

func (rs *ruleService) loadRuleActionType(ctx context.Context, knID string, branch string,
	actionTypeID string, cache *ruleValidationCache) (*interfaces.ActionType, error) {
	if cached, exists := cache.actionTypes[actionTypeID]; exists {
		return cached, nil
	}
	if rs.ata == nil {
		return nil, nil
	}
	actionTypes, err := rs.ata.GetActionTypesByIDs(ctx, knID, branch, []string{actionTypeID})
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	if len(actionTypes) == 0 {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_ActionTypeNotFound).
			WithDescription(map[string]any{"actionTypeID": actionTypeID})
	}
	cache.actionTypes[actionTypeID] = actionTypes[0]
	return actionTypes[0], nil
}

// validateRuleActionReferences resolves every object type, action type and function a rule refers
// to, and checks that the referenced properties and parameters exist.
func (rs *ruleService) validateRuleActionReferences(ctx context.Context, knID string, branch string,
	rule *interfaces.RuleDefinition, cache *ruleValidationCache) error {
	invalid := func(key string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, key, data))
	}

	for _, branchDef := range rule.Branches {
		objectType, err := rs.loadRuleObjectType(ctx, knID, branch, branchDef.ObjectTypeID, cache)
		if err != nil {
			return err
		}
		properties := ruleObjectTypeProperties(objectType)

		if err = rs.validateRuleConditionReferences(ctx, knID, branch, branchDef.Condition,
			branchDef.ObjectTypeID, cache); err != nil {
			return err
		}

		leaves := collectRuleConditionLeaves(branchDef.Condition)
		for _, action := range branchDef.ActionList() {
			if op, _ := fixedOperation(action.ActionTypeID); op != "" {
				schema, resolveErr := rs.resolveFixedAction(ctx, knID, branch, action, cache)
				if resolveErr != nil {
					return resolveErr
				}
				types := make(map[string]string, len(schema.Parameters))
				for _, p := range schema.Parameters {
					if schema.ObjectTypeID != "" || p.Type == "string" {
						types[p.Name] = p.Type
					}
				}
				for _, entry := range action.Parameters {
					source := entry.Value
					if source.Kind == interfaces.RULE_ACTION_VALUE_SOURCE_AUTO_ID {
						// resolveFixedAction only accepts generated string keys on creates.
						continue
					}
					if source.Kind == interfaces.RULE_ACTION_VALUE_SOURCE_BRANCH_INSTANCE {
						if !branchHasInstance(leaves, branchDef.ObjectTypeID, source.Scope) {
							return invalid("FixedEndpointInvalid", map[string]any{"name": entry.Name})
						}
						continue
					}
					// Conditions select instances. Each input can read any declared data property
					// of the subject or of a matching instance on that exact relation path.
					sourceProperties := properties
					if scope := source.Scope; scope != nil {
						if source.Kind != interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY {
							return invalid("ActionValueSourceInvalid", nil)
						}
						if scope.IsSubject() || !branchHasInstance(leaves, branchDef.ObjectTypeID, scope) {
							return invalid("ActionBranchFieldInvalid", map[string]any{"property": source.Property})
						}
						related, loadErr := rs.loadRuleObjectType(ctx, knID, branch, scope.ObjectTypeID, cache)
						if loadErr != nil {
							return loadErr
						}
						sourceProperties = ruleObjectTypeProperties(related)
					}
					if err = validateRuleActionValue(ctx, source, sourceProperties, nil, types[entry.Name]); err != nil {
						return err
					}
				}
				continue
			}
			// Keep legacy definitions readable and allow an administrator to disable them.
			if _, importing := ctx.Value(importModelKey{}).(*interfaces.KN); importing {
				rule.Status = interfaces.RULE_STATUS_DISABLED
			} else {
				return invalid("FixedActionRequired", nil)
			}
			switch action.Kind {
			case interfaces.RULE_ACTION_KIND_TEXT:
				if err = validateRuleActionTemplate(ctx, action.Template, properties); err != nil {
					return err
				}
			case interfaces.RULE_ACTION_KIND_CREATE_OBJECT:
				target, loadErr := rs.loadRuleObjectType(ctx, knID, branch, action.ObjectTypeID, cache)
				if loadErr != nil {
					return loadErr
				}
				targetProperties := ruleObjectTypeProperties(target)
				for _, entry := range action.Properties {
					targetProperty, exists := targetProperties[strings.TrimSpace(entry.Property)]
					if !exists {
						return invalid("ActionPropertyInvalid", map[string]any{"property": entry.Property})
					}
					if err = validateRuleActionValue(ctx, entry.Value, properties, nil,
						targetProperty.Type); err != nil {
						return err
					}
				}
			case interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION:
				if action.TargetType == interfaces.RULE_ACTION_TARGET_FUNCTION {
					if err = rs.validateRuleActionFunction(ctx, action.Function); err != nil {
						return err
					}
					for _, entry := range action.Parameters {
						if err = validateRuleActionValue(ctx, entry.Value, properties, nil, ""); err != nil {
							return err
						}
					}
					continue
				}
				actionType, loadErr := rs.loadRuleActionType(ctx, knID, branch, action.ActionTypeID, cache)
				if loadErr != nil {
					return loadErr
				}
				parameters := map[string]*interfaces.Parameter{}
				if actionType != nil {
					for index := range actionType.Parameters {
						parameter := &actionType.Parameters[index]
						parameters[strings.TrimSpace(parameter.Name)] = parameter
					}
				}
				for _, entry := range action.Parameters {
					name := strings.TrimSpace(entry.Name)
					if name == "" {
						return invalid("ActionParameterNameRequired", nil)
					}
					parameter, exists := parameters[name]
					if actionType != nil && !exists {
						return invalid("ActionParameterInvalid", map[string]any{"name": name})
					}
					parameterType := ""
					if parameter != nil {
						parameterType = parameter.Type
					}
					if err = validateRuleActionValue(ctx, entry.Value, properties, nil,
						parameterType); err != nil {
						return err
					}
				}
			case interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY:
				if err = rs.validateRuleUpdateAction(ctx, knID, branch, branchDef, action, properties,
					cache); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// validateRuleConditionReferences checks that every condition leaf addresses a property of its own
// object type and that every associated leaf names an existing direct relation oriented from the
// subject to that object type. Relation catalogs are read at save time so a broken rule is rejected
// before it can run.
func (rs *ruleService) validateRuleConditionReferences(ctx context.Context, knID string,
	branch string, cfg *interfaces.RuleCondition, subjectObjectTypeID string,
	cache *ruleValidationCache) error {
	invalid := func(key string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, key, data))
	}

	scopeObjectTypes := map[string]string{}
	for _, leaf := range collectRuleConditionLeaves(cfg) {
		scope := ruleScopeOf(leaf)
		objectType, err := rs.loadRuleObjectType(ctx, knID, branch, scope.ObjectTypeID, cache)
		if err != nil {
			return err
		}
		field := strings.TrimSpace(leaf.Field)
		if _, exists := ruleObjectTypeProperties(objectType)[field]; !exists {
			return invalid("ConditionFieldInvalid", map[string]any{
				"field":        field,
				"objectTypeID": scope.ObjectTypeID,
			})
		}
		if scope.IsSubject() {
			if leaf.CompareProperty != nil {
				if err := rs.validatePropertyOperand(ctx, knID, branch, leaf, objectType, cache); err != nil {
					return err
				}
			}
			continue
		}

		if existing, exists := scopeObjectTypes[scope.Key()]; exists && existing != scope.ObjectTypeID {
			return invalid("ConditionScopeDuplicate", map[string]any{
				"relationTypeID": scope.RelationTypeID,
				"direction":      scope.RelationDirection,
			})
		}
		scopeObjectTypes[scope.Key()] = scope.ObjectTypeID

		relation, err := rs.loadRuleRelationType(ctx, knID, branch, scope.RelationTypeID, cache)
		if err != nil {
			return err
		}
		if relation == nil {
			return invalid("ConditionRelationNotFound",
				map[string]any{"relationTypeID": scope.RelationTypeID})
		}
		if relation.Type != interfaces.RELATION_TYPE_DIRECT {
			return invalid("ConditionRelationNotDirect",
				map[string]any{"relationTypeID": scope.RelationTypeID})
		}
		if endpointErr := validateRuleRelationEndpoint(ctx, subjectObjectTypeID, scope,
			relation); endpointErr != nil {
			return endpointErr
		}
	}
	return nil
}

// validateRuleRelationEndpoint checks that a scope points at the expected endpoint of its relation
// when traversed from the branch subject.
func validateRuleRelationEndpoint(ctx context.Context, subjectObjectTypeID string,
	scope interfaces.RuleScope, relation *interfaces.RelationType) error {
	source, target := subjectObjectTypeID, scope.ObjectTypeID
	if scope.RelationDirection == interfaces.RULE_RELATION_DIRECTION_BACKWARD {
		source, target = scope.ObjectTypeID, subjectObjectTypeID
	}
	if relation.SourceObjectTypeID == source && relation.TargetObjectTypeID == target {
		return nil
	}
	return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
		WithErrorDetails(ruleInvalidParameterDetail(ctx, "ConditionRelationEndpointMismatch",
			map[string]any{
				"relationTypeID": scope.RelationTypeID,
				"direction":      scope.RelationDirection,
				"objectTypeID":   scope.ObjectTypeID,
			}))
}

// validateRuleUpdateAction checks the target scope and every property of an update_property action.
// The target is the branch subject or an object type directly related to the subject; it does not
// need to appear in the branch condition. Primary keys cannot be modified.
func (rs *ruleService) validateRuleUpdateAction(ctx context.Context, knID string, branch string,
	branchDef *interfaces.RuleBranch, action *interfaces.RuleAction, subjectProperties map[string]*interfaces.DataProperty,
	cache *ruleValidationCache) error {
	invalid := func(key string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, key, data))
	}

	scope := interfaces.RuleScope{
		ObjectTypeID:      strings.TrimSpace(action.UpdateTargetTypeID),
		RelationTypeID:    strings.TrimSpace(action.UpdateTargetRelationTypeID),
		RelationDirection: strings.TrimSpace(action.UpdateTargetRelationDirection),
	}
	if scope.ObjectTypeID == "" {
		return invalid("ActionUpdateTargetRequired", nil)
	}

	var targetObjectType *interfaces.ObjectType
	if scope.IsSubject() {
		if scope.ObjectTypeID != branchDef.ObjectTypeID {
			return invalid("ActionUpdateTargetSubjectMismatch",
				map[string]any{"objectTypeID": scope.ObjectTypeID})
		}
		if scope.RelationDirection != "" {
			return invalid("ConditionRelationDirectionInvalid", nil)
		}
		objectType, err := rs.loadRuleObjectType(ctx, knID, branch, scope.ObjectTypeID, cache)
		if err != nil {
			return err
		}
		targetObjectType = objectType
	} else {
		switch scope.RelationDirection {
		case interfaces.RULE_RELATION_DIRECTION_FORWARD, interfaces.RULE_RELATION_DIRECTION_BACKWARD:
		default:
			return invalid("ConditionRelationDirectionInvalid", nil)
		}
		relation, err := rs.loadRuleRelationType(ctx, knID, branch, scope.RelationTypeID, cache)
		if err != nil {
			return err
		}
		if relation == nil {
			return invalid("ConditionRelationNotFound",
				map[string]any{"relationTypeID": scope.RelationTypeID})
		}
		if relation.Type != interfaces.RELATION_TYPE_DIRECT {
			return invalid("ConditionRelationNotDirect",
				map[string]any{"relationTypeID": scope.RelationTypeID})
		}
		if err = validateRuleRelationEndpoint(ctx, branchDef.ObjectTypeID, scope, relation); err != nil {
			return err
		}
		target, err := rs.loadRuleObjectType(ctx, knID, branch, scope.ObjectTypeID, cache)
		if err != nil {
			return err
		}
		targetObjectType = target
	}

	targetProperties := ruleObjectTypeProperties(targetObjectType)
	primaryKeys := make(map[string]struct{}, len(targetObjectType.PrimaryKeys))
	for _, primaryKey := range targetObjectType.PrimaryKeys {
		primaryKeys[primaryKey] = struct{}{}
	}
	if len(action.Properties) == 0 {
		return invalid("ActionPropertyRequired", nil)
	}
	seen := make(map[string]struct{}, len(action.Properties))
	for _, entry := range action.Properties {
		if entry == nil {
			return invalid("ActionPropertyRequired", nil)
		}
		property := strings.TrimSpace(entry.Property)
		if property == "" {
			return invalid("ActionPropertyRequired", nil)
		}
		if _, duplicate := seen[property]; duplicate {
			return invalid("ActionPropertyDuplicated", map[string]any{"property": property})
		}
		seen[property] = struct{}{}
		targetProperty, exists := targetProperties[property]
		if !exists {
			return invalid("ActionUpdatePropertyInvalid", map[string]any{"property": property})
		}
		if _, isPrimaryKey := primaryKeys[property]; isPrimaryKey {
			return invalid("ActionUpdatePrimaryKeyForbidden", map[string]any{"property": property})
		}
		if err := validateRuleActionValue(ctx, entry.Value, subjectProperties, targetProperties,
			targetProperty.Type); err != nil {
			return err
		}
	}
	return nil
}

// validateRuleActionFunction verifies that the referenced execution-factory tool exists.
func (rs *ruleService) validateRuleActionFunction(ctx context.Context,
	function *interfaces.RuleActionFunctionRef) error {
	if function == nil || rs.aoa == nil {
		return nil
	}
	if err := rs.aoa.GetToolByID(ctx, function.BoxID, function.ToolID); err != nil {
		invalidErr := rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_FunctionNotFound).
			WithDescription(map[string]any{"boxID": function.BoxID, "toolID": function.ToolID})
		return logics.MapDependencyError(ctx, err, false, invalidErr, berrors.BknBackend_Rule_InternalError)
	}
	return nil
}

// ruleObjectTypeProperties indexes an object type's data properties by name.
func ruleObjectTypeProperties(objectType *interfaces.ObjectType) map[string]*interfaces.DataProperty {
	properties := make(map[string]*interfaces.DataProperty, len(objectType.DataProperties))
	for _, property := range objectType.DataProperties {
		if property == nil || strings.TrimSpace(property.Name) == "" {
			continue
		}
		properties[property.Name] = property
	}
	return properties
}

var ruleActionTemplatePattern = regexp.MustCompile(`\{\{\s*([^{}]+?)\s*\}\}`)

// validateRuleActionTemplate checks that every {{property}} the template references belongs to the
// branch object type.
func validateRuleActionTemplate(ctx context.Context, template string,
	properties map[string]*interfaces.DataProperty) error {
	unknown := make([]string, 0)
	seen := map[string]struct{}{}
	for _, match := range ruleActionTemplatePattern.FindAllStringSubmatch(template, -1) {
		property := strings.TrimSpace(match[1])
		if property == "" {
			continue
		}
		if _, duplicate := seen[property]; duplicate {
			continue
		}
		seen[property] = struct{}{}
		if _, exists := properties[property]; !exists {
			unknown = append(unknown, property)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
		WithErrorDetails(ruleInvalidParameterDetail(ctx, "ActionTemplatePropertyInvalid",
			map[string]any{"properties": strings.Join(unknown, ", ")}))
}

// validateRuleActionValue checks one action value source. instance_property always reads the branch
// subject; target_property reads the instance being updated and is only accepted when the action
// supplies the target properties. A constant must be convertible to the target type when known.
func validateRuleActionValue(ctx context.Context, source *interfaces.RuleActionValueSource,
	subjectProperties map[string]*interfaces.DataProperty,
	targetProperties map[string]*interfaces.DataProperty, targetType string) error {
	if source == nil {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "ActionValueRequired", nil))
	}
	invalid := func(key string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, key, data))
	}
	switch source.Kind {
	case "", interfaces.RULE_ACTION_VALUE_SOURCE_CONST:
		if source.Value == nil {
			return invalid("ActionValueRequired", nil)
		}
		if targetType != "" {
			if _, err := normalizeRulePrimaryKeyValue(targetType, source.Value); err != nil {
				return invalid("ActionValueInvalid", map[string]any{"value": fmt.Sprint(source.Value)})
			}
		}
	case interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY:
		property := strings.TrimSpace(source.Property)
		if property == "" {
			return invalid("ActionValuePropertyRequired", nil)
		}
		if _, exists := subjectProperties[property]; !exists {
			return invalid("ActionValuePropertyInvalid", map[string]any{"property": property})
		}
	case interfaces.RULE_ACTION_VALUE_SOURCE_TARGET_PROPERTY:
		if targetProperties == nil {
			return invalid("ActionValueTargetPropertyForbidden", nil)
		}
		property := strings.TrimSpace(source.Property)
		if property == "" {
			return invalid("ActionValuePropertyRequired", nil)
		}
		if _, exists := targetProperties[property]; !exists {
			return invalid("ActionValueTargetPropertyInvalid", map[string]any{"property": property})
		}
	default:
		return invalid("ActionValueSourceInvalid", nil)
	}
	return nil
}

func (rs *ruleService) CheckRuleExistByID(ctx context.Context, knID string, branch string, ruleID string) (string, bool, error) {
	_, span := oteltrace.StartNamedInternalSpan(ctx, "CheckRuleExistByID")
	defer span.End()

	name, exist, err := rs.ra.CheckRuleExistByID(ctx, knID, branch, ruleID)
	if err != nil {
		otellog.LogError(ctx, fmt.Sprintf("按ID[%s]获取规则失败", ruleID), err)
		return "", false, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_CheckRuleIfExistFailed).WithErrorDetails(err.Error())
	}
	span.SetStatus(codes.Ok, "")
	return name, exist, nil
}

func (rs *ruleService) CheckRuleExistByName(ctx context.Context, knID string, branch string, ruleName string) (string, bool, error) {
	_, span := oteltrace.StartNamedInternalSpan(ctx, "CheckRuleExistByName")
	defer span.End()

	ruleID, exist, err := rs.ra.CheckRuleExistByName(ctx, knID, branch, ruleName)
	if err != nil {
		otellog.LogError(ctx, fmt.Sprintf("按名称[%s]获取规则失败", ruleName), err)
		return "", false, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_CheckRuleIfExistFailed).WithErrorDetails(err.Error())
	}
	span.SetStatus(codes.Ok, "")
	return ruleID, exist, nil
}

func (rs *ruleService) CreateRules(ctx context.Context, tx *sql.Tx,
	ruleDefs []*interfaces.RuleDefinition, mode string) (ids []string, err error) {
	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "CreateRules")
	defer span.End()

	if mode == "" {
		mode = interfaces.ImportMode_Normal
	}
	if mode != interfaces.ImportMode_Normal && mode != interfaces.ImportMode_Ignore && mode != interfaces.ImportMode_Overwrite {
		return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_InvalidParameter_ImportMode).
			WithErrorDetails(i18n.Translate(rest.GetLanguageByCtx(ctx), "BknBackend.Validation.Detail.ImportMode", nil))
	}
	model, _ := ctx.Value(importModelKey{}).(*interfaces.KN)
	if len(ruleDefs) > 0 && (model == nil || !permission.KNImportPermissionPrechecked(ctx)) {
		if err = rs.checkKNPermission(ctx, ruleDefs[0].KNID, interfaces.OPERATION_TYPE_MODIFY); err != nil {
			return nil, err
		}
	}

	currentTime := time.Now().UnixMilli()
	accountInfo := ruleAccountInfo(ctx)
	validationCache := newRuleValidationCache()
	if model != nil {
		for _, object := range model.ObjectTypes {
			validationCache.objectTypes[object.OTID] = object
		}
		for _, relation := range model.RelationTypes {
			validationCache.relations[relation.RTID] = relation
		}
		for _, action := range model.ActionTypes {
			validationCache.actionTypes[action.ATID] = action
		}
	}

	overwriteIDs := map[string]bool{}
	for _, rule := range ruleDefs {
		if err = applyRuleDefaults(ctx, rule); err != nil {
			return nil, err
		}

		if rule.InitialRun != nil {
			if mode != interfaces.ImportMode_Normal || model != nil || isDeleteRule(rule) || rule.Status != interfaces.RULE_STATUS_ENABLED {
				return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
					WithErrorDetails(ruleInvalidParameterDetail(ctx, "InitialRunInvalid", nil))
			}
			if rs.triggers == nil {
				return nil, rest.NewHTTPError(ctx, http.StatusServiceUnavailable, berrors.BknBackend_Rule_InternalError).
					WithErrorDetails(ruleInvalidParameterDetail(ctx, "InitialRunUnavailable", nil))
			}
		}

		ruleID, idErr := permission.PrepareKNChildResourceID(ctx, rule.RuleID)
		if idErr != nil {
			return nil, idErr
		}
		rule.RuleID = ruleID

		_, idExist, checkErr := rs.ra.CheckRuleExistByID(ctx, rule.KNID, rule.Branch, rule.RuleID)
		if checkErr != nil {
			return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError_CheckRuleIfExistFailed).WithErrorDetails(checkErr.Error())
		}
		existNameID, nameExist, checkErr := rs.ra.CheckRuleExistByName(ctx, rule.KNID, rule.Branch, rule.RuleName)
		if checkErr != nil {
			return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError_CheckRuleIfExistFailed).WithErrorDetails(checkErr.Error())
		}

		if idExist || nameExist {
			switch mode {
			case interfaces.ImportMode_Normal:
				if nameExist {
					return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_RuleNameExisted).
						WithDescription(map[string]any{"name": rule.RuleName}).
						WithErrorDetails(fmt.Sprintf("rule name '%s' already exists", rule.RuleName))
				}
				return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_RuleIDExisted).
					WithErrorDetails(fmt.Sprintf("rule ID '%s' already exists", rule.RuleID))
			case interfaces.ImportMode_Ignore:
				rule.RuleVersion = -1 // marked as skipped
				continue
			case interfaces.ImportMode_Overwrite:
				if model != nil && idExist && nameExist && existNameID != rule.RuleID {
					return nil, rest.NewHTTPError(ctx, http.StatusConflict, berrors.BknBackend_Rule_RuleNameExisted).
						WithDescription(map[string]any{"name": rule.RuleName}).
						WithErrorDetails("rule name and id identify different rules")
				}
				existingID := existNameID
				if existingID == "" {
					existingID = rule.RuleID
				}
				existing, getErr := rs.ra.GetRulesByIDs(ctx, rule.KNID, rule.Branch, []string{existingID})
				if getErr != nil || len(existing) == 0 {
					return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
						berrors.BknBackend_Rule_InternalError_GetRulesByIDsFailed)
				}
				rule.RuleID = existing[0].RuleID
				rule.RuleVersion = existing[0].RuleVersion + 1
				overwriteIDs[rule.RuleID] = true
			}
		}

		if err = rs.validateRuleActionReferences(ctx, rule.KNID, rule.Branch, rule, validationCache); err != nil {
			return nil, err
		}
		if rule.RuleVersion <= 0 {
			rule.RuleVersion = 1
		}
		rule.Creator = accountInfo
		rule.Updater = accountInfo
		rule.CreateTime = currentTime
		rule.UpdateTime = currentTime
		rule.ModuleType = interfaces.MODULE_TYPE_RULE
	}

	if tx == nil {
		tx, err = rs.db.Begin()
		if err != nil {
			logger.Errorf("Begin transaction error: %s", err.Error())
			return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
		}
		defer func() {
			if err != nil {
				if rollbackErr := tx.Rollback(); rollbackErr != nil {
					otellog.LogError(ctx, "CreateRules transaction rollback failed", rollbackErr)
				}
			} else if commitErr := tx.Commit(); commitErr != nil {
				span.SetStatus(codes.Error, "Commit rule creation failed")
				otellog.LogError(ctx, "CreateRules transaction commit failed", commitErr)
				ids = nil
				err = rest.NewHTTPError(ctx, http.StatusInternalServerError,
					berrors.BknBackend_Rule_InternalError).WithErrorDetails(commitErr.Error())
			}
		}()
	}

	createList := make([]*interfaces.RuleDefinition, 0, len(ruleDefs))
	overwriteList := make([]*interfaces.RuleDefinition, 0)
	for _, rule := range ruleDefs {
		if rule.RuleVersion < 0 {
			continue
		}
		if overwriteIDs[rule.RuleID] {
			overwriteList = append(overwriteList, rule)
		} else {
			createList = append(createList, rule)
		}
	}
	if len(createList) > 0 {
		if createErr := rs.ra.CreateRules(ctx, tx, createList); createErr != nil {
			err = rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError).WithErrorDetails(createErr.Error())
			return nil, err
		}
	}
	for _, rule := range overwriteList {
		if err = rs.ra.UpdateRule(ctx, tx, rule); err != nil {
			return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
		}
	}

	ids = make([]string, 0, len(createList)+len(overwriteList))
	for _, rule := range createList {
		if rule.InitialRun != nil {
			if err = rs.enqueueExisting(ctx, tx, rule, validationCache); err != nil {
				return nil, err
			}
		}
		ids = append(ids, rule.RuleID)
	}
	for _, rule := range overwriteList {
		ids = append(ids, rule.RuleID)
	}
	span.SetStatus(codes.Ok, "")
	return ids, nil
}

func (rs *ruleService) ListRules(ctx context.Context, query interfaces.RuleDefinitionsQueryParams) ([]*interfaces.RuleDefinition, int, error) {
	_, span := oteltrace.StartNamedInternalSpan(ctx, "ListRules")
	defer span.End()

	list, err := rs.ra.ListRules(ctx, query)
	if err != nil {
		return nil, 0, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	total, err := rs.ra.GetRulesTotal(ctx, query)
	if err != nil {
		return nil, 0, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	span.SetStatus(codes.Ok, "")
	return list, total, nil
}

func (rs *ruleService) GetRulesByIDs(ctx context.Context, knID string, branch string, ruleIDs []string) ([]*interfaces.RuleDefinition, error) {
	_, span := oteltrace.StartNamedInternalSpan(ctx, "GetRulesByIDs")
	defer span.End()

	list, err := rs.ra.GetRulesByIDs(ctx, knID, branch, ruleIDs)
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_GetRulesByIDsFailed).WithErrorDetails(err.Error())
	}
	span.SetStatus(codes.Ok, "")
	return list, nil
}

func (rs *ruleService) UpdateRule(ctx context.Context, tx *sql.Tx, rule *interfaces.RuleDefinition) (err error) {
	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "UpdateRule")
	defer span.End()

	if err = rs.checkKNPermission(ctx, rule.KNID, interfaces.OPERATION_TYPE_MODIFY); err != nil {
		return err
	}

	existingList, getErr := rs.ra.GetRulesByIDs(ctx, rule.KNID, rule.Branch, []string{rule.RuleID})
	if getErr != nil {
		return rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_GetRulesByIDsFailed).WithErrorDetails(getErr.Error())
	}
	if len(existingList) == 0 {
		return rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_RuleNotFound)
	}
	existing := existingList[0]

	if err = applyRuleDefaults(ctx, rule); err != nil {
		return err
	}
	if rule.Status != interfaces.RULE_STATUS_DISABLED || !reflect.DeepEqual(existing.Branches, rule.Branches) {
		if err = rs.validateRuleActionReferences(ctx, rule.KNID, rule.Branch, rule,
			newRuleValidationCache()); err != nil {
			return err
		}
	}
	if existing.RuleName != rule.RuleName {
		if _, exist, nameErr := rs.ra.CheckRuleExistByName(ctx, rule.KNID, rule.Branch, rule.RuleName); nameErr != nil {
			return rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError_CheckRuleIfExistFailed).WithErrorDetails(nameErr.Error())
		} else if exist {
			return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_RuleNameExisted).
				WithDescription(map[string]any{"name": rule.RuleName}).
				WithErrorDetails(fmt.Sprintf("rule name '%s' already exists", rule.RuleName))
		}
	}

	currentTime := time.Now().UnixMilli()
	rule.RuleVersion = existing.RuleVersion + 1
	rule.Creator = existing.Creator
	rule.CreateTime = existing.CreateTime
	rule.Updater = ruleAccountInfo(ctx)
	rule.UpdateTime = currentTime
	rule.ModuleType = interfaces.MODULE_TYPE_RULE

	if tx == nil {
		tx, err = rs.db.Begin()
		if err != nil {
			return rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
		}
		defer func() {
			if err != nil {
				if rollbackErr := tx.Rollback(); rollbackErr != nil {
					otellog.LogError(ctx, "UpdateRule transaction rollback failed", rollbackErr)
				}
			} else if commitErr := tx.Commit(); commitErr != nil {
				otellog.LogError(ctx, "UpdateRule transaction commit failed", commitErr)
			}
		}()
	}

	if err = rs.ra.UpdateRule(ctx, tx, rule); err != nil {
		return rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	span.SetStatus(codes.Ok, "")
	return nil
}

func (rs *ruleService) DeleteRulesByIDs(ctx context.Context, tx *sql.Tx, knID string, branch string, ruleIDs []string) (err error) {
	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "DeleteRulesByIDs")
	defer span.End()

	if err = rs.checkKNPermission(ctx, knID, interfaces.OPERATION_TYPE_MODIFY); err != nil {
		return err
	}
	for _, ruleID := range ruleIDs {
		_, exist, checkErr := rs.ra.CheckRuleExistByID(ctx, knID, branch, ruleID)
		if checkErr != nil {
			return rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError_CheckRuleIfExistFailed).WithErrorDetails(checkErr.Error())
		}
		if !exist {
			return rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_RuleNotFound)
		}
	}

	if tx == nil {
		tx, err = rs.db.Begin()
		if err != nil {
			return rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
		}
		defer func() {
			if err != nil {
				if rollbackErr := tx.Rollback(); rollbackErr != nil {
					otellog.LogError(ctx, "DeleteRulesByIDs transaction rollback failed", rollbackErr)
				}
			} else if commitErr := tx.Commit(); commitErr != nil {
				otellog.LogError(ctx, "DeleteRulesByIDs transaction commit failed", commitErr)
			}
		}()
	}

	if _, err = rs.ra.DeleteRulesByIDs(ctx, tx, knID, branch, ruleIDs); err != nil {
		return rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	span.SetStatus(codes.Ok, "")
	return nil
}

func validTransitionCondition(condition *interfaces.RuleCondition) bool {
	if propertyTransitionLeaf(condition) != nil {
		return true
	}
	if !validSnapshotCondition(condition) {
		return false
	}
	for _, leaf := range collectRuleConditionLeaves(condition) {
		switch leaf.Operation {
		case ">", ">=", "<", "<=":
			switch leaf.Value.(type) {
			case string, bool:
				return false
			}
		}
	}
	return true
}
