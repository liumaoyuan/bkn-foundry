// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package driveradapters

import (
	"context"
	"net/http"
	"strings"

	libCommon "github.com/openbkn-ai/bkn-foundry/comm-go/common"
	"github.com/openbkn-ai/bkn-foundry/comm-go/i18n"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func ruleInvalidDetail(ctx context.Context, name string, templateData map[string]any) string {
	return i18n.Translate(
		rest.GetLanguageByCtx(ctx),
		"BknBackend.Rule.InvalidParameter.Detail."+name,
		templateData,
	)
}

// ValidateRules validates a batch of rule creation requests.
func ValidateRules(ctx context.Context, knID string, rules []*interfaces.RuleDefinition) error {
	nameMap := make(map[string]any)
	idMap := make(map[string]any)
	for _, rule := range rules {
		if rule.ModuleType != "" && rule.ModuleType != interfaces.MODULE_TYPE_RULE {
			return rest.NewHTTPError(ctx, http.StatusForbidden, berrors.BknBackend_InvalidParameter_ModuleType).
				WithErrorDetails(ruleInvalidDetail(ctx, "ModuleType", nil))
		}

		if rule.RuleID != "" {
			if _, exist := idMap[rule.RuleID]; exist {
				return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_Duplicated_IDInFile).
					WithDescription(map[string]any{"ruleID": rule.RuleID}).
					WithErrorDetails(ruleInvalidDetail(ctx, "DuplicatedIDInFile", map[string]any{"ruleID": rule.RuleID}))
			}
			idMap[rule.RuleID] = nil
		}

		if err := ValidateRule(ctx, rule); err != nil {
			return err
		}

		if _, exist := nameMap[rule.RuleName]; exist {
			return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_Duplicated_Name).
				WithDescription(map[string]any{"ruleName": rule.RuleName}).
				WithErrorDetails(ruleInvalidDetail(ctx, "DuplicatedNameInFile", map[string]any{"ruleName": rule.RuleName}))
		}
		nameMap[rule.RuleName] = nil

		rule.KNID = knID
	}
	return nil
}

// ValidateRule validates a single rule definition.
func ValidateRule(ctx context.Context, rule *interfaces.RuleDefinition) error {
	if err := validateID(ctx, rule.RuleID); err != nil {
		return err
	}

	rule.RuleName = strings.TrimSpace(rule.RuleName)
	if err := validateObjectName(ctx, rule.RuleName, interfaces.MODULE_TYPE_RULE); err != nil {
		return err
	}

	if err := ValidateTags(ctx, rule.Tags); err != nil {
		return err
	}
	rule.Tags = libCommon.TagSliceTransform(rule.Tags)

	switch rule.ConclusionType {
	case "", interfaces.RULE_CONCLUSION_TYPE_ACTION:
		rule.ConclusionType = interfaces.RULE_CONCLUSION_TYPE_ACTION
		if err := validateRuleActionConclusion(ctx, rule); err != nil {
			return err
		}
	default:
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, "ConclusionTypeInvalid", nil))
	}

	if rule.Level != "" {
		switch rule.Level {
		case "low", "medium", "high", "critical":
		default:
			return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
				WithErrorDetails(ruleInvalidDetail(ctx, "LevelInvalid", nil))
		}
	}

	if rule.Status != "" {
		switch rule.Status {
		case interfaces.RULE_STATUS_DRAFT, interfaces.RULE_STATUS_ENABLED, interfaces.RULE_STATUS_DISABLED:
		default:
			return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
				WithErrorDetails(ruleInvalidDetail(ctx, "StatusInvalid", nil))
		}
	}

	return nil
}

// validateRuleActionConclusion checks the shape of the branch list and of every action. Existence of
// the referenced object types, action types, properties and functions is verified in the logic layer,
// which has access to the knowledge network's catalogs.
func validateRuleActionConclusion(ctx context.Context, rule *interfaces.RuleDefinition) error {
	invalid := func(key string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, key, data))
	}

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
		if err := validateRuleConditionShape(ctx, branch.Condition); err != nil {
			return err
		}
		for _, action := range branch.ActionList() {
			if err := validateRuleAction(ctx, action); err != nil {
				return err
			}
		}
	}
	return nil
}

// validateRuleConditionShape checks the structure of one condition tree: groups carry only a logical
// operation and children, leaves carry an object type, an optional relation scope, a field and an
// operator. Whether the referenced properties and relations exist is checked by the logic layer.
func validateRuleConditionShape(ctx context.Context, cfg *interfaces.RuleCondition) error {
	invalid := func(key string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, key, data))
	}
	if cfg == nil {
		return invalid("BranchConditionRequired", nil)
	}
	if len(cfg.SubConds) > 0 {
		switch strings.TrimSpace(cfg.Operation) {
		case cond.OperationAnd, cond.OperationOr:
		default:
			return invalid("ConditionGroupInvalid", nil)
		}
		if strings.TrimSpace(cfg.ObjectTypeID) != "" || strings.TrimSpace(cfg.RelationTypeID) != "" ||
			strings.TrimSpace(cfg.RelationDirection) != "" || strings.TrimSpace(cfg.Field) != "" ||
			cfg.Value != nil || cfg.CompareProperty != nil || strings.TrimSpace(cfg.ValueFrom) != "" {
			return invalid("ConditionGroupInvalid", nil)
		}
		for _, sub := range cfg.SubConds {
			if err := validateRuleConditionShape(ctx, sub); err != nil {
				return err
			}
		}
		return nil
	}

	if strings.TrimSpace(cfg.ObjectTypeID) == "" {
		return invalid("ConditionObjectTypeRequired", nil)
	}
	operation := strings.TrimSpace(cfg.Operation)
	if operation == "" || operation == cond.OperationAnd || operation == cond.OperationOr {
		return invalid("ConditionEmpty", nil)
	}
	if _, supported := cond.OperationMap[operation]; !supported {
		return invalid("ConditionOperationInvalid", map[string]any{"operation": operation})
	}
	if strings.TrimSpace(cfg.Field) == "" {
		return invalid("ConditionEmpty", nil)
	}
	valueFrom := strings.TrimSpace(cfg.ValueFrom)
	if cfg.ValueFrom == interfaces.RULE_CONDITION_VALUE_PROPERTY {
		if cfg.CompareProperty == nil || cfg.Value != nil || cfg.RelationTypeID != "" {
			return invalid("ConditionPropertyInvalid", nil)
		}
	} else if cfg.CompareProperty != nil || (valueFrom != "" && valueFrom != cond.ValueFrom_Const) {
		return invalid("ActionValueSourceInvalid", nil)
	}
	relationTypeID := strings.TrimSpace(cfg.RelationTypeID)
	direction := strings.TrimSpace(cfg.RelationDirection)
	if relationTypeID == "" {
		if direction != "" {
			return invalid("ConditionRelationDirectionInvalid", nil)
		}
		return nil
	}
	switch direction {
	case interfaces.RULE_RELATION_DIRECTION_FORWARD, interfaces.RULE_RELATION_DIRECTION_BACKWARD:
	default:
		return invalid("ConditionRelationDirectionInvalid", nil)
	}
	return nil
}

func validateRuleAction(ctx context.Context, action *interfaces.RuleAction) error {
	invalid := func(key string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, key, data))
	}

	switch action.Kind {
	case interfaces.RULE_ACTION_KIND_TEXT:
		if strings.TrimSpace(action.Template) == "" {
			return invalid("ActionTextRequired", nil)
		}
	case interfaces.RULE_ACTION_KIND_CREATE_OBJECT:
		if strings.TrimSpace(action.ObjectTypeID) == "" {
			return invalid("ActionObjectTypeRequired", nil)
		}
		properties := make(map[string]struct{}, len(action.Properties))
		for _, entry := range action.Properties {
			if entry == nil || strings.TrimSpace(entry.Property) == "" {
				return invalid("ActionPropertyRequired", nil)
			}
			if _, duplicate := properties[entry.Property]; duplicate {
				return invalid("ActionPropertyDuplicated", map[string]any{"property": entry.Property})
			}
			properties[entry.Property] = struct{}{}
			if err := validateRuleActionValueSource(ctx, entry.Value, false); err != nil {
				return err
			}
		}
	case interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY:
		if strings.TrimSpace(action.UpdateTargetTypeID) == "" {
			return invalid("ActionUpdateTargetRequired", nil)
		}
		relationTypeID := strings.TrimSpace(action.UpdateTargetRelationTypeID)
		direction := strings.TrimSpace(action.UpdateTargetRelationDirection)
		if relationTypeID == "" {
			if direction != "" {
				return invalid("ConditionRelationDirectionInvalid", nil)
			}
		} else {
			switch direction {
			case interfaces.RULE_RELATION_DIRECTION_FORWARD,
				interfaces.RULE_RELATION_DIRECTION_BACKWARD:
			default:
				return invalid("ConditionRelationDirectionInvalid", nil)
			}
		}
		if len(action.Properties) == 0 {
			return invalid("ActionPropertyRequired", nil)
		}
		updateProperties := make(map[string]struct{}, len(action.Properties))
		for _, entry := range action.Properties {
			if entry == nil || strings.TrimSpace(entry.Property) == "" {
				return invalid("ActionPropertyRequired", nil)
			}
			if _, duplicate := updateProperties[entry.Property]; duplicate {
				return invalid("ActionPropertyDuplicated", map[string]any{"property": entry.Property})
			}
			updateProperties[entry.Property] = struct{}{}
			if err := validateRuleActionValueSource(ctx, entry.Value, true); err != nil {
				return err
			}
		}
	case interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION:
		switch action.TargetType {
		case "", interfaces.RULE_ACTION_TARGET_ACTION_TYPE:
			if strings.TrimSpace(action.ActionTypeID) == "" {
				return invalid("ActionTypeRequired", nil)
			}
		case interfaces.RULE_ACTION_TARGET_FUNCTION:
			if action.Function == nil || strings.TrimSpace(action.Function.BoxID) == "" ||
				strings.TrimSpace(action.Function.ToolID) == "" {
				return invalid("ActionFunctionRequired", nil)
			}
		default:
			return invalid("ActionTargetTypeInvalid", nil)
		}
		parameters := make(map[string]struct{}, len(action.Parameters))
		for _, entry := range action.Parameters {
			if entry == nil || strings.TrimSpace(entry.Name) == "" {
				return invalid("ActionParameterNameRequired", nil)
			}
			if _, duplicate := parameters[entry.Name]; duplicate {
				return invalid("ActionParameterDuplicated", map[string]any{"name": entry.Name})
			}
			parameters[entry.Name] = struct{}{}
			if entry.Value != nil && entry.Value.Kind == interfaces.RULE_ACTION_VALUE_SOURCE_AUTO_ID &&
				strings.HasPrefix(action.ActionTypeID, "builtin:create_instance:") {
				// The service validates the actual type and key against the target schema.
				continue
			}
			if entry.Value != nil && entry.Value.Kind == interfaces.RULE_ACTION_VALUE_SOURCE_BRANCH_INSTANCE &&
				action.ActionTypeID == "builtin:create_relation_instance" && (entry.Name == "source_instance" || entry.Name == "target_instance") &&
				entry.Value.Scope != nil && entry.Value.Scope.ObjectTypeID != "" {
				continue
			}
			if err := validateRuleActionValueSource(ctx, entry.Value, false); err != nil {
				return err
			}
		}
	default:
		return invalid("ActionKindInvalid", nil)
	}
	return nil
}

// validateRuleActionValueSource checks that one action value is a constant, an instance property, or
// the property of the instance being updated. target_property is only accepted for update actions.
func validateRuleActionValueSource(ctx context.Context, source *interfaces.RuleActionValueSource,
	allowTargetProperty bool) error {
	invalid := func(key string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, key, data))
	}

	if source == nil {
		return invalid("ActionValueRequired", nil)
	}
	switch source.Kind {
	case "", interfaces.RULE_ACTION_VALUE_SOURCE_CONST:
		if source.Value == nil {
			return invalid("ActionValueRequired", nil)
		}
	case interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY:
		if strings.TrimSpace(source.Property) == "" {
			return invalid("ActionValuePropertyRequired", nil)
		}
	case interfaces.RULE_ACTION_VALUE_SOURCE_TARGET_PROPERTY:
		if !allowTargetProperty {
			return invalid("ActionValueTargetPropertyForbidden", nil)
		}
		if strings.TrimSpace(source.Property) == "" {
			return invalid("ActionValuePropertyRequired", nil)
		}
	default:
		return invalid("ActionValueSourceInvalid", nil)
	}
	return nil
}
