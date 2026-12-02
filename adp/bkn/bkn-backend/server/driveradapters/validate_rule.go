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

	if strings.TrimSpace(rule.ObjectTypeID) == "" {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, "ObjectTypeRequired", nil))
	}

	if rule.Condition == nil {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, "ConditionRequired", nil))
	}

	if rule.RuleCategory != "" {
		switch rule.RuleCategory {
		case interfaces.RULE_CATEGORY_QUALITY, interfaces.RULE_CATEGORY_COMPLIANCE, interfaces.RULE_CATEGORY_RISK:
		default:
			return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
				WithErrorDetails(ruleInvalidDetail(ctx, "CategoryInvalid", nil))
		}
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
