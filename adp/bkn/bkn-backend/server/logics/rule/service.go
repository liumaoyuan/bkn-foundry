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
	ps         interfaces.PermissionService
}

func NewRuleService(appSetting *common.AppSetting) interfaces.RuleService {
	rulesOnce.Do(func() {
		rules = &ruleService{
			appSetting: appSetting,
			db:         logics.DB,
			ra:         logics.RA,
			ota:        logics.OTA,
			osa:        logics.OSA,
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

// applyRuleDefaults fills optional fields and validates enumerated fields.
func applyRuleDefaults(ctx context.Context, rule *interfaces.RuleDefinition) error {
	if strings.TrimSpace(rule.RuleName) == "" {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "NameRequired", nil))
	}
	if strings.TrimSpace(rule.ObjectTypeID) == "" {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "ObjectTypeRequired", nil))
	}
	if rule.ConclusionType == "" {
		rule.ConclusionType = interfaces.RULE_CONCLUSION_TYPE_ALERT
	}
	switch rule.ConclusionType {
	case interfaces.RULE_CONCLUSION_TYPE_ALERT:
		if rule.Condition == nil {
			return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
				WithErrorDetails(ruleInvalidParameterDetail(ctx, "ConditionRequired", nil))
		}
		rule.EnumOptions = nil
		rule.Branches = nil
		rule.DefaultResult = ""
	case interfaces.RULE_CONCLUSION_TYPE_ENUM:
		if err := normalizeEnumConclusion(ctx, rule); err != nil {
			return err
		}
		rule.Condition = nil
	default:
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "ConclusionTypeInvalid", nil))
	}
	if rule.Level == "" {
		rule.Level = "medium"
	}
	if !isValidRuleLevel(rule.Level) {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "LevelInvalid", nil))
	}
	if rule.Status == "" {
		rule.Status = interfaces.RULE_STATUS_DRAFT
	}
	if !isValidRuleStatus(rule.Status) {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "StatusInvalid", nil))
	}
	return nil
}

// normalizeEnumConclusion validates enum options, ordered branches and the default value.
func normalizeEnumConclusion(ctx context.Context, rule *interfaces.RuleDefinition) error {
	invalid := func(key string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, key, data))
	}

	if len(rule.EnumOptions) == 0 {
		return invalid("EnumOptionsRequired", nil)
	}
	options := make(map[string]struct{}, len(rule.EnumOptions))
	for _, option := range rule.EnumOptions {
		if option == nil {
			return invalid("EnumOptionValueRequired", nil)
		}
		option.Value = strings.TrimSpace(option.Value)
		if option.Value == "" {
			return invalid("EnumOptionValueRequired", nil)
		}
		if _, duplicate := options[option.Value]; duplicate {
			return invalid("EnumOptionDuplicated", map[string]any{"value": option.Value})
		}
		options[option.Value] = struct{}{}
		option.Label = strings.TrimSpace(option.Label)
		if option.Label == "" {
			option.Label = option.Value
		}
	}

	if len(rule.Branches) == 0 {
		return invalid("BranchRequired", nil)
	}
	for _, branch := range rule.Branches {
		if branch == nil || branch.Condition == nil {
			return invalid("BranchConditionRequired", nil)
		}
		branch.Result = strings.TrimSpace(branch.Result)
		if branch.Result == "" {
			return invalid("BranchResultRequired", nil)
		}
		if _, exist := options[branch.Result]; !exist {
			return invalid("BranchResultInvalid", map[string]any{"result": branch.Result})
		}
	}

	rule.DefaultResult = strings.TrimSpace(rule.DefaultResult)
	if rule.DefaultResult == "" {
		return invalid("DefaultResultRequired", nil)
	}
	if _, exist := options[rule.DefaultResult]; !exist {
		return invalid("DefaultResultInvalid", map[string]any{"result": rule.DefaultResult})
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

// checkObjectTypeExists verifies that the bound object type exists in the knowledge network.
func (rs *ruleService) checkObjectTypeExists(ctx context.Context, knID string, branch string, otID string) error {
	_, exist, err := rs.ota.CheckObjectTypeExistByID(ctx, knID, branch, otID)
	if err != nil {
		return rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	if !exist {
		return rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_ObjectTypeNotFound).
			WithDescription(map[string]any{"objectTypeID": otID}).
			WithErrorDetails(fmt.Sprintf("object type '%s' not found", otID))
	}
	return nil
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
	if len(ruleDefs) > 0 {
		if err = rs.checkKNPermission(ctx, ruleDefs[0].KNID, interfaces.OPERATION_TYPE_MODIFY); err != nil {
			return nil, err
		}
	}

	currentTime := time.Now().UnixMilli()
	accountInfo := ruleAccountInfo(ctx)
	objectTypeCache := map[string]bool{}

	overwriteIDs := map[string]bool{}
	for _, rule := range ruleDefs {
		if err = applyRuleDefaults(ctx, rule); err != nil {
			return nil, err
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

		if !objectTypeCache[rule.ObjectTypeID] {
			if err = rs.checkObjectTypeExists(ctx, rule.KNID, rule.Branch, rule.ObjectTypeID); err != nil {
				return nil, err
			}
			objectTypeCache[rule.ObjectTypeID] = true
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
				otellog.LogError(ctx, "CreateRules transaction commit failed", commitErr)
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
	if err = rs.checkObjectTypeExists(ctx, rule.KNID, rule.Branch, rule.ObjectTypeID); err != nil {
		return err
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

func (rs *ruleService) ListRuleExecutions(ctx context.Context, query interfaces.RuleExecutionsQueryParams) (*interfaces.RuleExecutions, error) {
	_, span := oteltrace.StartNamedInternalSpan(ctx, "ListRuleExecutions")
	defer span.End()

	list, err := rs.ra.ListRuleExecutions(ctx, query)
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_GetRuleExecutionsFailed).WithErrorDetails(err.Error())
	}
	total, err := rs.ra.GetRuleExecutionsTotal(ctx, query)
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_GetRuleExecutionsFailed).WithErrorDetails(err.Error())
	}
	span.SetStatus(codes.Ok, "")
	return &interfaces.RuleExecutions{Entries: list, TotalCount: int64(total)}, nil
}

func (rs *ruleService) ListRuleAlerts(ctx context.Context, query interfaces.RuleAlertsQueryParams) (*interfaces.RuleAlerts, error) {
	_, span := oteltrace.StartNamedInternalSpan(ctx, "ListRuleAlerts")
	defer span.End()

	list, err := rs.ra.ListRuleAlerts(ctx, query)
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_GetRuleAlertsFailed).WithErrorDetails(err.Error())
	}
	total, err := rs.ra.GetRuleAlertsTotal(ctx, query)
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_GetRuleAlertsFailed).WithErrorDetails(err.Error())
	}
	span.SetStatus(codes.Ok, "")
	return &interfaces.RuleAlerts{Entries: list, TotalCount: int64(total)}, nil
}

func (rs *ruleService) UpdateRuleAlertStatus(ctx context.Context, knID string, branch string, alertID string, status string) (err error) {
	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "UpdateRuleAlertStatus")
	defer span.End()

	switch status {
	case interfaces.RULE_ALERT_STATUS_NEW, interfaces.RULE_ALERT_STATUS_CONFIRMED, interfaces.RULE_ALERT_STATUS_IGNORED:
	default:
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidAlertStatus).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "AlertStatusInvalid", nil))
	}

	alert, getErr := rs.ra.GetRuleAlertByID(ctx, knID, branch, alertID)
	if getErr != nil {
		return rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_GetRuleAlertsFailed).WithErrorDetails(getErr.Error())
	}
	if alert == nil {
		return rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_AlertNotFound)
	}

	alert.Status = status
	alert.Updater = ruleAccountInfo(ctx)
	alert.UpdateTime = time.Now().UnixMilli()

	tx, err := rs.db.Begin()
	if err != nil {
		return rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	defer func() {
		if err != nil {
			if rollbackErr := tx.Rollback(); rollbackErr != nil {
				otellog.LogError(ctx, "UpdateRuleAlertStatus transaction rollback failed", rollbackErr)
			}
		} else if commitErr := tx.Commit(); commitErr != nil {
			otellog.LogError(ctx, "UpdateRuleAlertStatus transaction commit failed", commitErr)
		}
	}()

	if err = rs.ra.UpdateRuleAlert(ctx, tx, alert); err != nil {
		return rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_UpdateRuleAlertFailed).WithErrorDetails(err.Error())
	}
	span.SetStatus(codes.Ok, "")
	return nil
}
