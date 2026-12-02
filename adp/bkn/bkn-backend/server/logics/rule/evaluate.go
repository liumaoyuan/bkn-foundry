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
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/otellog"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"go.opentelemetry.io/otel/codes"

	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

var ruleTemplatePlaceholder = regexp.MustCompile(`\{\{\s*([A-Za-z0-9_.]+)\s*\}\}`)

// ruleEvaluationContext carries everything one evaluation pass needs.
type ruleEvaluationContext struct {
	rule       *interfaces.RuleDefinition
	objectType *interfaces.ObjectType
	indexName  string
	mapping    map[string]string
	hits       []interfaces.Hit
	scanned    int
	trace      []*interfaces.RuleEvaluateTraceEntry
}

func (rs *ruleService) EvaluateRule(ctx context.Context, knID string, ruleID string,
	request interfaces.RuleEvaluateRequest) (*interfaces.RuleEvaluateResult, error) {
	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "EvaluateRule")
	defer span.End()

	branch := request.Branch
	if branch == "" {
		branch = interfaces.MAIN_BRANCH
	}
	if err := rs.checkKNPermission(ctx, knID, interfaces.OPERATION_TYPE_VIEW_DETAIL); err != nil {
		return nil, err
	}
	evaluation, err := rs.runEvaluation(ctx, knID, branch, ruleID, request.Limit)
	if err != nil {
		return nil, err
	}

	result := &interfaces.RuleEvaluateResult{
		RuleID:       evaluation.rule.RuleID,
		RuleVersion:  evaluation.rule.RuleVersion,
		ObjectTypeID: evaluation.rule.ObjectTypeID,
		IndexName:    evaluation.indexName,
		Scanned:      evaluation.scanned,
		Matched:      len(evaluation.hits),
		Trace:        evaluation.trace,
	}
	span.SetStatus(codes.Ok, "")
	return result, nil
}

func (rs *ruleService) ExecuteRule(ctx context.Context, knID string, ruleID string,
	request interfaces.RuleExecuteRequest) (result *interfaces.RuleExecuteResult, err error) {
	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "ExecuteRule")
	defer span.End()

	branch := request.Branch
	if branch == "" {
		branch = interfaces.MAIN_BRANCH
	}
	evaluationTime := request.EvaluationTime
	if evaluationTime <= 0 {
		evaluationTime = time.Now().UnixMilli()
	}
	if err = rs.checkKNPermission(ctx, knID, interfaces.OPERATION_TYPE_MODIFY); err != nil {
		return nil, err
	}

	evaluation, err := rs.runEvaluation(ctx, knID, branch, ruleID, 0)
	if err != nil {
		return nil, err
	}
	rule := evaluation.rule

	instanceIDs := make([]string, 0, len(evaluation.hits))
	for _, entry := range evaluation.trace {
		instanceIDs = append(instanceIDs, entry.InstanceID)
	}

	existingExecutions, err := rs.ra.FindRuleExecutionKeys(ctx, knID, branch, rule.RuleID,
		rule.RuleVersion, evaluationTime, instanceIDs)
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_ExecuteFailed).WithErrorDetails(err.Error())
	}
	existingAlerts, err := rs.ra.FindRuleAlertKeys(ctx, knID, branch, rule.RuleID,
		rule.RuleVersion, evaluationTime, instanceIDs)
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_ExecuteFailed).WithErrorDetails(err.Error())
	}

	batchID, err := uuid.NewV7()
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_ExecuteFailed).WithErrorDetails(err.Error())
	}
	currentTime := time.Now().UnixMilli()
	accountInfo := ruleAccountInfo(ctx)

	executions := make([]*interfaces.RuleExecution, 0, len(instanceIDs))
	alerts := make([]*interfaces.RuleAlert, 0, len(instanceIDs))
	skipped := 0

	for index, entry := range evaluation.trace {
		if _, exist := existingExecutions[entry.InstanceID]; exist {
			skipped++
			continue
		}
		executionID, idErr := uuid.NewV7()
		if idErr != nil {
			return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError_ExecuteFailed).WithErrorDetails(idErr.Error())
		}
		executions = append(executions, &interfaces.RuleExecution{
			ExecutionID:    executionID.String(),
			KNID:           knID,
			Branch:         branch,
			BatchID:        batchID.String(),
			RuleID:         rule.RuleID,
			RuleVersion:    rule.RuleVersion,
			InstanceID:     entry.InstanceID,
			EvaluationTime: evaluationTime,
			TriggerSource:  interfaces.RULE_TRIGGER_SOURCE_MANUAL,
			Matched:        entry.Matched,
			Status:         interfaces.RULE_EXECUTION_STATUS_SUCCEEDED,
			Creator:        accountInfo,
			Updater:        accountInfo,
			CreateTime:     currentTime,
			UpdateTime:     currentTime,
		})

		if !entry.Matched {
			continue
		}
		if _, exist := existingAlerts[entry.InstanceID]; exist {
			continue
		}
		source := evaluation.hits[index].Source
		alertID, idErr := uuid.NewV7()
		if idErr != nil {
			return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError_ExecuteFailed).WithErrorDetails(idErr.Error())
		}
		alerts = append(alerts, &interfaces.RuleAlert{
			AlertID:         alertID.String(),
			KNID:            knID,
			Branch:          branch,
			RuleID:          rule.RuleID,
			RuleVersion:     rule.RuleVersion,
			ExecutionID:     executionID.String(),
			ObjectTypeID:    rule.ObjectTypeID,
			InstanceID:      entry.InstanceID,
			InstanceDisplay: entry.InstanceDisplay,
			RiskTypeID:      rule.RiskTypeID,
			Level:           rule.Level,
			Title:           renderRuleTemplate(rule.TitleTemplate, source, evaluation.mapping, rule.RuleName),
			Message:         renderRuleTemplate(rule.MessageTemplate, source, evaluation.mapping, ""),
			AlertTime:       evaluationTime,
			Status:          interfaces.RULE_ALERT_STATUS_NEW,
			Creator:         accountInfo,
			Updater:         accountInfo,
			CreateTime:      currentTime,
			UpdateTime:      currentTime,
		})
	}

	if len(executions) > 0 || len(alerts) > 0 {
		tx, txErr := rs.db.Begin()
		if txErr != nil {
			return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError_ExecuteFailed).WithErrorDetails(txErr.Error())
		}
		defer func() {
			if err != nil {
				if rollbackErr := tx.Rollback(); rollbackErr != nil {
					otellog.LogError(ctx, "ExecuteRule transaction rollback failed", rollbackErr)
				}
			} else if commitErr := tx.Commit(); commitErr != nil {
				otellog.LogError(ctx, "ExecuteRule transaction commit failed", commitErr)
			}
		}()

		if len(executions) > 0 {
			if err = rs.ra.BatchInsertRuleExecutions(ctx, tx, executions); err != nil {
				return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
					berrors.BknBackend_Rule_InternalError_ExecuteFailed).WithErrorDetails(err.Error())
			}
		}
		if len(alerts) > 0 {
			if err = rs.ra.BatchInsertRuleAlerts(ctx, tx, alerts); err != nil {
				return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
					berrors.BknBackend_Rule_InternalError_ExecuteFailed).WithErrorDetails(err.Error())
			}
		}
	}

	result = &interfaces.RuleExecuteResult{
		BatchID:        batchID.String(),
		EvaluationTime: evaluationTime,
		Scanned:        evaluation.scanned,
		Matched:        len(evaluation.hits),
		AlertsCreated:  len(alerts),
		Skipped:        skipped,
		Trace:          evaluation.trace,
	}
	span.SetStatus(codes.Ok, "")
	return result, nil
}

// runEvaluation loads the rule and object type, converts the condition tree into an OpenSearch
// query, and returns the matched instances together with a per-instance trace.
func (rs *ruleService) runEvaluation(ctx context.Context, knID string, branch string,
	ruleID string, limit int) (*ruleEvaluationContext, error) {
	if limit <= 0 {
		limit = interfaces.RuleEvaluationLimitDefault
	}
	if limit > interfaces.RuleEvaluationLimitMax {
		limit = interfaces.RuleEvaluationLimitMax
	}

	rules, err := rs.ra.GetRulesByIDs(ctx, knID, branch, []string{ruleID})
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_GetRulesByIDsFailed).WithErrorDetails(err.Error())
	}
	if len(rules) == 0 {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_RuleNotFound)
	}
	rule := rules[0]
	if rule.Status != interfaces.RULE_STATUS_ENABLED {
		return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_RuleNotEnabled).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "RuleNotEnabled", nil))
	}

	objectTypes, err := rs.ota.GetObjectTypesByIDs(ctx, nil, knID, branch, []string{rule.ObjectTypeID})
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	if len(objectTypes) == 0 {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_ObjectTypeNotFound).
			WithDescription(map[string]any{"objectTypeID": rule.ObjectTypeID})
	}
	objectType := objectTypes[0]
	indexName := ""
	if objectType.Status != nil {
		indexName = objectType.Status.Index
	}
	if strings.TrimSpace(indexName) == "" {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_ObjectTypeIndexNotFound).
			WithDescription(map[string]any{"objectTypeID": rule.ObjectTypeID})
	}

	fieldsMap, mapping := buildRuleConditionFields(objectType)
	rewriteConditionFields(rule.Condition, mapping)

	condition, err := cond.NewCondition(ctx, rule.Condition, cond.CUSTOM, fieldsMap)
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_ConditionInvalid).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "ConditionInvalid", map[string]any{"reason": err.Error()}))
	}
	query := map[string]any{"size": limit, "_source": true}
	if condition == nil {
		query["query"] = map[string]any{"match_all": map[string]any{}}
	} else {
		dsl, convertErr := condition.Convert(ctx, nil)
		if convertErr != nil {
			return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_ConditionInvalid).
				WithErrorDetails(ruleInvalidParameterDetail(ctx, "ConditionInvalid", map[string]any{"reason": convertErr.Error()}))
		}
		if strings.TrimSpace(dsl) == "" || strings.TrimSpace(dsl) == "{}" {
			query["query"] = map[string]any{"match_all": map[string]any{}}
		} else {
			var dslValue map[string]any
			if unmarshalErr := json.Unmarshal([]byte(dsl), &dslValue); unmarshalErr != nil {
				return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_ConditionInvalid).
					WithErrorDetails(ruleInvalidParameterDetail(ctx, "ConditionInvalid", map[string]any{"reason": unmarshalErr.Error()}))
			}
			query["query"] = dslValue
		}
	}

	hits, err := rs.osa.SearchData(ctx, indexName, query)
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_EvaluateFailed).WithErrorDetails(err.Error())
	}

	evaluation := &ruleEvaluationContext{
		rule:       rule,
		objectType: objectType,
		indexName:  indexName,
		mapping:    mapping,
		hits:       hits,
		scanned:    len(hits),
		trace:      make([]*interfaces.RuleEvaluateTraceEntry, 0, len(hits)),
	}
	if objectType.Status != nil && objectType.Status.DocCount > 0 {
		scanned := objectType.Status.DocCount
		if scanned > int64(limit) {
			scanned = int64(limit)
		}
		evaluation.scanned = int(scanned)
	}
	for _, hit := range hits {
		instanceID, display := ruleInstanceIdentity(objectType, hit.Source, mapping)
		evaluation.trace = append(evaluation.trace, &interfaces.RuleEvaluateTraceEntry{
			InstanceID:      instanceID,
			InstanceDisplay: display,
			Matched:         true,
		})
	}
	return evaluation, nil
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

// renderRuleTemplate replaces {{property}} placeholders with instance values. When the template is
// empty the fallback value is used.
func renderRuleTemplate(template string, source map[string]any, mapping map[string]string, fallback string) string {
	if strings.TrimSpace(template) == "" {
		return fallback
	}
	return ruleTemplatePlaceholder.ReplaceAllStringFunc(template, func(placeholder string) string {
		match := ruleTemplatePlaceholder.FindStringSubmatch(placeholder)
		if len(match) < 2 {
			return ""
		}
		value := lookupRuleSourceValue(source, match[1], mapping)
		if value == nil {
			return ""
		}
		return fmt.Sprint(value)
	})
}
