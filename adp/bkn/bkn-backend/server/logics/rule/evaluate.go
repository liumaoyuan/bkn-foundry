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

// ruleInstanceResult is one evaluated object instance and its conclusion.
type ruleInstanceResult struct {
	InstanceID  string
	Display     string
	Source      map[string]any
	Matched     bool
	Result      string
	BranchIndex int
}

// ruleEvaluationContext carries everything one evaluation pass needs.
type ruleEvaluationContext struct {
	rule       *interfaces.RuleDefinition
	objectType *interfaces.ObjectType
	indexName  string
	mapping    map[string]string
	instances  []*ruleInstanceResult
	scanned    int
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
		Matched:      countMatchedInstances(evaluation.instances),
		Trace:        buildRuleTrace(evaluation.instances),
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

	instanceIDs := make([]string, 0, len(evaluation.instances))
	for _, entry := range evaluation.instances {
		instanceIDs = append(instanceIDs, entry.InstanceID)
	}

	existingExecutions, err := rs.ra.FindRuleExecutionKeys(ctx, knID, branch, rule.RuleID,
		rule.RuleVersion, evaluationTime, instanceIDs)
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_ExecuteFailed).WithErrorDetails(err.Error())
	}

	var existingAlerts map[string]struct{}
	if rule.ConclusionType == interfaces.RULE_CONCLUSION_TYPE_ALERT {
		existingAlerts, err = rs.ra.FindRuleAlertKeys(ctx, knID, branch, rule.RuleID,
			rule.RuleVersion, evaluationTime, instanceIDs)
		if err != nil {
			return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError_ExecuteFailed).WithErrorDetails(err.Error())
		}
	}

	batchID, err := uuid.NewV7()
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError_ExecuteFailed).WithErrorDetails(err.Error())
	}
	currentTime := time.Now().UnixMilli()
	accountInfo := ruleAccountInfo(ctx)
	labels := ruleEnumLabels(rule)

	executions := make([]*interfaces.RuleExecution, 0, len(instanceIDs))
	alerts := make([]*interfaces.RuleAlert, 0, len(instanceIDs))
	resultCounts := map[string]int{}
	skipped := 0

	for _, entry := range evaluation.instances {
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
			Result:         entry.Result,
			ResultLabel:    labels[entry.Result],
			BranchIndex:    entry.BranchIndex,
			Status:         interfaces.RULE_EXECUTION_STATUS_SUCCEEDED,
			Creator:        accountInfo,
			Updater:        accountInfo,
			CreateTime:     currentTime,
			UpdateTime:     currentTime,
		})
		if entry.Result != "" {
			resultCounts[entry.Result]++
		}

		if rule.ConclusionType != interfaces.RULE_CONCLUSION_TYPE_ALERT || !entry.Matched {
			continue
		}
		if _, exist := existingAlerts[entry.InstanceID]; exist {
			continue
		}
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
			InstanceDisplay: entry.Display,
			RiskTypeID:      rule.RiskTypeID,
			Level:           rule.Level,
			Title:           renderRuleTemplate(rule.TitleTemplate, entry.Source, evaluation.mapping, rule.RuleName),
			Message:         renderRuleTemplate(rule.MessageTemplate, entry.Source, evaluation.mapping, ""),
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
		Matched:        countMatchedInstances(evaluation.instances),
		AlertsCreated:  len(alerts),
		Skipped:        skipped,
		Trace:          buildRuleTrace(evaluation.instances),
	}
	if rule.ConclusionType == interfaces.RULE_CONCLUSION_TYPE_ENUM {
		result.ResultCounts = resultCounts
	}
	span.SetStatus(codes.Ok, "")
	return result, nil
}

// runEvaluation loads the rule and object type and evaluates either the single alert condition or
// the ordered enum branches against the object type's instance index.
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
	evaluation := &ruleEvaluationContext{
		rule:       rule,
		objectType: objectType,
		indexName:  indexName,
		mapping:    mapping,
	}

	switch rule.ConclusionType {
	case interfaces.RULE_CONCLUSION_TYPE_ENUM:
		instances, enumErr := rs.evaluateEnumBranches(ctx, rule, objectType, indexName, fieldsMap, mapping, limit)
		if enumErr != nil {
			return nil, enumErr
		}
		evaluation.instances = instances
	default:
		rewriteConditionFields(rule.Condition, mapping)
		instances, alertErr := rs.searchRuleInstances(ctx, objectType, indexName, mapping,
			rule.Condition, fieldsMap, limit)
		if alertErr != nil {
			return nil, alertErr
		}
		evaluation.instances = instances
	}

	evaluation.scanned = len(evaluation.instances)
	if objectType.Status != nil && objectType.Status.DocCount > 0 {
		scanned := objectType.Status.DocCount
		if scanned > int64(limit) {
			scanned = int64(limit)
		}
		evaluation.scanned = int(scanned)
	}
	return evaluation, nil
}

// evaluateEnumBranches applies the ordered branches; the first matching branch wins and instances
// that match no branch receive the configured default value.
func (rs *ruleService) evaluateEnumBranches(ctx context.Context, rule *interfaces.RuleDefinition,
	objectType *interfaces.ObjectType, indexName string, fieldsMap map[string]*cond.ViewField,
	mapping map[string]string, limit int) ([]*ruleInstanceResult, error) {
	instances := make([]*ruleInstanceResult, 0)
	seen := make(map[string]struct{})
	remaining := limit

	for index, branch := range rule.Branches {
		if remaining <= 0 {
			break
		}
		if branch == nil || branch.Condition == nil {
			continue
		}
		rewriteConditionFields(branch.Condition, mapping)
		matches, err := rs.searchRuleInstances(ctx, objectType, indexName, mapping,
			branch.Condition, fieldsMap, remaining)
		if err != nil {
			return nil, err
		}
		for _, match := range matches {
			if _, duplicate := seen[match.InstanceID]; duplicate {
				continue
			}
			seen[match.InstanceID] = struct{}{}
			match.Result = branch.Result
			match.BranchIndex = index
			instances = append(instances, match)
			remaining--
			if remaining == 0 {
				break
			}
		}
	}

	if remaining > 0 {
		matches, err := rs.searchRuleInstances(ctx, objectType, indexName, mapping,
			nil, fieldsMap, remaining)
		if err != nil {
			return nil, err
		}
		for _, match := range matches {
			if _, duplicate := seen[match.InstanceID]; duplicate {
				continue
			}
			seen[match.InstanceID] = struct{}{}
			match.Matched = false
			match.Result = rule.DefaultResult
			match.BranchIndex = -1
			instances = append(instances, match)
			remaining--
			if remaining == 0 {
				break
			}
		}
	}
	return instances, nil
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
			berrors.BknBackend_Rule_InternalError_EvaluateFailed).WithErrorDetails(err.Error())
	}
	instances := make([]*ruleInstanceResult, 0, len(hits))
	for _, hit := range hits {
		instanceID, display := ruleInstanceIdentity(objectType, hit.Source, mapping)
		instances = append(instances, &ruleInstanceResult{
			InstanceID:  instanceID,
			Display:     display,
			Source:      hit.Source,
			Matched:     true,
			BranchIndex: -1,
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

func buildRuleTrace(instances []*ruleInstanceResult) []*interfaces.RuleEvaluateTraceEntry {
	trace := make([]*interfaces.RuleEvaluateTraceEntry, 0, len(instances))
	for _, instance := range instances {
		trace = append(trace, &interfaces.RuleEvaluateTraceEntry{
			InstanceID:      instance.InstanceID,
			InstanceDisplay: instance.Display,
			Matched:         instance.Matched,
			Result:          instance.Result,
			BranchIndex:     instance.BranchIndex,
		})
	}
	return trace
}

func countMatchedInstances(instances []*ruleInstanceResult) int {
	matched := 0
	for _, instance := range instances {
		if instance.Matched {
			matched++
		}
	}
	return matched
}

func ruleEnumLabels(rule *interfaces.RuleDefinition) map[string]string {
	labels := make(map[string]string, len(rule.EnumOptions))
	for _, option := range rule.EnumOptions {
		if option == nil || option.Value == "" {
			continue
		}
		label := option.Label
		if label == "" {
			label = option.Value
		}
		labels[option.Value] = label
	}
	return labels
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
