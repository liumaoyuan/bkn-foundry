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
	"math"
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
)

// ruleInstanceResult is one evaluated object instance and its conclusion.
type ruleInstanceResult struct {
	InstanceID       string
	PrimaryKeyValues map[string]any
	Display          string
	Source           map[string]any
	Matched          bool
	Result           string
	BranchIndex      int
}

// ruleEvaluationContext carries everything one test pass needs.
type ruleEvaluationContext struct {
	rule       *interfaces.RuleDefinition
	objectType *interfaces.ObjectType
	indexName  string
	mapping    map[string]string
	instances  []*ruleInstanceResult
}

func (rs *ruleService) TestRule(ctx context.Context, knID string, ruleID string,
	request interfaces.RuleTestRequest) (*interfaces.RuleTestResult, error) {
	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "TestRule")
	defer span.End()

	if err := validateRuleTestRequest(ctx, request); err != nil {
		return nil, err
	}

	branch := request.Branch
	if branch == "" {
		branch = interfaces.MAIN_BRANCH
	}
	if err := rs.checkKNPermission(ctx, knID, interfaces.OPERATION_TYPE_VIEW_DETAIL); err != nil {
		return nil, err
	}

	evaluation, err := rs.runEvaluation(ctx, knID, branch, ruleID, request.Limit,
		request.Filter, request.PrimaryKeyValues)
	if err != nil {
		return nil, err
	}

	singleMode := request.PrimaryKeyValues != nil
	if singleMode && len(evaluation.instances) == 0 {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_InstanceNotFound).
			WithDescription(map[string]any{"objectTypeID": evaluation.rule.ObjectTypeID}).
			WithErrorDetails("the instance identified by the supplied primary key values does not exist")
	}

	span.SetStatus(codes.Ok, "")
	return buildRuleTestResult(evaluation, request, singleMode), nil
}

// validateRuleTestRequest rejects ambiguous or out-of-range test options before any I/O.
func validateRuleTestRequest(ctx context.Context, request interfaces.RuleTestRequest) error {
	invalid := func(name string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, name, data))
	}

	if request.PrimaryKeyValues != nil {
		if len(request.PrimaryKeyValues) == 0 {
			return invalid("PrimaryKeyValuesRequired", nil)
		}
		if request.Filter != nil {
			return invalid("FilterConflictsWithPrimaryKey", nil)
		}
	}
	if request.Limit < 0 {
		return invalid("LimitInvalid", nil)
	}
	if request.TraceLimit != nil && *request.TraceLimit < 0 {
		return invalid("TraceLimitInvalid", nil)
	}
	return nil
}

// runEvaluation loads the rule and object type and evaluates the ordered enum branches against the
// object type's instance index. A non-nil primaryKeyValues switches to single-instance mode.
func (rs *ruleService) runEvaluation(ctx context.Context, knID string, branch string,
	ruleID string, limit int, filter *cond.CondCfg,
	primaryKeyValues map[string]any) (*ruleEvaluationContext, error) {
	singleMode := primaryKeyValues != nil
	if singleMode {
		limit = 1
	} else {
		if limit <= 0 {
			limit = interfaces.RuleEvaluationLimitDefault
		}
		if limit > interfaces.RuleEvaluationLimitMax {
			limit = interfaces.RuleEvaluationLimitMax
		}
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
	indexName, resolveErr := rs.objectTypeIndexName(ctx, objectType)
	if resolveErr != nil {
		return nil, resolveErr
	}
	if indexName == "" {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_ObjectTypeIndexNotFound).
			WithDescription(map[string]any{"objectTypeID": rule.ObjectTypeID})
	}

	fieldsMap, mapping := buildRuleConditionFields(objectType)

	// The base condition narrows every branch and the default branch alike: primary key values in
	// single-instance mode, or the caller's filter in batch mode.
	var base *cond.CondCfg
	if singleMode {
		base, err = buildRulePrimaryKeyCondition(ctx, objectType, mapping, primaryKeyValues)
		if err != nil {
			return nil, err
		}
	} else {
		base = filter
	}

	evaluation := &ruleEvaluationContext{
		rule:       rule,
		objectType: objectType,
		indexName:  indexName,
		mapping:    mapping,
	}

	if rule.ConclusionType != interfaces.RULE_CONCLUSION_TYPE_ENUM {
		return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "ConclusionTypeInvalid", nil))
	}
	instances, enumErr := rs.evaluateEnumBranches(ctx, rule, objectType, indexName,
		fieldsMap, mapping, base, limit)
	if enumErr != nil {
		return nil, enumErr
	}
	evaluation.instances = instances
	return evaluation, nil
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

// evaluateEnumBranches applies the ordered branches; the first matching branch wins and instances
// that match no branch receive the configured default value. base narrows both kinds of query.
func (rs *ruleService) evaluateEnumBranches(ctx context.Context, rule *interfaces.RuleDefinition,
	objectType *interfaces.ObjectType, indexName string, fieldsMap map[string]*cond.ViewField,
	mapping map[string]string, base *cond.CondCfg, limit int) ([]*ruleInstanceResult, error) {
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
		combined := combineRuleConditions(base, branch.Condition)
		rewriteConditionFields(combined, mapping)
		matches, err := rs.searchRuleInstances(ctx, objectType, indexName, mapping,
			combined, fieldsMap, remaining)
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
		defaultCondition := cloneCondCfg(base)
		rewriteConditionFields(defaultCondition, mapping)
		matches, err := rs.searchRuleInstances(ctx, objectType, indexName, mapping,
			defaultCondition, fieldsMap, remaining)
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
			berrors.BknBackend_Rule_InternalError_TestFailed).WithErrorDetails(err.Error())
	}
	instances := make([]*ruleInstanceResult, 0, len(hits))
	for _, hit := range hits {
		instanceID, display := ruleInstanceIdentity(objectType, hit.Source, mapping)
		instances = append(instances, &ruleInstanceResult{
			InstanceID:       instanceID,
			PrimaryKeyValues: rulePrimaryKeyValues(objectType, hit.Source, mapping),
			Display:          display,
			Source:           hit.Source,
			Matched:          true,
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

	subConds := make([]*cond.CondCfg, 0, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		value, exists := primaryKeyValues[primaryKey]
		if !exists || isBlankRuleValue(value) {
			return nil, invalid("PrimaryKeyRequired", map[string]any{"key": primaryKey})
		}
		indexField, exists := mapping[primaryKey]
		if !exists {
			return nil, invalid("PrimaryKeyInvalid", map[string]any{"key": primaryKey})
		}
		propertyType := ""
		if property := properties[primaryKey]; property != nil {
			propertyType = property.Type
		}
		normalized, normErr := normalizeRulePrimaryKeyValue(propertyType, value)
		if normErr != nil {
			return nil, invalid("PrimaryKeyInvalid", map[string]any{"key": primaryKey})
		}
		subConds = append(subConds, &cond.CondCfg{
			Field:     indexField,
			Operation: cond.OperationEq,
			ValueOptCfg: cond.ValueOptCfg{
				ValueFrom: cond.ValueFrom_Const,
				Value:     normalized,
			},
		})
	}

	if len(subConds) == 1 {
		return subConds[0], nil
	}
	return &cond.CondCfg{Operation: cond.OperationAnd, SubConds: subConds}, nil
}

// normalizeRulePrimaryKeyValue coerces a caller-supplied primary key value to the type the index
// mapping expects. Callers may send numbers as JSON strings, which is common for identifiers.
func normalizeRulePrimaryKeyValue(propertyType string, value any) (any, error) {
	switch strings.ToLower(strings.TrimSpace(propertyType)) {
	case "integer", "int", "long", "bigint", "unsigned integer", "unsigned_integer":
		return normalizeRuleInteger(value)
	case "float", "double", "decimal", "number":
		return normalizeRuleFloat(value)
	case "boolean", "bool":
		return normalizeRuleBool(value)
	default:
		return normalizeRuleString(value)
	}
}

func normalizeRuleInteger(value any) (any, error) {
	switch typed := value.(type) {
	case json.Number:
		if parsed, err := typed.Int64(); err == nil {
			return parsed, nil
		}
		parsed, err := typed.Float64()
		if err != nil || parsed != math.Trunc(parsed) {
			return nil, fmt.Errorf("value is not an integer")
		}
		return int64(parsed), nil
	case float64:
		if typed != math.Trunc(typed) {
			return nil, fmt.Errorf("value is not an integer")
		}
		return int64(typed), nil
	case float32:
		if float64(typed) != math.Trunc(float64(typed)) {
			return nil, fmt.Errorf("value is not an integer")
		}
		return int64(typed), nil
	case int:
		return int64(typed), nil
	case int32:
		return int64(typed), nil
	case int64:
		return typed, nil
	case string:
		parsed, err := strconv.ParseInt(strings.TrimSpace(typed), 10, 64)
		if err != nil {
			return nil, err
		}
		return parsed, nil
	default:
		return nil, fmt.Errorf("unsupported integer value type %T", value)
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

// buildRuleTestResult aggregates instance conclusions into counts plus a bounded trace.
func buildRuleTestResult(evaluation *ruleEvaluationContext, request interfaces.RuleTestRequest,
	singleMode bool) *interfaces.RuleTestResult {
	rule := evaluation.rule
	labels := ruleEnumLabels(rule)
	resultCounts := make(map[string]int, len(rule.EnumOptions))
	branchCounts := make(map[string]int)
	matched := 0
	for _, instance := range evaluation.instances {
		if instance.Matched {
			matched++
		}
		if instance.Result != "" {
			resultCounts[instance.Result]++
		}
		branchCounts[strconv.Itoa(instance.BranchIndex)]++
	}

	traceLimit := interfaces.RuleTestTraceLimitDefault
	if request.TraceLimit != nil {
		traceLimit = *request.TraceLimit
	}
	if traceLimit > interfaces.RuleTestTraceLimitMax {
		traceLimit = interfaces.RuleTestTraceLimitMax
	}
	traceSize := len(evaluation.instances)
	if traceLimit < traceSize {
		traceSize = traceLimit
	}
	trace := make([]*interfaces.RuleTestTraceEntry, 0, traceSize)
	for _, instance := range evaluation.instances[:traceSize] {
		trace = append(trace, &interfaces.RuleTestTraceEntry{
			InstanceID:      instance.InstanceID,
			InstanceDisplay: instance.Display,
			Matched:         instance.Matched,
			Result:          instance.Result,
			ResultLabel:     labels[instance.Result],
			BranchIndex:     instance.BranchIndex,
		})
	}

	mode := interfaces.RULE_TEST_MODE_BATCH
	if singleMode {
		mode = interfaces.RULE_TEST_MODE_SINGLE
	}
	result := &interfaces.RuleTestResult{
		Mode:           mode,
		RuleID:         rule.RuleID,
		RuleVersion:    rule.RuleVersion,
		ObjectTypeID:   rule.ObjectTypeID,
		IndexName:      evaluation.indexName,
		DefaultResult:  rule.DefaultResult,
		Scanned:        len(evaluation.instances),
		Matched:        matched,
		ResultCounts:   resultCounts,
		BranchCounts:   branchCounts,
		TraceTotal:     len(evaluation.instances),
		TraceTruncated: traceSize < len(evaluation.instances),
		Trace:          trace,
	}

	if singleMode && len(evaluation.instances) == 1 {
		instance := evaluation.instances[0]
		result.Instance = &interfaces.RuleTestInstance{
			InstanceID:       instance.InstanceID,
			PrimaryKeyValues: instance.PrimaryKeyValues,
			InstanceDisplay:  instance.Display,
			Matched:          instance.Matched,
			Result:           instance.Result,
			ResultLabel:      labels[instance.Result],
			BranchIndex:      instance.BranchIndex,
		}
		if request.IncludeSource {
			result.Instance.Source = instance.Source
		}
	}
	return result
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
