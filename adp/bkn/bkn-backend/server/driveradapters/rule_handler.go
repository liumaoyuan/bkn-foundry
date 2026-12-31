// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package driveradapters

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/openbkn-ai/bkn-foundry/comm-go/hydra"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	attr "go.opentelemetry.io/otel/attribute"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/visitor"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func (r *restHandler) CreateRulesByEx(c *gin.Context) {
	visitor, err := r.verifyOAuth(rest.GetLanguageCtx(c), c)
	if err != nil {
		return
	}
	r.CreateRules(c, visitor)
}

func (r *restHandler) CreateRules(c *gin.Context, visitor hydra.Visitor) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()

	accountInfo := interfaces.AccountInfo{ID: visitor.ID, Type: string(visitor.Type)}
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, accountInfo)
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	knID := c.Param("kn_id")
	branch := c.DefaultQuery("branch", interfaces.MAIN_BRANCH)
	span.SetAttributes(attr.Key("kn_id").String(knID), attr.Key("branch").String(branch))

	if !r.checkKNExists(ctx, c, knID, branch) {
		return
	}

	mode := c.DefaultQuery(interfaces.QueryParam_ImportMode, interfaces.ImportMode_Normal)
	if httpErr := validateImportMode(ctx, mode); httpErr != nil {
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	var requestData struct {
		Entries         []*interfaces.RuleDefinition `json:"entries"`
		TriggerExisting bool                         `json:"trigger_existing"`
	}
	if err := c.ShouldBindJSON(&requestData); err != nil {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, "RequestBindingFailed", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	if len(requestData.Entries) == 0 {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, "EntriesRequired", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	for _, rule := range requestData.Entries {
		if rule == nil {
			httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
				WithErrorDetails(ruleInvalidDetail(ctx, "RequestBindingFailed", nil))
			oteltrace.AddHttpAttrs4HttpError(span, httpErr)
			rest.ReplyError(c, httpErr)
			return
		}
		rule.KNID = knID
		rule.Branch = branch
		if requestData.TriggerExisting {
			rule.InitialRun = &interfaces.RuleInitialRun{}
		}
	}
	if err := ValidateRules(ctx, knID, requestData.Entries); err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	ids, err := r.rules.CreateRules(ctx, nil, requestData.Entries, mode)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	result := make([]any, 0, len(ids))
	for i, id := range ids {
		entry := map[string]any{"id": id}
		if requestData.TriggerExisting {
			entry["existing_queued"] = requestData.Entries[i].InitialRun.Queued
		}
		result = append(result, entry)
	}
	oteltrace.AddHttpAttrs4Ok(span, http.StatusCreated)
	rest.ReplyOK(c, http.StatusCreated, result)
}

func (r *restHandler) ListRulesByEx(c *gin.Context) {
	visitor, err := r.verifyOAuth(rest.GetLanguageCtx(c), c)
	if err != nil {
		return
	}
	r.ListRules(c, visitor)
}

func (r *restHandler) ListRules(c *gin.Context, visitor hydra.Visitor) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()

	accountInfo := interfaces.AccountInfo{ID: visitor.ID, Type: string(visitor.Type)}
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, accountInfo)
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	knID := c.Param("kn_id")
	branch := c.DefaultQuery("branch", interfaces.MAIN_BRANCH)
	span.SetAttributes(attr.Key("kn_id").String(knID), attr.Key("branch").String(branch))

	if !r.checkKNExists(ctx, c, knID, branch) {
		return
	}

	offset := c.DefaultQuery("offset", interfaces.DEFAULT_OFFEST)
	limit := c.DefaultQuery("limit", interfaces.DEFAULT_LIMIT)
	sort := c.DefaultQuery("sort", "update_time")
	direction := c.DefaultQuery("direction", interfaces.DESC_DIRECTION)
	pageParam, err := validatePaginationQueryParameters(ctx, offset, limit, sort, direction, interfaces.RuleDefinitionSort)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	query := interfaces.RuleDefinitionsQueryParams{
		PaginationQueryParameters: pageParam,
		NamePattern:               c.Query("name_pattern"),
		Status:                    c.Query("status"),
		Branch:                    branch,
		KNID:                      knID,
	}

	list, total, err := r.rules.ListRules(ctx, query)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	oteltrace.AddHttpAttrs4Ok(span, http.StatusOK)
	rest.ReplyOK(c, http.StatusOK, map[string]any{"entries": list, "total_count": total})
}

func (r *restHandler) ListRuleRunLogsByEx(c *gin.Context) {
	visitor, err := r.verifyOAuth(rest.GetLanguageCtx(c), c)
	if err != nil {
		return
	}
	r.ListRuleRunLogs(c, visitor)
}

// ListRuleRunLogs returns the executions that instance writes triggered automatically. The caller
// needs view permission on the knowledge network, not modify permission on the rules.
func (r *restHandler) ListRuleRunLogs(c *gin.Context, visitor hydra.Visitor) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()

	accountInfo := interfaces.AccountInfo{ID: visitor.ID, Type: string(visitor.Type)}
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, accountInfo)
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	knID := c.Param("kn_id")
	branch := c.DefaultQuery("branch", interfaces.MAIN_BRANCH)
	span.SetAttributes(attr.Key("kn_id").String(knID), attr.Key("branch").String(branch))

	if !r.checkKNExists(ctx, c, knID, branch) {
		return
	}

	offset := c.DefaultQuery("offset", interfaces.DEFAULT_OFFEST)
	limit := c.DefaultQuery("limit", interfaces.DEFAULT_LIMIT)
	sort := c.DefaultQuery("sort", "create_time")
	direction := c.DefaultQuery("direction", interfaces.DESC_DIRECTION)
	pageParam, err := validatePaginationQueryParameters(ctx, offset, limit, sort, direction, interfaces.RuleRunLogSort)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	query := interfaces.RuleRunLogQueryParams{
		PaginationQueryParameters: pageParam,
		KNID:                      knID,
		Branch:                    branch,
		ChainID:                   c.Query("chain_id"),
		RuleID:                    c.Query("rule_id"),
		ObjectTypeID:              c.Query("object_type_id"),
		TriggerEvent:              c.Query("trigger_event"),
		Status:                    c.Query("status"),
	}

	list, total, err := r.ruleTriggers.ListRuleRunLogs(ctx, query)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	oteltrace.AddHttpAttrs4Ok(span, http.StatusOK)
	rest.ReplyOK(c, http.StatusOK, map[string]any{"entries": list, "total_count": total})
}

func (r *restHandler) GetRulesByEx(c *gin.Context) {
	visitor, err := r.verifyOAuth(rest.GetLanguageCtx(c), c)
	if err != nil {
		return
	}
	r.GetRules(c, visitor)
}

func (r *restHandler) GetRules(c *gin.Context, visitor hydra.Visitor) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()

	accountInfo := interfaces.AccountInfo{ID: visitor.ID, Type: string(visitor.Type)}
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, accountInfo)
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	knID := c.Param("kn_id")
	ruleIDsStr := c.Param("rule_ids")
	branch := c.DefaultQuery("branch", interfaces.MAIN_BRANCH)
	span.SetAttributes(attr.Key("kn_id").String(knID), attr.Key("rule_ids").String(ruleIDsStr), attr.Key("branch").String(branch))

	if !r.checkKNExists(ctx, c, knID, branch) {
		return
	}

	ruleIDs := common.StringToStringSlice(ruleIDsStr)
	list, err := r.rules.GetRulesByIDs(ctx, knID, branch, ruleIDs)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	if len(list) != len(ruleIDs) {
		httpErr := rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_RuleNotFound)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	oteltrace.AddHttpAttrs4Ok(span, http.StatusOK)
	rest.ReplyOK(c, http.StatusOK, map[string]any{"entries": list})
}

func (r *restHandler) UpdateRuleByEx(c *gin.Context) {
	visitor, err := r.verifyOAuth(rest.GetLanguageCtx(c), c)
	if err != nil {
		return
	}
	r.UpdateRule(c, visitor)
}

func (r *restHandler) UpdateRule(c *gin.Context, visitor hydra.Visitor) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()

	accountInfo := interfaces.AccountInfo{ID: visitor.ID, Type: string(visitor.Type)}
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, accountInfo)
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	knID := c.Param("kn_id")
	ruleID := c.Param("rule_ids")
	branch := c.DefaultQuery("branch", interfaces.MAIN_BRANCH)
	span.SetAttributes(attr.Key("kn_id").String(knID), attr.Key("rule_id").String(ruleID), attr.Key("branch").String(branch))

	if !r.checkKNExists(ctx, c, knID, branch) {
		return
	}

	if _, exist, err := r.rules.CheckRuleExistByID(ctx, knID, branch, ruleID); err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	} else if !exist {
		httpErr := rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_RuleNotFound)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	var rule interfaces.RuleDefinition
	if err := c.ShouldBindJSON(&rule); err != nil {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, "RequestBindingFailed", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	rule.RuleID = ruleID
	rule.KNID = knID
	rule.Branch = branch

	if err := ValidateRule(ctx, &rule); err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	if err := r.rules.UpdateRule(ctx, nil, &rule); err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	oteltrace.AddHttpAttrs4Ok(span, http.StatusNoContent)
	rest.ReplyOK(c, http.StatusNoContent, nil)
}

func (r *restHandler) DeleteRules(c *gin.Context) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()

	visitor, err := r.verifyOAuth(ctx, c)
	if err != nil {
		return
	}
	accountInfo := interfaces.AccountInfo{ID: visitor.ID, Type: string(visitor.Type)}
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, accountInfo)
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	knID := c.Param("kn_id")
	ruleIDsStr := c.Param("rule_ids")
	branch := c.DefaultQuery("branch", interfaces.MAIN_BRANCH)
	span.SetAttributes(attr.Key("kn_id").String(knID), attr.Key("rule_ids").String(ruleIDsStr), attr.Key("branch").String(branch))

	if !r.checkKNExists(ctx, c, knID, branch) {
		return
	}

	ruleIDs := common.StringToStringSlice(ruleIDsStr)
	auditNames := make([]string, 0, len(ruleIDs))
	for _, ruleID := range ruleIDs {
		name, exist, checkErr := r.rules.CheckRuleExistByID(ctx, knID, branch, ruleID)
		if checkErr != nil {
			httpErr := checkErr.(*rest.HTTPError)
			oteltrace.AddHttpAttrs4HttpError(span, httpErr)
			rest.ReplyError(c, httpErr)
			return
		}
		if !exist {
			httpErr := rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_RuleNotFound)
			oteltrace.AddHttpAttrs4HttpError(span, httpErr)
			rest.ReplyError(c, httpErr)
			return
		}
		auditNames = append(auditNames, name)
	}

	if err := r.rules.DeleteRulesByIDs(ctx, nil, knID, branch, ruleIDs); err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	c.Set("operation_audit_target_names", auditNames)
	oteltrace.AddHttpAttrs4Ok(span, http.StatusNoContent)
	rest.ReplyOK(c, http.StatusNoContent, nil)
}

func (r *restHandler) RunRuleByEx(c *gin.Context) {
	visitor, err := r.verifyOAuth(rest.GetLanguageCtx(c), c)
	if err != nil {
		return
	}
	r.RunRule(c, visitor)
}

// RunRuleByIn serves internal callers; the caller identity travels in the forwarded headers
// instead of an OAuth token.
func (r *restHandler) RunRuleByIn(c *gin.Context) {
	r.RunRule(c, visitor.GenerateVisitor(c))
}

func (r *restHandler) RunRule(c *gin.Context, visitor hydra.Visitor) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()

	accountInfo := interfaces.AccountInfo{ID: visitor.ID, Type: string(visitor.Type)}
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, accountInfo)
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	knID := c.Param("kn_id")
	ruleIDsParam := c.Param("rule_ids")
	branch := c.DefaultQuery("branch", interfaces.MAIN_BRANCH)
	span.SetAttributes(attr.Key("kn_id").String(knID), attr.Key("rule_ids").String(ruleIDsParam), attr.Key("branch").String(branch))

	if !r.checkKNExists(ctx, c, knID, branch) {
		return
	}

	ruleIDs := common.StringToStringSlice(ruleIDsParam)
	if len(ruleIDs) != 1 {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, "MultipleRuleIDsNotSupported", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	var request interfaces.RuleRunRequest
	raw, readErr := c.GetRawData()
	if readErr != nil {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, "RequestBindingFailed", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &request); err != nil {
			httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
				WithErrorDetails(ruleInvalidDetail(ctx, "RequestBindingFailed", nil))
			oteltrace.AddHttpAttrs4HttpError(span, httpErr)
			rest.ReplyError(c, httpErr)
			return
		}
		if err := decodeRuleInstanceIdentities(raw, &request.InstanceIdentities); err != nil {
			httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
				WithErrorDetails(ruleInvalidDetail(ctx, "RequestBindingFailed", nil))
			oteltrace.AddHttpAttrs4HttpError(span, httpErr)
			rest.ReplyError(c, httpErr)
			return
		}
	}
	if request.Branch == "" {
		request.Branch = branch
	}

	result, err := r.rules.RunRule(ctx, knID, ruleIDs[0], request)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	oteltrace.AddHttpAttrs4Ok(span, http.StatusOK)
	rest.ReplyOK(c, http.StatusOK, result)
}

func (r *restHandler) ExecuteRuleByEx(c *gin.Context) {
	visitor, err := r.verifyOAuth(rest.GetLanguageCtx(c), c)
	if err != nil {
		return
	}
	r.ExecuteRule(c, visitor)
}

// ExecuteRuleByIn serves internal callers; the caller identity travels in the forwarded headers
// instead of an OAuth token.
func (r *restHandler) ExecuteRuleByIn(c *gin.Context) {
	r.ExecuteRule(c, visitor.GenerateVisitor(c))
}

// ExecuteRule performs a real execution of one rule. Unlike the trial run, it writes object data,
// creates objects, and calls action types or functions.
func (r *restHandler) ExecuteRule(c *gin.Context, visitor hydra.Visitor) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()

	accountInfo := interfaces.AccountInfo{ID: visitor.ID, Type: string(visitor.Type)}
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, accountInfo)
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	knID := c.Param("kn_id")
	ruleIDsParam := c.Param("rule_ids")
	branch := c.DefaultQuery("branch", interfaces.MAIN_BRANCH)
	span.SetAttributes(attr.Key("kn_id").String(knID), attr.Key("rule_ids").String(ruleIDsParam), attr.Key("branch").String(branch))

	if !r.checkKNExists(ctx, c, knID, branch) {
		return
	}

	ruleIDs := common.StringToStringSlice(ruleIDsParam)
	if len(ruleIDs) != 1 {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, "MultipleRuleIDsNotSupported", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	var request interfaces.RuleExecuteRequest
	raw, readErr := c.GetRawData()
	if readErr != nil {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, "RequestBindingFailed", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	if len(raw) == 0 {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, "RequestBindingFailed", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	if err := json.Unmarshal(raw, &request); err != nil {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, "RequestBindingFailed", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	if err := decodeRuleInstanceIdentities(raw, &request.InstanceIdentities); err != nil {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidDetail(ctx, "RequestBindingFailed", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	if request.Branch == "" {
		request.Branch = branch
	}

	result, err := r.rules.ExecuteRule(ctx, knID, ruleIDs[0], request)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	oteltrace.AddHttpAttrs4Ok(span, http.StatusOK)
	rest.ReplyOK(c, http.StatusOK, result)
}

// decodeRuleInstanceIdentities re-decodes instance identities with json.Number so large numeric
// keys keep their precision instead of passing through float64.
func decodeRuleInstanceIdentities(raw []byte, identities *[]map[string]any) error {
	var envelope struct {
		InstanceIdentities []map[string]json.RawMessage `json:"instance_identities"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return err
	}
	if envelope.InstanceIdentities == nil {
		return nil
	}
	decoded := make([]map[string]any, 0, len(envelope.InstanceIdentities))
	for _, rawIdentity := range envelope.InstanceIdentities {
		identity := make(map[string]any, len(rawIdentity))
		for key, rawValue := range rawIdentity {
			decoder := json.NewDecoder(bytes.NewReader(rawValue))
			decoder.UseNumber()
			var value any
			if err := decoder.Decode(&value); err != nil {
				return err
			}
			identity[key] = value
		}
		decoded = append(decoded, identity)
	}
	*identities = decoded
	return nil
}

func (r *restHandler) ListRulesByIn(c *gin.Context) {
	r.ListRules(c, visitor.GenerateVisitor(c))
}

func (r *restHandler) GetRulesByIn(c *gin.Context) {
	r.GetRules(c, visitor.GenerateVisitor(c))
}

// checkKNExists replies with 404 when the knowledge network does not exist.
func (r *restHandler) checkKNExists(ctx context.Context, c *gin.Context, knID string, branch string) bool {
	_, exist, err := r.kns.CheckKNExistByID(ctx, knID, branch)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		rest.ReplyError(c, httpErr)
		return false
	}
	if !exist {
		httpErr := rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_KnowledgeNetwork_NotFound)
		rest.ReplyError(c, httpErr)
		return false
	}
	return true
}
