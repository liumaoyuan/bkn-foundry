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
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/openbkn-ai/bkn-foundry/comm-go/hydra"
	"github.com/openbkn-ai/bkn-foundry/comm-go/logger"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	attr "go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/visitor"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// UpdateObjectInstancePropertiesByIn handles
// PATCH /api/bkn-backend/in/v1/knowledge-networks/:kn_id/object-types/:ot_id/instances.
func (r *restHandler) UpdateObjectInstancePropertiesByIn(c *gin.Context) {
	r.UpdateObjectInstanceProperties(c, visitor.GenerateVisitor(c))
}

// UpdateObjectInstanceProperties writes property values back into one object instance. The body is
// decoded with json.Number so large numeric primary keys keep their precision.
func (r *restHandler) UpdateObjectInstanceProperties(c *gin.Context, visitor hydra.Visitor) {
	logger.Debug("Handler UpdateObjectInstanceProperties Start")
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()

	accountInfo := interfaces.AccountInfo{
		ID:   visitor.ID,
		Type: string(visitor.Type),
	}
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, accountInfo)
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	knID := c.Param("kn_id")
	otID := c.Param("ot_id")
	branch := c.DefaultQuery("branch", interfaces.MAIN_BRANCH)

	raw, readErr := c.GetRawData()
	if readErr != nil || len(raw) == 0 {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(commonValidationDetail(ctx, "RequestBindingFailed", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	var request interfaces.ObjectInstancePropertyUpdateRequest
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&request); err != nil {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(commonValidationDetail(ctx, "RequestBindingFailed", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	if strings.TrimSpace(request.Branch) == "" {
		request.Branch = branch
	}
	branch = request.Branch

	span.SetAttributes(
		attr.Key("kn_id").String(knID),
		attr.Key("ot_id").String(otID),
		attr.Key("branch").String(branch),
	)

	_, exist, err := r.kns.CheckKNExistByID(ctx, knID, branch)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	if !exist {
		httpErr := rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_KnowledgeNetwork_NotFound)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	result, err := r.ots.UpdateObjectInstanceProperties(ctx, knID, branch, otID, &request)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	r.enqueueInstanceTrigger(ctx, knID, branch, otID,
		interfaces.RULE_TRIGGER_EVENT_UPDATE, result.PrimaryKeyValues)

	oteltrace.AddHttpAttrs4Ok(span, http.StatusOK)
	logger.Debug("Handler UpdateObjectInstanceProperties Success")
	rest.ReplyOK(c, http.StatusOK, result)
}

// CreateObjectInstanceByIn handles
// POST /api/bkn-backend/in/v1/knowledge-networks/:kn_id/object-types/:ot_id/instances.
func (r *restHandler) CreateObjectInstanceByIn(c *gin.Context) {
	r.CreateObjectInstance(c, visitor.GenerateVisitor(c))
}

// CreateObjectInstance creates one object instance in the object type's data source.
func (r *restHandler) CreateObjectInstance(c *gin.Context, visitor hydra.Visitor) {
	logger.Debug("Handler CreateObjectInstance Start")
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()

	accountInfo := interfaces.AccountInfo{
		ID:   visitor.ID,
		Type: string(visitor.Type),
	}
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, accountInfo)
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	knID := c.Param("kn_id")
	otID := c.Param("ot_id")
	branch := c.DefaultQuery("branch", interfaces.MAIN_BRANCH)

	var request interfaces.ObjectInstanceCreateRequest
	if !decodeObjectInstanceBody(ctx, c, &request) {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(commonValidationDetail(ctx, "RequestBindingFailed", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	if strings.TrimSpace(request.Branch) == "" {
		request.Branch = branch
	}
	branch = request.Branch

	span.SetAttributes(
		attr.Key("kn_id").String(knID),
		attr.Key("ot_id").String(otID),
		attr.Key("branch").String(branch),
	)

	if !checkKNExists(ctx, c, span, r.kns, knID, branch) {
		return
	}

	result, err := r.ots.CreateObjectInstance(ctx, knID, branch, otID, &request)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	r.enqueueInstanceTrigger(ctx, knID, branch, otID,
		interfaces.RULE_TRIGGER_EVENT_CREATE, result.PrimaryKeyValues)

	oteltrace.AddHttpAttrs4Ok(span, http.StatusCreated)
	logger.Debug("Handler CreateObjectInstance Success")
	rest.ReplyOK(c, http.StatusCreated, result)
}

// DeleteObjectInstanceByIn handles
// DELETE /api/bkn-backend/in/v1/knowledge-networks/:kn_id/object-types/:ot_id/instances.
func (r *restHandler) DeleteObjectInstanceByIn(c *gin.Context) {
	r.DeleteObjectInstance(c, visitor.GenerateVisitor(c))
}

// DeleteObjectInstance physically deletes one object instance selected by its complete primary key.
func (r *restHandler) DeleteObjectInstance(c *gin.Context, visitor hydra.Visitor) {
	logger.Debug("Handler DeleteObjectInstance Start")
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()

	accountInfo := interfaces.AccountInfo{
		ID:   visitor.ID,
		Type: string(visitor.Type),
	}
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, accountInfo)
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	knID := c.Param("kn_id")
	otID := c.Param("ot_id")
	branch := c.DefaultQuery("branch", interfaces.MAIN_BRANCH)

	var request interfaces.ObjectInstanceDeleteRequest
	if !decodeObjectInstanceBody(ctx, c, &request) {
		httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(commonValidationDetail(ctx, "RequestBindingFailed", nil))
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}
	if strings.TrimSpace(request.Branch) == "" {
		request.Branch = branch
	}
	branch = request.Branch

	span.SetAttributes(
		attr.Key("kn_id").String(knID),
		attr.Key("ot_id").String(otID),
		attr.Key("branch").String(branch),
	)

	if !checkKNExists(ctx, c, span, r.kns, knID, branch) {
		return
	}

	result, err := r.ots.DeleteObjectInstance(ctx, knID, branch, otID, &request)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	oteltrace.AddHttpAttrs4Ok(span, http.StatusOK)
	logger.Debug("Handler DeleteObjectInstance Success")
	rest.ReplyOK(c, http.StatusOK, result)
}

// enqueueInstanceTrigger records one instance write in the rule trigger outbox. Rule evaluation is
// asynchronous and must never fail or delay the write itself, so a failure is only logged.
func (r *restHandler) enqueueInstanceTrigger(ctx context.Context, knID string, branch string,
	otID string, event string, identity map[string]any) {
	if r.ruleTriggers == nil || len(identity) == 0 {
		return
	}
	// The write already succeeded; a client disconnect must not drop the trigger.
	enqueueCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := r.ruleTriggers.EnqueueInstanceTrigger(enqueueCtx, knID, branch, otID, event, identity); err != nil {
		logger.Warnf("Failed to enqueue rule trigger %s for object type %s in kn %s: %v",
			event, otID, knID, err)
	}
}

// decodeObjectInstanceBody decodes an instance write body with json.Number so large
// numeric primary keys keep their precision. It reports false when the body is missing
// or malformed.
func decodeObjectInstanceBody(ctx context.Context, c *gin.Context, request any) bool {
	raw, readErr := c.GetRawData()
	if readErr != nil || len(raw) == 0 {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	return decoder.Decode(request) == nil
}

// checkKNExists replies with 404 when the knowledge network does not exist and reports
// whether the caller may continue.
func checkKNExists(ctx context.Context, c *gin.Context, span trace.Span,
	kns interfaces.KNService, knID string, branch string) bool {
	_, exist, err := kns.CheckKNExistByID(ctx, knID, branch)
	if err != nil {
		httpErr := err.(*rest.HTTPError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return false
	}
	if !exist {
		httpErr := rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_KnowledgeNetwork_NotFound)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return false
	}
	return true
}
