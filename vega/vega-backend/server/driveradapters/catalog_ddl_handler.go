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

	"github.com/gin-gonic/gin"
	"github.com/openbkn-ai/bkn-foundry/comm-go/hydra"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"go.opentelemetry.io/otel/trace"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/common/visitor"
	verrors "github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

// ========== Create Namespace ==========

// CreateCatalogDDLNamespaceByEx handles POST /api/vega-backend/v1/catalogs/:id/ddl/namespaces (External)
func (r *restHandler) CreateCatalogDDLNamespaceByEx(c *gin.Context) {
	visitor, err := r.verifyOAuth(rest.GetLanguageCtx(c), c)
	if err != nil {
		return
	}
	r.createCatalogDDLNamespace(c, visitor)
}

// CreateCatalogDDLNamespaceByIn handles POST /api/vega-backend/in/v1/catalogs/:id/ddl/namespaces (Internal)
func (r *restHandler) CreateCatalogDDLNamespaceByIn(c *gin.Context) {
	r.createCatalogDDLNamespace(c, visitor.GenerateVisitor(c))
}

func (r *restHandler) createCatalogDDLNamespace(c *gin.Context, visitor hydra.Visitor) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY,
		interfaces.AccountInfo{ID: visitor.ID, Type: string(visitor.Type)})
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	catalogID := strings.TrimSpace(c.Param("id"))
	var req interfaces.CatalogDDLNamespaceCreateRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		replyCatalogDDLBindError(ctx, c, span, err)
		return
	}

	result, err := r.cds.CreateNamespace(ctx, catalogID, &req)
	if err != nil {
		httpErr := httpErrorOrInternal(ctx, err, verrors.VegaBackend_CatalogDDL_InternalError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	c.Set(operationAuditTargetIDKey, catalogID)
	c.Set("operation_audit_target_names", []string{result.Namespace})
	oteltrace.AddHttpAttrs4Ok(span, http.StatusOK)
	rest.ReplyOK(c, http.StatusOK, result)
}

// ========== Drop Namespace ==========

// DropCatalogDDLNamespaceByEx handles POST /api/vega-backend/v1/catalogs/:id/ddl/namespaces/drop (External)
func (r *restHandler) DropCatalogDDLNamespaceByEx(c *gin.Context) {
	visitor, err := r.verifyOAuth(rest.GetLanguageCtx(c), c)
	if err != nil {
		return
	}
	r.dropCatalogDDLNamespace(c, visitor)
}

// DropCatalogDDLNamespaceByIn handles POST /api/vega-backend/in/v1/catalogs/:id/ddl/namespaces/drop (Internal)
func (r *restHandler) DropCatalogDDLNamespaceByIn(c *gin.Context) {
	r.dropCatalogDDLNamespace(c, visitor.GenerateVisitor(c))
}

func (r *restHandler) dropCatalogDDLNamespace(c *gin.Context, visitor hydra.Visitor) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY,
		interfaces.AccountInfo{ID: visitor.ID, Type: string(visitor.Type)})
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	catalogID := strings.TrimSpace(c.Param("id"))
	var req interfaces.CatalogDDLNamespaceDropRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		replyCatalogDDLBindError(ctx, c, span, err)
		return
	}

	result, err := r.cds.DropNamespace(ctx, catalogID, &req)
	if err != nil {
		httpErr := httpErrorOrInternal(ctx, err, verrors.VegaBackend_CatalogDDL_InternalError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	c.Set(operationAuditTargetIDKey, catalogID)
	c.Set("operation_audit_target_names", []string{result.Namespace})
	oteltrace.AddHttpAttrs4Ok(span, http.StatusOK)
	rest.ReplyOK(c, http.StatusOK, result)
}

// ========== Create Table ==========

// CreateCatalogDDLTableByEx handles POST /api/vega-backend/v1/catalogs/:id/ddl/tables (External)
func (r *restHandler) CreateCatalogDDLTableByEx(c *gin.Context) {
	visitor, err := r.verifyOAuth(rest.GetLanguageCtx(c), c)
	if err != nil {
		return
	}
	r.createCatalogDDLTable(c, visitor)
}

// CreateCatalogDDLTableByIn handles POST /api/vega-backend/in/v1/catalogs/:id/ddl/tables (Internal)
func (r *restHandler) CreateCatalogDDLTableByIn(c *gin.Context) {
	r.createCatalogDDLTable(c, visitor.GenerateVisitor(c))
}

func (r *restHandler) createCatalogDDLTable(c *gin.Context, visitor hydra.Visitor) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY,
		interfaces.AccountInfo{ID: visitor.ID, Type: string(visitor.Type)})
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	catalogID := strings.TrimSpace(c.Param("id"))
	var req interfaces.CatalogDDLTableCreateRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		replyCatalogDDLBindError(ctx, c, span, err)
		return
	}

	result, err := r.cds.CreateTable(ctx, catalogID, &req)
	if err != nil {
		httpErr := httpErrorOrInternal(ctx, err, verrors.VegaBackend_CatalogDDL_InternalError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	c.Set(operationAuditTargetIDKey, catalogID)
	c.Set("operation_audit_target_names", []string{result.Namespace + "." + result.Table})
	oteltrace.AddHttpAttrs4Ok(span, http.StatusOK)
	rest.ReplyOK(c, http.StatusOK, result)
}

// ========== Drop Table ==========

// DropCatalogDDLTableByEx handles POST /api/vega-backend/v1/catalogs/:id/ddl/tables/drop (External)
func (r *restHandler) DropCatalogDDLTableByEx(c *gin.Context) {
	visitor, err := r.verifyOAuth(rest.GetLanguageCtx(c), c)
	if err != nil {
		return
	}
	r.dropCatalogDDLTable(c, visitor)
}

// DropCatalogDDLTableByIn handles POST /api/vega-backend/in/v1/catalogs/:id/ddl/tables/drop (Internal)
func (r *restHandler) DropCatalogDDLTableByIn(c *gin.Context) {
	r.dropCatalogDDLTable(c, visitor.GenerateVisitor(c))
}

func (r *restHandler) dropCatalogDDLTable(c *gin.Context, visitor hydra.Visitor) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY,
		interfaces.AccountInfo{ID: visitor.ID, Type: string(visitor.Type)})
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	catalogID := strings.TrimSpace(c.Param("id"))
	var req interfaces.CatalogDDLTableDropRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		replyCatalogDDLBindError(ctx, c, span, err)
		return
	}

	result, err := r.cds.DropTable(ctx, catalogID, &req)
	if err != nil {
		httpErr := httpErrorOrInternal(ctx, err, verrors.VegaBackend_CatalogDDL_InternalError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	c.Set(operationAuditTargetIDKey, catalogID)
	c.Set("operation_audit_target_names", []string{result.Namespace + "." + result.Table})
	oteltrace.AddHttpAttrs4Ok(span, http.StatusOK)
	rest.ReplyOK(c, http.StatusOK, result)
}

// ========== Add Column ==========

// AddCatalogDDLColumnByEx handles POST /api/vega-backend/v1/catalogs/:id/ddl/tables/columns (External)
func (r *restHandler) AddCatalogDDLColumnByEx(c *gin.Context) {
	visitor, err := r.verifyOAuth(rest.GetLanguageCtx(c), c)
	if err != nil {
		return
	}
	r.addCatalogDDLColumn(c, visitor)
}

// AddCatalogDDLColumnByIn handles POST /api/vega-backend/in/v1/catalogs/:id/ddl/tables/columns (Internal)
func (r *restHandler) AddCatalogDDLColumnByIn(c *gin.Context) {
	r.addCatalogDDLColumn(c, visitor.GenerateVisitor(c))
}

func (r *restHandler) addCatalogDDLColumn(c *gin.Context, visitor hydra.Visitor) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY,
		interfaces.AccountInfo{ID: visitor.ID, Type: string(visitor.Type)})
	oteltrace.AddHttpAttrs4API(span, oteltrace.GetAttrsByGinCtx(c))

	catalogID := strings.TrimSpace(c.Param("id"))
	var req interfaces.CatalogDDLColumnAddRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		replyCatalogDDLBindError(ctx, c, span, err)
		return
	}

	result, err := r.cds.AddColumn(ctx, catalogID, &req)
	if err != nil {
		httpErr := httpErrorOrInternal(ctx, err, verrors.VegaBackend_CatalogDDL_InternalError)
		oteltrace.AddHttpAttrs4HttpError(span, httpErr)
		rest.ReplyError(c, httpErr)
		return
	}

	c.Set(operationAuditTargetIDKey, catalogID)
	c.Set("operation_audit_target_names",
		[]string{result.Namespace + "." + result.Table + "." + result.Column})
	oteltrace.AddHttpAttrs4Ok(span, http.StatusOK)
	rest.ReplyOK(c, http.StatusOK, result)
}

// replyCatalogDDLBindError reports a malformed request body without leaking
// whether the catalog exists.
func replyCatalogDDLBindError(ctx context.Context, c *gin.Context, span trace.Span, err error) {
	httpErr := rest.NewHTTPError(ctx, http.StatusBadRequest, verrors.VegaBackend_InvalidParameter_RequestBody).
		WithErrorDetails(err.Error())
	oteltrace.AddHttpAttrs4HttpError(span, httpErr)
	rest.ReplyError(c, httpErr)
}
