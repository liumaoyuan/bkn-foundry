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
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/visitor"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/object_type"
	"github.com/openbkn-ai/bkn-foundry/comm-go/hydra"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
)

func (r *restHandler) registerInstanceRoutes(group *gin.RouterGroup, internal bool) {
	// Gin requires the same wildcard name as the existing GET/DELETE object type routes.
	const path = "/knowledge-networks/:kn_id/object-types/:ot_id/instances"
	const plural = "/knowledge-networks/:kn_id/object-types/:ot_ids/instances"
	wrap := func(handle func(*gin.Context, hydra.Visitor)) gin.HandlerFunc {
		return func(c *gin.Context) {
			if id := c.Param("ot_ids"); id != "" {
				c.Params = append(c.Params, gin.Param{Key: "ot_id", Value: id})
			}
			if internal {
				handle(c, visitor.GenerateVisitor(c))
				return
			}
			actor, err := r.verifyOAuth(rest.GetLanguageCtx(c), c)
			if err == nil {
				handle(c, actor)
			}
		}
	}
	links := "/knowledge-networks/:kn_id/relation-instances/:relation_id"
	for _, action := range []string{"query", "link", "unlink"} {
		group.POST(links+"/"+action, r.verifyJsonContentType(), wrap(func(c *gin.Context, actor hydra.Visitor) {
			r.relationLinks(c, actor, action)
		}))
	}
	group.POST(path, r.verifyJsonContentType(), wrap(r.CreateObjectInstance))
	group.PATCH(path, r.verifyJsonContentType(), wrap(r.UpdateObjectInstanceProperties))
	deletePath := plural
	if internal {
		deletePath = path
	}
	group.DELETE(deletePath, r.verifyJsonContentType(), wrap(r.DeleteObjectInstance))
	group.GET(plural+"/schema", wrap(r.instanceEditorSchema))
	for _, action := range []string{"create", "update", "delete", "upsert"} {
		group.POST(path+"/batch-"+action, r.verifyJsonContentType(), wrap(func(c *gin.Context, actor hydra.Visitor) {
			r.instanceBatch(c, actor, action)
		}))
	}
}

func (r *restHandler) relationLinks(c *gin.Context, actor hydra.Visitor, action string) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, interfaces.AccountInfo{ID: actor.ID, Type: string(actor.Type)})
	knID, branch := c.Param("kn_id"), instanceBranch(c, "")
	if !checkKNExists(ctx, c, span, r.kns, knID, branch) {
		return
	}
	var req interfaces.RelationLinkRequest
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 64<<10)
	if !decodeObjectInstanceBody(ctx, c, &req) {
		rest.ReplyError(c, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_RelationType_InvalidParameter))
		return
	}
	items, err := r.rts.InstanceLinks(ctx, knID, branch, c.Param("relation_id"), action, req)
	if err != nil {
		rest.ReplyError(c, err)
		return
	}
	rest.ReplyOK(c, http.StatusOK, gin.H{"entries": items})
}

func (r *restHandler) instanceEditorSchema(c *gin.Context, actor hydra.Visitor) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, interfaces.AccountInfo{ID: actor.ID, Type: string(actor.Type)})
	knID, branch := c.Param("kn_id"), instanceBranch(c, "")
	if !checkKNExists(ctx, c, span, r.kns, knID, branch) {
		return
	}
	schema, err := r.ots.GetInstanceEditorSchema(ctx, knID, branch, c.Param("ot_id"))
	if err != nil {
		rest.ReplyError(c, instanceHTTPError(ctx, err))
		return
	}
	rest.ReplyOK(c, http.StatusOK, schema)
}

func instanceBranch(c *gin.Context, body string) string {
	if name := strings.TrimSpace(body); name != "" {
		return name
	}
	if name := strings.TrimSpace(c.Query("branch")); name != "" {
		return name
	}
	return interfaces.MAIN_BRANCH
}

func (r *restHandler) instanceBatch(c *gin.Context, actor hydra.Visitor, action string) {
	ctx, span := oteltrace.StartServerSpan(c)
	defer span.End()
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, interfaces.AccountInfo{ID: actor.ID, Type: string(actor.Type)})
	var req interfaces.InstanceBatchRequest
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 8<<20)
	if !decodeObjectInstanceBody(ctx, c, &req) || len(req.Items) == 0 || len(req.Items) > interfaces.InstanceBatchLimit {
		rest.ReplyError(c, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(commonValidationDetail(ctx, "RequestBindingFailed", nil)))
		return
	}
	knID, branch := c.Param("kn_id"), instanceBranch(c, req.Branch)
	if !checkKNExists(ctx, c, span, r.kns, knID, branch) {
		return
	}
	result := object_type.WriteInstanceBatch(ctx, r.ots, knID, branch, c.Param("ot_id"), action, req.Items)
	rest.ReplyOK(c, http.StatusOK, result)
}
