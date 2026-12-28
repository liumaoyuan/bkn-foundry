// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package driveradapters

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	ms "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/managed_storage"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/permission"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
)

func (r *restHandler) registerManaged(api *gin.RouterGroup) {
	g := api.Group("/managed-storage")
	g.GET("/default", r.storageSettings)
	g.GET("/inventory", r.storageSettings)
	g.GET("/requests/:request", r.storageSettings)
	g.PUT("/default", r.verifyJsonContentType(), r.storageSettings)
	g.GET("/networks/:kn_id", r.storageSettings)
	g.POST("/networks/:kn_id/retry", r.storageSettings)
	g.POST("/networks", r.verifyJsonContentType(), r.CreateKNByEx)
	g.POST("/archives", r.UploadBKN)
	g.POST("/networks/:kn_id/object-types", r.verifyJsonContentType(), r.CreateObjectTypesByEx)
	g.POST("/networks/:kn_id/relation-types", r.verifyJsonContentType(), r.CreateRelationTypesByEx)
	g.GET("/networks/:kn_id/storage/:kind/:model", r.modelStorage)
	g.POST("/networks/:kn_id/storage/:kind/:model", r.modelStorage)
}

func managedRoute(c *gin.Context) bool { return strings.Contains(c.FullPath(), "/managed-storage/") }
func managedContext(ctx context.Context, c *gin.Context) context.Context {
	return ms.WithRequest(ctx, ms.NewRequest(c.Query("request_id")))
}

func (r *restHandler) storageSettings(c *gin.Context) {
	ctx := rest.GetLanguageCtx(c)
	v, err := r.verifyOAuth(ctx, c)
	if err != nil {
		return
	}
	a := i.AccountInfo{ID: v.ID, Type: string(v.Type)}
	ctx = context.WithValue(ctx, i.ACCOUNT_INFO_KEY, a)
	fail := func(e error) {
		if h, ok := e.(*rest.HTTPError); ok {
			rest.ReplyError(c, h)
			return
		}
		rest.ReplyError(c, ms.Problem(ctx, "storage_unavailable"))
	}
	if id := c.Param("request"); id != "" {
		count, e := ms.Created(ctx, id)
		if e != nil {
			fail(e)
			return
		}
		rest.ReplyOK(c, http.StatusOK, gin.H{"created": count})
		return
	}
	if strings.HasSuffix(c.FullPath(), "/inventory") {
		entries, e := ms.Inventory(ctx)
		if e != nil {
			fail(e)
			return
		}
		rest.ReplyOK(c, http.StatusOK, gin.H{"entries": entries})
		return
	}
	if kn := c.Param("kn_id"); kn != "" {
		op := i.OPERATION_TYPE_VIEW_DETAIL
		if c.Request.Method == http.MethodPost {
			op = i.OPERATION_TYPE_MODIFY
		}
		if e := permission.NewPermissionService(r.appSetting).CheckPermission(ctx, i.PermissionResource{Type: i.RESOURCE_TYPE_KN, ID: kn}, []string{op}); e != nil {
			fail(e)
			return
		}
		target, e := ms.Network(ctx, kn, c.DefaultQuery("branch", i.MAIN_BRANCH))
		if e != nil {
			fail(e)
			return
		}
		if c.Request.Method == http.MethodPost && target.Generation != "" {
			if e = ms.Retry(ctx, target); e != nil {
				fail(e)
				return
			}
		}
		progress, e := ms.Status(ctx, target)
		if e != nil {
			fail(e)
			return
		}
		rest.ReplyOK(c, http.StatusOK, progress)
		return
	}
	if c.Request.Method == http.MethodPut {
		var target ms.Target
		if c.ShouldBindJSON(&target) != nil {
			fail(ms.Problem(ctx, "invalid_target"))
			return
		}
		if e := ms.Configure(ctx, target); e != nil {
			fail(e)
			return
		}
	}
	t, e := ms.Default(ctx)
	if e != nil {
		fail(e)
		return
	}
	result := gin.H{"configured": t.Catalog != "", "editable": ms.Admin(a)}
	if ms.Admin(a) {
		result["catalog_id"], result["schema"] = t.Catalog, t.Schema
	}
	rest.ReplyOK(c, http.StatusOK, result)
}

// Preserve explicit bindings and the original API for non-managed networks.
// A fixed action and a normal external create use the same provisioning path.
func autoProvision(ctx context.Context, kn, branch, mode string, objects []*i.ObjectType, relations []*i.RelationType) (bool, error) {
	if mode != i.ImportMode_Normal {
		return false, nil
	}
	create, bound := false, false
	for _, o := range objects {
		if o.DataSource != nil && o.DataSource.ID != "" {
			bound = true
		} else {
			create = true
		}
	}
	for _, r := range relations {
		if r.Type == i.RELATION_TYPE_DIRECT {
			empty := r.MappingRules == nil
			switch mappings := r.MappingRules.(type) {
			case []any:
				empty = len(mappings) == 0
			case []i.Mapping:
				empty = len(mappings) == 0
			}
			create = create || empty || r.ReferenceSide != ""
		}
		if r.Type != i.RELATION_TYPE_INDIRECT {
			continue
		}
		var mapping i.InDirectMapping
		raw, err := json.Marshal(r.MappingRules)
		if err != nil || json.Unmarshal(raw, &mapping) != nil {
			return false, ms.Problem(ctx, "invalid_mapping")
		}
		if mapping.BackingDataSource != nil && mapping.BackingDataSource.ID != "" {
			bound = true
		} else {
			create = true
		}
	}
	if !create {
		return false, nil
	}
	target, err := ms.Network(ctx, kn, branch)
	if err != nil || target.Generation == "" {
		return false, err
	}
	if bound {
		return false, ms.Problem(ctx, "mixed_bindings")
	}
	return true, nil
}

func (r *restHandler) prepareManagedChild(ctx context.Context, kn, branch string, objects []*i.ObjectType, relations []*i.RelationType) error {
	ps := permission.NewPermissionService(r.appSetting)
	if err := ps.CheckPermission(ctx, i.PermissionResource{Type: i.RESOURCE_TYPE_KN, ID: kn}, []string{i.OPERATION_TYPE_MODIFY}); err != nil {
		return err
	}
	t, err := ms.Network(ctx, kn, branch)
	if err != nil {
		return err
	}
	if t.Generation == "" {
		return ms.Problem(ctx, "not_managed")
	}
	var existing []*i.ObjectType
	endpoints := map[string]*i.ObjectType{}
	for _, o := range objects {
		if o.OTID == "" {
			o.OTID = ms.ModelID(ctx, "ot", o.OTName)
		}
		if _, found, e := r.ots.CheckObjectTypeExistByID(ctx, kn, branch, o.OTID); e != nil || found {
			return ms.Problem(ctx, "model_conflict")
		}
		if _, found, e := r.ots.CheckObjectTypeExistByName(ctx, kn, branch, o.OTName); e != nil || found {
			return ms.Problem(ctx, "model_conflict")
		}
	}
	for _, rel := range relations {
		if rel.RTID == "" {
			rel.RTID = ms.ModelID(ctx, "rt", rel.RTName)
		}
		if _, found, e := r.rts.CheckRelationTypeExistByID(ctx, kn, branch, rel.RTID); e != nil || found {
			return ms.Problem(ctx, "model_conflict")
		}
		if rel.Type != i.RELATION_TYPE_INDIRECT && rel.Type != i.RELATION_TYPE_DIRECT {
			continue
		}
		for _, id := range []string{rel.SourceObjectTypeID, rel.TargetObjectTypeID} {
			if id == "" {
				return ms.Problem(ctx, "missing_endpoint")
			}
			if endpoints[id] != nil {
				continue
			}
			if e := ps.CheckPermission(ctx, i.KNChildPermissionResource(i.RESOURCE_TYPE_OBJECT_TYPE, kn, id), []string{i.OPERATION_TYPE_VIEW_DETAIL}); e != nil {
				return e
			}
			o, e := r.ots.GetObjectTypeByID(ctx, nil, kn, branch, id)
			if e != nil || o == nil {
				return ms.Problem(ctx, "missing_endpoint")
			}
			existing = append(existing, o)
			endpoints[id] = o
		}
		if rel.Type == i.RELATION_TYPE_DIRECT {
			mappings, _ := rel.MappingRules.([]i.Mapping)
			if len(mappings) == 0 {
				err := r.prepareDirectReference(ctx, rel, endpoints[rel.SourceObjectTypeID], endpoints[rel.TargetObjectTypeID])
				if err != nil {
					return err
				}
			}
			rel.ReferenceSide = ""
		}
	}
	return ms.Provision(ctx, kn, branch, t, objects, existing, relations)
}
