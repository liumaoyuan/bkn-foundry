// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package driveradapters

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
	ms "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/managed_storage"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/object_type"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/permission"
)

type modelStorageResult struct {
	i.StorageCheck
	ResourceID   string   `json:"resource_id"`
	ResourceName string   `json:"resource_name"`
	Index        string   `json:"index_status"`
	Keys         []string `json:"primary_keys"`
	Managed      bool     `json:"managed"`
	Created      bool     `json:"created"`
	Queued       bool     `json:"queued"`
}

func (r *restHandler) modelStorage(c *gin.Context) {
	ctx := rest.GetLanguageCtx(c)
	v, err := r.verifyOAuth(ctx, c)
	if err != nil {
		return
	}
	ctx = context.WithValue(ctx, i.ACCOUNT_INFO_KEY, i.AccountInfo{ID: v.ID, Type: string(v.Type)})
	op := "inspect"
	if c.Request.Method == http.MethodPost {
		op = c.Query("operation")
		if op != "ensure" && op != "repair" && op != "rebuild" {
			rest.ReplyError(c, ms.Problem(ctx, "invalid_target"))
			return
		}
	}
	result, err := r.resolveModelStorage(ctx, c.Param("kn_id"), c.DefaultQuery("branch", i.MAIN_BRANCH), c.Param("kind"), c.Param("model"), op)
	if err != nil {
		if e, ok := err.(*rest.HTTPError); ok {
			rest.ReplyError(c, e)
		} else {
			rest.ReplyError(c, ms.Problem(ctx, "storage_unavailable"))
		}
		return
	}
	rest.ReplyOK(c, http.StatusOK, result)
}

func (r *restHandler) resolveModelStorage(ctx context.Context, kn, branch, kind, model, op string) (*modelStorageResult, error) {
	if err := permission.ValidateKNChildAuthorizationIDs(ctx, kn, []string{model}); err != nil {
		return nil, err
	}
	resourceType, owner := i.RESOURCE_TYPE_OBJECT_TYPE, model
	if kind == "relation" {
		resourceType, owner = i.RESOURCE_TYPE_RELATION_TYPE, "relation:"+model
	} else if kind != "object" {
		return nil, ms.Problem(ctx, "invalid_target")
	}
	ps := permission.NewPermissionService(r.appSetting)
	child := i.KNChildPermissionResource(resourceType, kn, model)
	if err := ps.CheckPermission(ctx, child, []string{i.OPERATION_TYPE_VIEW_DETAIL}); err != nil {
		return nil, err
	}
	checkModify := func() error {
		if err := ps.CheckPermission(ctx, child, []string{i.OPERATION_TYPE_MODIFY}); err != nil {
			return err
		}
		return ps.CheckPermission(ctx, i.PermissionResource{Type: i.RESOURCE_TYPE_KN, ID: kn}, []string{i.OPERATION_TYPE_MODIFY})
	}
	if op == "repair" || op == "rebuild" {
		if err := checkModify(); err != nil {
			return nil, err
		}
	}
	out := &modelStorageResult{}
	var obj *i.ObjectType
	var source *i.ResourceInfo
	if kind == "object" {
		var err error
		obj, err = r.ots.GetObjectTypeByID(ctx, nil, kn, branch, model)
		if err != nil {
			return nil, err
		}
		source, out.Keys = obj.DataSource, obj.PrimaryKeys
	} else {
		relations, err := r.rts.GetRelationTypesByIDs(ctx, kn, branch, []string{model})
		if err != nil {
			return nil, err
		}
		if len(relations) != 1 || relations[0].Type != i.RELATION_TYPE_INDIRECT {
			return nil, ms.Problem(ctx, "invalid_target")
		}
		mapping, ok := relations[0].MappingRules.(*i.InDirectMapping)
		if !ok || mapping == nil {
			return nil, ms.Problem(ctx, "invalid_mapping")
		}
		source = mapping.BackingDataSource
	}
	if source != nil && source.Type != "" && source.Type != i.DATA_SOURCE_TYPE_RESOURCE {
		return nil, ms.Problem(ctx, "protected_binding")
	}
	var bind bool
	if source == nil || source.ID == "" {
		if obj == nil || (op != "ensure" && op != "repair") {
			out.State = "unbound"
			return out, nil
		}
		if err := checkModify(); err != nil {
			return nil, err
		}
		target, err := ms.ImportTarget(ctx, kn, branch)
		if err != nil {
			return nil, err
		}
		id, err := ms.JournalResource(ctx, target.Generation, kind, model)
		if err != nil {
			return nil, err
		}
		if id == "" {
			// Stable across retries of the same model version, independent of file name.
			request := uuid.NewSHA1(uuid.NameSpaceOID, []byte(target.Generation+"\x00"+model+"\x00"+fmt.Sprint(obj.CreateTime))).String()
			ctx = ms.WithRequest(ctx, request)
			if err := ms.Provision(ctx, kn, branch, target, []*i.ObjectType{obj}, nil, nil); err != nil {
				return nil, err
			}
			out.Created = true
			out.Keys = obj.PrimaryKeys
		} else {
			obj.DataSource = &i.ResourceInfo{Type: i.DATA_SOURCE_TYPE_RESOURCE, ID: id}
			for _, p := range obj.DataProperties {
				if p != nil {
					p.MappedField = &i.Field{Name: p.Name, DisplayName: p.DisplayName, Type: p.Type}
				}
			}
		}
		source, bind = obj.DataSource, true
	}
	out.ResourceID = source.ID
	res, err := logics.VBA.GetResourceByID(ctx, source.ID)
	if err != nil {
		return nil, err
	}
	if res == nil || res.ID != source.ID {
		out.State = "missing_resource"
		return out, nil
	}
	out.ResourceName, out.Index = res.Name, res.LocalIndexStatus
	out.Managed = res.SourceMetadata["bkn_owner_kn_id"] == kn && res.SourceMetadata["bkn_owner_object_type_id"] == owner
	if bind && !out.Managed {
		return nil, ms.Problem(ctx, "protected_binding")
	}
	if res.Category == "dataset" && !bind && kind == "object" {
		out.State, out.Columns = "dataset", len(res.SchemaDefinition)
		if _, err := object_type.InstanceCapabilityForResource(ctx, obj, res); err != nil {
			out.State = "schema_conflict"
		}
		return out, nil
	}
	if res.Category != "table" {
		out.State = "not_writable"
		return out, nil
	}
	if out.Managed && op == "inspect" {
		state, err := ms.IndexState(ctx, kn, branch, kind, model, source.ID)
		if err != nil {
			return nil, err
		}
		switch state {
		case "pending", "building", "leased":
			out.Index, out.Queued = "building", true
		case "failed":
			out.Index = "failed"
		}
	}
	if kind == "relation" && res.IndexConfig != nil {
		out.Keys = res.IndexConfig.PrimaryKeyFields
	}
	check, err := ms.Inspect(ctx, kn, owner, source.ID, false)
	if err != nil {
		return nil, err
	}
	out.StorageCheck = *check
	var metadata []i.ObjectFieldChange
	if out.Managed && obj != nil && (check.State == "ready" || check.State == "missing_fields") {
		metadata = missingImportFields(kn, obj, res)
		for _, field := range metadata {
			out.Missing = append(out.Missing, field.Name)
			out.State = "missing_fields"
		}
	}
	if obj != nil && (out.State == "ready" || out.State == "external" || out.State == "missing_fields") {
		// Check the prospective schema before allowing repair or a replace import.
		proposed := *res
		proposed.SchemaDefinition = slices.Clone(res.SchemaDefinition)
		for _, field := range metadata {
			proposed.SchemaDefinition = append(proposed.SchemaDefinition, &i.Property{Name: field.Name, Type: field.Type})
		}
		if _, err := object_type.InstanceCapabilityForResource(ctx, obj, &proposed); err != nil {
			out.State = "schema_conflict"
			return out, nil
		}
	}
	if out.Managed && obj != nil && (op == "repair" || op == "ensure") && out.State == "missing_fields" {
		if err := checkModify(); err != nil {
			return nil, err
		}
		sharing, ok := r.ots.(interface {
			ResourceShared(context.Context, *i.ObjectType) (bool, error)
		})
		if !ok {
			return nil, ms.Problem(ctx, "protected_binding")
		}
		if shared, e := sharing.ResourceShared(ctx, obj); e != nil || shared {
			return nil, ms.Problem(ctx, "protected_binding")
		}
		if len(metadata) > 0 {
			syncer, ok := logics.VBA.(i.ObjectResourceSyncer)
			if !ok || res.UpdateTime <= 0 {
				return nil, ms.Problem(ctx, "storage_unavailable")
			}
			code, syncErr := syncer.SyncObjectResource(ctx, source.ID, &i.ObjectResourceChange{
				Network: kn, Object: model, Version: res.UpdateTime, Fields: metadata,
			})
			if syncErr != nil || code != http.StatusOK {
				return nil, ms.Problem(ctx, "protected_binding")
			}
		}
		check, err = ms.Inspect(ctx, kn, owner, source.ID, true)
		if err != nil {
			return nil, err
		}
		out.StorageCheck = *check
		out.Repaired = out.Repaired || len(metadata) > 0
	}
	if out.State != "ready" {
		return out, nil
	}
	if bind {
		source.Name = res.Name
		ctx = ms.WithBinding(ctx, obj.UpdateTime, out.Created)
		if err := r.updateObjectType(ctx, obj, true); err != nil {
			return nil, err
		}
		out.Repaired = out.Repaired || !out.Created
		out.Queued = out.Created
	}
	if !out.Created && out.Managed && op != "inspect" && (op != "ensure" || out.Repaired || slices.Contains([]string{"stale", "unavailable"}, out.Index)) {
		if op == "ensure" && checkModify() != nil {
			return out, nil
		}
		out.Queued, err = ms.RefreshIndex(ctx, kn, branch, kind, model, source.ID, op == "rebuild" || out.Repaired || out.Index != "available")
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Older file imports sometimes omitted an unmapped synthetic id. Only repair
// same-name columns on an exclusively owned resource, never custom mappings.
func missingImportFields(kn string, o *i.ObjectType, res *i.VegaResource) []i.ObjectFieldChange {
	prefix := strings.ToLower(kn + "_" + o.OTID + "_import_")
	if !strings.HasPrefix(strings.ToLower(res.Name), prefix) {
		return nil
	}
	present := map[string]bool{}
	for _, p := range res.SchemaDefinition {
		if p != nil {
			present[p.Name], present[p.OriginalName] = true, true
		}
	}
	var additions []i.ObjectFieldChange
	for _, p := range o.DataProperties {
		if p == nil || present[p.Name] || slices.Contains(o.PrimaryKeys, p.Name) ||
			(p.MappedField != nil && p.MappedField.Name != "" && p.MappedField.Name != p.Name) {
			continue
		}
		additions = append(additions, i.ObjectFieldChange{Name: p.Name, Type: p.Type,
			DisplayName: &p.DisplayName, Description: &p.Comment, Add: true})
	}
	return additions
}
