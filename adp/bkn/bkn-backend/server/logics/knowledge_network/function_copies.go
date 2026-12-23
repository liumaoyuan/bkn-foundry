// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package knowledge_network

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/capability_binding"
)

type functionKey struct{ box, tool string }

// The source key is only a lineage marker on a network-local mount. It never
// identifies the executable to call. A repeated overwrite replaces that mount.
func (key functionKey) marker() string {
	return "kn-import:" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(key.box+"\x00"+key.tool)).String()
}

func (kns *knowledgeNetworkService) prepareFunctionCopies(ctx context.Context, kn *interfaces.KN, overwrite bool) error {
	invalid := func() error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_CapabilityBinding_FunctionImportInvalid)
	}
	copies := make(map[functionKey]functionKey)
	mounted := make(map[functionKey]bool)
	markers := make(map[string]bool)
	for i := range kn.Functions {
		archive := &kn.Functions[i]
		decoder := json.NewDecoder(bytes.NewReader(archive.Definition))
		decoder.UseNumber()
		var box map[string]any
		if decoder.Decode(&box) != nil || box["box_id"] != archive.BoxID || box["metadata_type"] != "function" {
			return invalid()
		}
		tools, _ := box["tools"].([]any)
		if len(tools) == 0 {
			return invalid()
		}
		sourceBox := archive.BoxID
		archive.BoxID = uuid.NewString()
		archive.MountedToolIDs = nil
		box["box_id"] = archive.BoxID
		box["box_name"] = "kn_fn_import_" + strings.ReplaceAll(archive.BoxID, "-", "")
		box["box_desc"] = "managed-by=openbkn-kn;kn=" + kn.KNID
		box["source"] = "internal"
		for _, item := range tools {
			tool, _ := item.(map[string]any)
			id, _ := tool["tool_id"].(string)
			source := functionKey{sourceBox, id}
			if id == "" || copies[source].tool != "" {
				return invalid()
			}
			target := functionKey{archive.BoxID, uuid.NewString()}
			copies[source] = target
			tool["tool_id"] = target.tool
			// The execution factory assigns a fresh metadata version on create.
			// A disabled function must not block the other functions or become enabled on import.
			if box["status"] != interfaces.EXEC_BOX_STATUS_PUBLISHED || tool["status"] != interfaces.EXEC_TOOL_STATUS_ENABLED {
				name, _ := tool["name"].(string)
				kn.SkippedFunctionMounts = append(kn.SkippedFunctionMounts, &interfaces.CapabilitySkip{
					CapabilityType: interfaces.CAPABILITY_TYPE_FUNCTION, DeclaredBoxID: sourceBox,
					DeclaredID: id, Name: name, Reason: capability_binding.CapabilitySkipUnusable,
				})
				continue
			}
			mounted[source] = true
			archive.MountedToolIDs = append(archive.MountedToolIDs, target.tool)
			marker := source.marker()
			markers[marker] = true
			kn.FunctionMounts = append(kn.FunctionMounts, &interfaces.AttachCapabilityEntry{
				CapabilityType: interfaces.CAPABILITY_TYPE_FUNCTION, OwnerID: target.box,
				CapabilityID: target.tool, Comment: marker,
			})
		}
		data, err := json.Marshal(box)
		if err != nil {
			return invalid()
		}
		archive.Definition = data
	}
	remapFunctionReferences(kn, copies)
	if !overwrite || len(mounted) == 0 {
		return nil
	}
	current, err := kns.cba.ListBindings(ctx, interfaces.CapabilityBindingsQueryParams{
		KNID: kn.KNID, Branch: kn.Branch, CapabilityType: interfaces.CAPABILITY_TYPE_FUNCTION,
	})
	if err != nil {
		return rest.NewHTTPError(ctx, http.StatusInternalServerError, berrors.BknBackend_CapabilityBinding_InternalError_ListBindingsFailed)
	}
	for _, binding := range current {
		if binding == nil || binding.CapabilityType != interfaces.CAPABILITY_TYPE_FUNCTION {
			continue
		}
		if mounted[functionKey{binding.OwnerID, binding.CapabilityID}] || markers[binding.Comment] {
			kn.ReplacedFunctionBindings = append(kn.ReplacedFunctionBindings, binding.ID)
		}
	}
	return nil
}

func remapFunctionReferences(kn *interfaces.KN, copies map[functionKey]functionKey) {
	remap := func(box, tool *string) {
		if target, ok := copies[functionKey{*box, *tool}]; ok {
			*box, *tool = target.box, target.tool
		}
	}
	visit := func(objects []*interfaces.ObjectType, actions []*interfaces.ActionType) {
		for _, obj := range objects {
			if obj == nil {
				continue
			}
			for _, prop := range obj.LogicProperties {
				if prop != nil && prop.DataSource != nil {
					src := prop.DataSource
					oldID := src.ToolID
					remap(&src.BoxID, &src.ToolID)
					if src.ID == oldID {
						src.ID = src.ToolID
					}
				}
			}
		}
		for _, action := range actions {
			if action != nil {
				remap(&action.ActionSource.BoxID, &action.ActionSource.ToolID)
			}
		}
	}
	visit(kn.ObjectTypes, kn.ActionTypes)
	for _, group := range kn.ConceptGroups {
		if group != nil {
			visit(group.ObjectTypes, group.ActionTypes)
		}
	}
	for _, def := range kn.Rules {
		if def == nil {
			continue
		}
		for _, branch := range def.Branches {
			for _, action := range branch.ActionList() {
				if action.Function != nil {
					ref := action.Function
					remap(&ref.BoxID, &ref.ToolID)
				}
			}
		}
	}
}
