// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package knowledge_network

import (
	"context"
	"errors"
	"net/http"
	"sort"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

type archiveSelection map[string]map[string]bool

// A reference needs the code but does not grant a new explicit mount.
func selectNetworkFunctions(bindings []*interfaces.CapabilityBinding, rules []*interfaces.RuleDefinition) archiveSelection {
	selected := archiveSelection{}
	add := func(box, tool string, mounted bool) {
		if box == "" || tool == "" {
			return
		}
		if selected[box] == nil {
			selected[box] = map[string]bool{}
		}
		selected[box][tool] = selected[box][tool] || mounted
	}
	for _, binding := range bindings {
		if binding != nil && binding.CapabilityType == interfaces.CAPABILITY_TYPE_FUNCTION &&
			binding.MetadataType == interfaces.EXEC_BOX_METADATA_TYPE_FUNCTION {
			add(binding.OwnerID, binding.CapabilityID, binding.ID != "")
		}
	}
	for _, def := range rules {
		for _, branch := range def.Branches {
			if branch != nil && branch.Action != nil && branch.Action.Function != nil &&
				branch.Action.TargetType == interfaces.RULE_ACTION_TARGET_FUNCTION {
				ref := branch.Action.Function
				add(ref.BoxID, ref.ToolID, false)
			}
		}
	}
	return selected
}

func (kns *knowledgeNetworkService) exportNetworkAutomation(ctx context.Context, kn *interfaces.KN) error {
	defs, _, err := kns.rules.ListRules(ctx, interfaces.RuleDefinitionsQueryParams{
		KNID: kn.KNID, Branch: kn.Branch,
		PaginationQueryParameters: interfaces.PaginationQueryParameters{Limit: -1},
	})
	if err != nil {
		return err
	}
	sort.Slice(defs, func(i, j int) bool { return defs[i].RuleID < defs[j].RuleID })
	kn.Rules = defs
	list, err := kns.cbs.ListCapabilities(ctx, interfaces.CapabilityBindingsQueryParams{
		KNID: kn.KNID, Branch: kn.Branch, CapabilityType: interfaces.CAPABILITY_TYPE_FUNCTION,
	})
	if err != nil {
		return err
	}
	unavailable := func(detail string) error {
		return rest.NewHTTPError(ctx, http.StatusServiceUnavailable,
			berrors.BknBackend_CapabilityBinding_FunctionExportUnavailable).WithErrorDetails(detail)
	}
	if list == nil || !list.SourcesAvailable {
		return unavailable("function references unavailable")
	}
	if !list.MetadataAvailable {
		return unavailable("function metadata unavailable")
	}
	selected := selectNetworkFunctions(list.Entries, defs)
	ids := make([]string, 0, len(selected))
	for id := range selected {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, boxID := range ids {
		archive, ok := kns.aoa.(interfaces.FunctionArchiveAccess)
		if !ok {
			return unavailable("function export unavailable")
		}
		entry := interfaces.FunctionArchive{BoxID: boxID}
		var toolIDs []string
		for toolID, mounted := range selected[boxID] {
			toolIDs = append(toolIDs, toolID)
			if mounted {
				entry.MountedToolIDs = append(entry.MountedToolIDs, toolID)
			}
		}
		sort.Strings(toolIDs)
		sort.Strings(entry.MountedToolIDs)
		entry.Definition, err = archive.ExportFunctions(ctx, boxID, toolIDs)
		if err != nil {
			var dep *interfaces.DependencyError
			if errors.As(err, &dep) {
				switch {
				case dep.Kind == interfaces.DependencyForbidden:
					return rest.NewHTTPError(ctx, http.StatusForbidden, berrors.BknBackend_CapabilityBinding_FunctionExportDenied).
						WithDescription(map[string]any{"boxID": boxID}).WithErrorDetails(dep.Kind)
				case dep.Kind == interfaces.DependencyNotFound || dep.HTTPStatus == http.StatusConflict:
					return rest.NewHTTPError(ctx, http.StatusConflict, berrors.BknBackend_CapabilityBinding_FunctionExportMissing).
						WithDescription(map[string]any{"boxID": boxID}).WithErrorDetails(dep.Kind)
				}
				return unavailable(dep.Error())
			}
			return unavailable("function export failed")
		}
		if len(entry.Definition) > 0 {
			kn.Functions = append(kn.Functions, entry)
		}
	}
	return nil
}

func (kns *knowledgeNetworkService) restoreFunctions(ctx context.Context, boxes []interfaces.FunctionArchive) error {
	archive, ok := kns.aoa.(interfaces.FunctionArchiveAccess)
	if !ok {
		return rest.NewHTTPError(ctx, http.StatusServiceUnavailable, berrors.BknBackend_KnowledgeNetwork_InternalError)
	}
	if err := archive.ImportFunctions(ctx, boxes); err != nil {
		if errors.Is(err, interfaces.ErrFunctionArchiveConflict) {
			return rest.NewHTTPError(ctx, http.StatusConflict,
				berrors.BknBackend_KnowledgeNetwork_InvalidParameter).WithErrorDetails("function_archive_conflict")
		}
		var dep *interfaces.DependencyError
		if errors.As(err, &dep) {
			switch dep.Kind {
			case interfaces.DependencyForbidden:
				return rest.NewHTTPError(ctx, http.StatusForbidden, berrors.BknBackend_CapabilityBinding_FunctionImportDenied)
			case interfaces.DependencyInvalidBinding:
				return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_CapabilityBinding_FunctionImportInvalid)
			}
		}
		return rest.NewHTTPError(ctx, http.StatusServiceUnavailable,
			berrors.BknBackend_CapabilityBinding_FunctionImportUnavailable)
	}
	return nil
}
