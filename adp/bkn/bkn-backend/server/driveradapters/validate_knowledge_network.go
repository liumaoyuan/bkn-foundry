// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package driveradapters

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"

	libCommon "github.com/openbkn-ai/bkn-foundry/comm-go/common"
	"github.com/openbkn-ai/bkn-foundry/comm-go/i18n"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
)

func knowledgeNetworkInvalidDetail(ctx context.Context, name string, templateData map[string]any) string {
	return i18n.Translate(rest.GetLanguageByCtx(ctx), "BknBackend.KnowledgeNetwork.InvalidParameter.Detail."+name, templateData)
}

// validateKnowledgeNetwork validates required knowledge network fields.
func ValidateKN(ctx context.Context, kn *interfaces.KN) error {
	// Validate the ID.
	err := validateID(ctx, kn.KNID)
	if err != nil {
		return err
	}

	// Trim and validate the model name.
	kn.KNName = strings.TrimSpace(kn.KNName)
	err = validateObjectName(ctx, kn.KNName, interfaces.MODULE_TYPE_KN)
	if err != nil {
		return err
	}

	// Validate tags when provided.
	err = ValidateTags(ctx, kn.Tags)
	if err != nil {
		return err
	}

	// Trim tags and remove duplicates.
	kn.Tags = libCommon.TagSliceTransform(kn.Tags)

	// Validate that the branch is not empty.
	if kn.Branch == "" {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_KnowledgeNetwork_NullParameter_Branch).
			WithErrorDetails(knowledgeNetworkInvalidDetail(ctx, "BranchRequired", nil))
	}

	return validateNetworkAutomation(ctx, kn)
}

func validateNetworkAutomation(ctx context.Context, kn *interfaces.KN) error {
	invalidFunction := func(detail string) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_CapabilityBinding_FunctionImportInvalid).
			WithErrorDetails(detail)
	}
	for _, def := range kn.Rules {
		if def == nil {
			return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_KnowledgeNetwork_InvalidParameter).
				WithErrorDetails("empty rule definition")
		}
		def.Branch = kn.Branch
	}
	if err := ValidateRules(ctx, kn.KNID, kn.Rules); err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, archive := range kn.Functions {
		var box struct {
			BoxID        string `json:"box_id"`
			MetadataType string `json:"metadata_type"`
			Tools        []struct {
				ToolID string `json:"tool_id"`
				Code   string `json:"code"`
			} `json:"tools"`
		}
		if json.Unmarshal(archive.Definition, &box) != nil || box.BoxID == "" || box.BoxID != archive.BoxID ||
			seen[box.BoxID] || box.MetadataType != interfaces.EXEC_BOX_METADATA_TYPE_FUNCTION || len(box.Tools) == 0 {
			return invalidFunction("invalid or duplicate function box")
		}
		seen[box.BoxID] = true
		ids := make(map[string]bool)
		for _, tool := range box.Tools {
			if tool.ToolID == "" || ids[tool.ToolID] || strings.TrimSpace(tool.Code) == "" {
				return invalidFunction("invalid or duplicate code function")
			}
			ids[tool.ToolID] = true
		}
		for _, toolID := range archive.MountedToolIDs {
			if !ids[toolID] {
				return invalidFunction("mounted function missing from its archive")
			}
			delete(ids, toolID)
		}
	}
	return nil
}

// validatePathQuery validates path query parameters.
func ValidateRelationTypePathsQuery(ctx context.Context, query *interfaces.RelationTypePathsBaseOnSource) error {
	// The source object type is required.
	if query.SourceObjecTypeId == "" {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_KnowledgeNetwork_NullParameter_SourceObjectTypeId)
	}

	// The direction is required.
	if query.Direction == "" {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_KnowledgeNetwork_NullParameter_Direction)
	}

	// Validate the direction.
	if !interfaces.DIRECTION_MAP[query.Direction] {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_KnowledgeNetwork_InvalidParameter_Direction).
			WithErrorDetails(knowledgeNetworkInvalidDetail(ctx, "DirectionUnsupported", map[string]any{"direction": query.Direction}))
	}

	// The path length must not exceed three.
	if query.PathLength > 3 || query.PathLength < 1 {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_KnowledgeNetwork_InvalidParameter_PathLength).
			WithErrorDetails(knowledgeNetworkInvalidDetail(ctx, "PathLengthInvalid", map[string]any{"pathLength": query.PathLength}))
	}

	return nil
}
