// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package mcp

import (
	"context"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/openbkn-ai/bkn-foundry/adp/context-loader/agent-retrieval/server/interfaces"
)

// Instance write-back. The tool closes the loop the rule tools open: a rule
// test answers with a conclusion, and that conclusion can be written into a
// property of the instance it was computed for. It is the only tool on this
// surface that changes stored data, so its schema and annotations say so.

// handleUpdateInstanceProperty handles update_instance_property tool calls.
//
// Precise binding is required: primary_key_values and property_values carry
// the caller's own values, and a large integer that arrives as a float no
// longer names the instance or stores the value it was meant to.
func handleUpdateInstanceProperty(bkn interfaces.BknBackendAccess) func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		format, err := GetResponseFormatFromRequest(req)
		if err != nil {
			return inputValidationToolError(ctx, err.Error()), nil
		}

		updateReq := &interfaces.UpdateObjectInstancePropertyReq{}
		if err := bindPreciseArguments(req, updateReq); err != nil {
			return inputValidationToolError(ctx, err.Error()), nil
		}
		if updateReq.KnID == "" {
			updateReq.KnID = getKnIDFromHeader(req)
		}
		if updateReq.KnID == "" || updateReq.OtID == "" {
			return inputValidationToolError(ctx, "kn_id and ot_id are required"), nil
		}
		if len(updateReq.PrimaryKeyValues) == 0 {
			return inputValidationToolError(ctx, "primary_key_values must name the instance to update"), nil
		}
		if len(updateReq.PropertyValues) == 0 {
			return inputValidationToolError(ctx, "property_values must contain at least one property"), nil
		}

		resp, err := bkn.UpdateObjectInstanceProperty(ctx, updateReq)
		if err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		result, err := BuildMCPToolResult(resp, format)
		if err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		return result, nil
	}
}
