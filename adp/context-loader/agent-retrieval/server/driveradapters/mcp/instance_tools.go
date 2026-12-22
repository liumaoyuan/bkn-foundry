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

// Instance write-back. The tools close the loop the rule tools open: a rule
// test answers with a conclusion, and that conclusion can be written into a
// property of the instance it was computed for. They are the only tools on this
// surface that change stored data, so their schemas and annotations say so.
//
// They are the write half of object-instance CRUD; query_object_instance is the
// read half, and it is not duplicated here.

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
		// Older backends return only the committed patch. Never imply finality.
		if resp != nil && resp.RuleFeedback == nil {
			resp.RuleFeedback = &interfaces.InstanceRuleFeedback{Status: "unknown"}
		}
		result, err := BuildMCPToolResult(resp, format)
		if err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		return result, nil
	}
}

// handleCreateObjectInstance handles create_object_instance tool calls.
//
// Precise binding is required for the same reason as the update: a primary key
// or property value sent as a float would store a different number than the
// caller named.
func handleCreateObjectInstance(bkn interfaces.BknBackendAccess) func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		format, err := GetResponseFormatFromRequest(req)
		if err != nil {
			return inputValidationToolError(ctx, err.Error()), nil
		}

		createReq := &interfaces.CreateObjectInstanceReq{}
		if err := bindPreciseArguments(req, createReq); err != nil {
			return inputValidationToolError(ctx, err.Error()), nil
		}
		if createReq.KnID == "" {
			createReq.KnID = getKnIDFromHeader(req)
		}
		if createReq.KnID == "" || createReq.OtID == "" {
			return inputValidationToolError(ctx, "kn_id and ot_id are required"), nil
		}
		if len(createReq.PropertyValues) == 0 {
			return inputValidationToolError(ctx, "property_values must contain at least one property"), nil
		}

		resp, err := bkn.CreateObjectInstance(ctx, createReq)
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

// handleDeleteObjectInstance handles delete_object_instance tool calls.
//
// Deletion is physical and removes exactly one row, so the request must name
// that row unambiguously: primary_key_values is required and is the only way to
// select it.
func handleDeleteObjectInstance(bkn interfaces.BknBackendAccess) func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		format, err := GetResponseFormatFromRequest(req)
		if err != nil {
			return inputValidationToolError(ctx, err.Error()), nil
		}

		deleteReq := &interfaces.DeleteObjectInstanceReq{}
		if err := bindPreciseArguments(req, deleteReq); err != nil {
			return inputValidationToolError(ctx, err.Error()), nil
		}
		if deleteReq.KnID == "" {
			deleteReq.KnID = getKnIDFromHeader(req)
		}
		if deleteReq.KnID == "" || deleteReq.OtID == "" {
			return inputValidationToolError(ctx, "kn_id and ot_id are required"), nil
		}
		if len(deleteReq.PrimaryKeyValues) == 0 {
			return inputValidationToolError(ctx, "primary_key_values must name the instance to delete"), nil
		}

		resp, err := bkn.DeleteObjectInstance(ctx, deleteReq)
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
