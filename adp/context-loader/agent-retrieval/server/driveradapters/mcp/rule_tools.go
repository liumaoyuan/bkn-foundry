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

// Rule tools. A rule is an ordered set of conditions on one object type, each
// branch answering with an enum conclusion. The three tools are the read and
// dry-run surface: list_rules to find a rule, get_rule to read its branches,
// run_rule to see what it concludes for the instances the caller names. None of
// them writes anything.

// handleListRules handles list_rules tool calls.
func handleListRules(bkn interfaces.BknBackendAccess) func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		format, err := GetResponseFormatFromRequest(req)
		if err != nil {
			return inputValidationToolError(ctx, err.Error()), nil
		}

		listReq := &interfaces.ListRulesReq{}
		if err := bindArguments(req, listReq); err != nil {
			return inputValidationToolError(ctx, err.Error()), nil
		}
		if listReq.KnID == "" {
			listReq.KnID = getKnIDFromHeader(req)
		}
		if listReq.KnID == "" {
			return inputValidationToolError(ctx, "kn_id is required"), nil
		}
		if listReq.Limit <= 0 {
			listReq.Limit = 20
		}
		if listReq.Limit > 1000 {
			listReq.Limit = 1000
		}
		if listReq.Offset < 0 {
			listReq.Offset = 0
		}
		if listReq.Sort == "" {
			listReq.Sort = "update_time"
		}
		if listReq.Direction == "" {
			listReq.Direction = "desc"
		}

		resp, err := bkn.ListRules(ctx, listReq)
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

// handleGetRule handles get_rule tool calls.
func handleGetRule(bkn interfaces.BknBackendAccess) func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		format, err := GetResponseFormatFromRequest(req)
		if err != nil {
			return inputValidationToolError(ctx, err.Error()), nil
		}

		getReq := &interfaces.GetRuleReq{}
		if err := bindArguments(req, getReq); err != nil {
			return inputValidationToolError(ctx, err.Error()), nil
		}
		if getReq.KnID == "" {
			getReq.KnID = getKnIDFromHeader(req)
		}
		if getReq.KnID == "" || getReq.RuleID == "" {
			return inputValidationToolError(ctx, "kn_id and rule_id are required"), nil
		}

		resp, err := bkn.GetRuleDetail(ctx, getReq)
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

// handleRunRule handles run_rule tool calls.
//
// Precise binding is required here: instance_identities carry the caller's own
// values, and a large integer that arrives as a float no longer names the
// instance it was meant to select.
func handleRunRule(bkn interfaces.BknBackendAccess) func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		format, err := GetResponseFormatFromRequest(req)
		if err != nil {
			return inputValidationToolError(ctx, err.Error()), nil
		}

		runReq := &interfaces.RunRuleReq{}
		if err := bindPreciseArguments(req, runReq); err != nil {
			return inputValidationToolError(ctx, err.Error()), nil
		}
		if runReq.KnID == "" {
			runReq.KnID = getKnIDFromHeader(req)
		}
		if runReq.KnID == "" || runReq.RuleID == "" {
			return inputValidationToolError(ctx, "kn_id and rule_id are required"), nil
		}
		if len(runReq.InstanceIdentities) == 0 {
			return inputValidationToolError(ctx, "instance_identities is required"), nil
		}

		resp, err := bkn.RunRule(ctx, runReq)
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
