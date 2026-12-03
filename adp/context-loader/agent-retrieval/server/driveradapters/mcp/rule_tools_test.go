// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	mcpsdk "github.com/mark3labs/mcp-go/mcp"

	"github.com/openbkn-ai/bkn-foundry/adp/context-loader/agent-retrieval/server/interfaces"
)

// stubRuleBknBackend records the request each rule tool forwards downstream.
// The zero value is a backend that answers with an empty success.
type stubRuleBknBackend struct {
	interfaces.BknBackendAccess
	listReq  *interfaces.ListRulesReq
	getReq   *interfaces.GetRuleReq
	runReq   *interfaces.RunRuleReq
	listResp *interfaces.ListRulesResp
	getResp  *interfaces.RuleDefinition
	runResp  *interfaces.RuleRunResult
}

func (s *stubRuleBknBackend) ListRules(_ context.Context, req *interfaces.ListRulesReq) (*interfaces.ListRulesResp, error) {
	s.listReq = req
	if s.listResp != nil {
		return s.listResp, nil
	}
	return &interfaces.ListRulesResp{KnID: req.KnID}, nil
}

func (s *stubRuleBknBackend) GetRuleDetail(_ context.Context, req *interfaces.GetRuleReq) (*interfaces.RuleDefinition, error) {
	s.getReq = req
	if s.getResp != nil {
		return s.getResp, nil
	}
	return &interfaces.RuleDefinition{ID: req.RuleID}, nil
}

func (s *stubRuleBknBackend) RunRule(_ context.Context, req *interfaces.RunRuleReq) (*interfaces.RuleRunResult, error) {
	s.runReq = req
	if s.runResp != nil {
		return s.runResp, nil
	}
	return &interfaces.RuleRunResult{RuleID: req.RuleID}, nil
}

func ruleToolRequest(name string, args any) mcpsdk.CallToolRequest {
	req := mcpsdk.CallToolRequest{}
	req.Params.Name = name
	req.Params.Arguments = args
	return req
}

func TestListRulesAppliesPagingDefaults(t *testing.T) {
	backend := &stubRuleBknBackend{}
	result, err := handleListRules(backend)(context.Background(), ruleToolRequest(toolKeyListRules, map[string]any{"kn_id": "kn"}))
	if err != nil || result.IsError {
		t.Fatalf("list_rules failed: err=%v result=%v", err, result)
	}
	if backend.listReq == nil {
		t.Fatal("list_rules did not reach the backend")
	}
	if backend.listReq.Limit != 20 || backend.listReq.Offset != 0 ||
		backend.listReq.Sort != "update_time" || backend.listReq.Direction != "desc" {
		t.Fatalf("defaults = %+v, want limit 20 offset 0 sort update_time direction desc", backend.listReq)
	}
}

func TestListRulesClampsLimitAndRejectsMissingKnID(t *testing.T) {
	backend := &stubRuleBknBackend{}
	if _, err := handleListRules(backend)(context.Background(), ruleToolRequest(toolKeyListRules, map[string]any{
		"kn_id": "kn", "limit": 5000, "offset": -3,
	})); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if backend.listReq == nil || backend.listReq.Limit != 1000 || backend.listReq.Offset != 0 {
		t.Fatalf("limit/offset = %+v, want 1000/0", backend.listReq)
	}

	backend = &stubRuleBknBackend{}
	result, err := handleListRules(backend)(context.Background(), ruleToolRequest(toolKeyListRules, map[string]any{}))
	if err != nil || result == nil || !result.IsError {
		t.Fatalf("missing kn_id must be refused, got err=%v result=%v", err, result)
	}
	if backend.listReq != nil {
		t.Fatal("missing kn_id must not reach the backend")
	}
}

func TestRuleToolsAcceptKnIDFromHeaderOnly(t *testing.T) {
	backend := &stubRuleBknBackend{}
	req := ruleToolRequest(toolKeyListRules, map[string]any{})
	req.Header = http.Header{}
	req.Header.Set("X-Kn-ID", "kn_header")
	if _, err := handleListRules(backend)(context.Background(), req); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if backend.listReq == nil || backend.listReq.KnID != "kn_header" {
		t.Fatalf("kn_id = %+v, want the header fallback", backend.listReq)
	}
}

func TestGetRuleRequiresRuleID(t *testing.T) {
	backend := &stubRuleBknBackend{}
	result, err := handleGetRule(backend)(context.Background(), ruleToolRequest(toolKeyGetRule, map[string]any{"kn_id": "kn"}))
	if err != nil || result == nil || !result.IsError {
		t.Fatalf("missing rule_id must be refused, got err=%v result=%v", err, result)
	}
	if backend.getReq != nil {
		t.Fatal("missing rule_id must not reach the backend")
	}
}

func TestRunRuleRequiresInstanceIdentities(t *testing.T) {
	backend := &stubRuleBknBackend{}
	result, err := handleRunRule(backend)(context.Background(), ruleToolRequest(toolKeyRunRule, map[string]any{
		"kn_id":   "kn",
		"rule_id": "rule",
	}))
	if err != nil || result == nil || !result.IsError {
		t.Fatalf("missing instance_identities must be refused, got err=%v result=%v", err, result)
	}
	if !strings.Contains(resultText(result), "instance_identities is required") {
		t.Fatalf("error text = %q, want the missing field named", resultText(result))
	}
	if backend.runReq != nil {
		t.Fatal("an invalid request must not reach the backend")
	}
}

func TestRunRuleKeepsLargePrimaryKeyPrecision(t *testing.T) {
	backend := &stubRuleBknBackend{}
	args := json.RawMessage(`{
		"kn_id": "kn",
		"rule_id": "rule",
		"instance_identities": [{"order_id": 9007199254740993}]
	}`)
	if _, err := handleRunRule(backend)(context.Background(), ruleToolRequest(toolKeyRunRule, args)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if backend.runReq == nil {
		t.Fatal("run_rule did not reach the backend")
	}
	if len(backend.runReq.InstanceIdentities) != 1 {
		t.Fatalf("instance_identities = %#v, want one identity", backend.runReq.InstanceIdentities)
	}
	value, ok := backend.runReq.InstanceIdentities[0]["order_id"].(json.Number)
	if !ok || value.String() != "9007199254740993" {
		t.Fatalf("order_id = %#v, want the exact json.Number", backend.runReq.InstanceIdentities[0]["order_id"])
	}
}

func TestRunRuleForwardsEveryIdentity(t *testing.T) {
	backend := &stubRuleBknBackend{}
	args := json.RawMessage(`{
		"kn_id": "kn",
		"rule_id": "rule",
		"instance_identities": [{"order_id": "o-1"}, {"order_id": "o-2"}],
		"trace_limit": 5
	}`)
	if _, err := handleRunRule(backend)(context.Background(), ruleToolRequest(toolKeyRunRule, args)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if backend.runReq == nil {
		t.Fatal("run_rule did not reach the backend")
	}
	if len(backend.runReq.InstanceIdentities) != 2 || backend.runReq.TraceLimit == nil || *backend.runReq.TraceLimit != 5 {
		t.Fatalf("forwarded request = %+v, want two identities and trace_limit 5", backend.runReq)
	}
}
