// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/openbkn-ai/bkn-foundry/adp/context-loader/agent-retrieval/server/interfaces"
)

// stubInstanceBknBackend records the write request the tool forwards
// downstream. The zero value answers with the document id it was given.
type stubInstanceBknBackend struct {
	interfaces.BknBackendAccess
	updateReq *interfaces.UpdateObjectInstancePropertyReq
	updateErr error
	createReq *interfaces.CreateObjectInstanceReq
	deleteReq *interfaces.DeleteObjectInstanceReq
}

func (s *stubInstanceBknBackend) CreateObjectInstance(_ context.Context,
	req *interfaces.CreateObjectInstanceReq) (*interfaces.CreateObjectInstanceResult, error) {
	s.createReq = req
	return &interfaces.CreateObjectInstanceResult{
		PrimaryKeyValues: req.PropertyValues,
		Properties:       req.PropertyValues,
	}, nil
}

func (s *stubInstanceBknBackend) DeleteObjectInstance(_ context.Context,
	req *interfaces.DeleteObjectInstanceReq) (*interfaces.DeleteObjectInstanceResult, error) {
	s.deleteReq = req
	return &interfaces.DeleteObjectInstanceResult{
		InstanceID:       "doc-1",
		PrimaryKeyValues: req.PrimaryKeyValues,
	}, nil
}

func (s *stubInstanceBknBackend) UpdateObjectInstanceProperty(_ context.Context,
	req *interfaces.UpdateObjectInstancePropertyReq) (*interfaces.UpdateObjectInstancePropertyResult, error) {
	s.updateReq = req
	if s.updateErr != nil {
		return nil, s.updateErr
	}
	return &interfaces.UpdateObjectInstancePropertyResult{
		InstanceID:        "doc-1",
		PrimaryKeyValues:  req.PrimaryKeyValues,
		UpdatedProperties: req.PropertyValues,
	}, nil
}

func TestUpdateInstancePropertyForwardsTheWrite(t *testing.T) {
	backend := &stubInstanceBknBackend{}
	args := json.RawMessage(`{
		"kn_id": "kn",
		"ot_id": "ot",
		"branch": "dev",
		"primary_key_values": {"order_id": "o-1"},
		"property_values": {"risk_level": "high"},
		"expected_current_values": {"risk_level": "low"}
	}`)
	result, err := handleUpdateInstanceProperty(backend)(context.Background(),
		ruleToolRequest(toolKeyUpdateInstanceProperty, args))
	if err != nil || result == nil || result.IsError {
		t.Fatalf("update_instance_property failed: err=%v result=%v", err, result)
	}
	if backend.updateReq == nil {
		t.Fatal("update_instance_property did not reach the backend")
	}
	if backend.updateReq.KnID != "kn" || backend.updateReq.OtID != "ot" || backend.updateReq.Branch != "dev" {
		t.Fatalf("forwarded target = %+v", backend.updateReq)
	}
	if backend.updateReq.PropertyValues["risk_level"] != "high" {
		t.Fatalf("property_values = %+v", backend.updateReq.PropertyValues)
	}
	if backend.updateReq.ExpectedCurrentValues["risk_level"] != "low" {
		t.Fatalf("expected_current_values = %+v", backend.updateReq.ExpectedCurrentValues)
	}
}

// A wide integer must reach the backend as written: a rounded key would select
// a different instance, and a rounded value would store a different number.
func TestUpdateInstancePropertyKeepsLargeNumberPrecision(t *testing.T) {
	backend := &stubInstanceBknBackend{}
	args := json.RawMessage(`{
		"kn_id": "kn",
		"ot_id": "ot",
		"primary_key_values": {"order_id": 9007199254740993},
		"property_values": {"amount": 9007199254740995}
	}`)
	if _, err := handleUpdateInstanceProperty(backend)(context.Background(),
		ruleToolRequest(toolKeyUpdateInstanceProperty, args)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if backend.updateReq == nil {
		t.Fatal("update_instance_property did not reach the backend")
	}
	key, ok := backend.updateReq.PrimaryKeyValues["order_id"].(json.Number)
	if !ok || key.String() != "9007199254740993" {
		t.Fatalf("order_id = %#v, want the exact json.Number", backend.updateReq.PrimaryKeyValues["order_id"])
	}
	amount, ok := backend.updateReq.PropertyValues["amount"].(json.Number)
	if !ok || amount.String() != "9007199254740995" {
		t.Fatalf("amount = %#v, want the exact json.Number", backend.updateReq.PropertyValues["amount"])
	}
}

func TestUpdateInstancePropertyRequiresPropertiesAndObjectType(t *testing.T) {
	backend := &stubInstanceBknBackend{}
	cases := map[string]map[string]any{
		"missing ot_id": map[string]any{
			"kn_id": "kn", "property_values": map[string]any{"a": 1},
		},
		"missing property_values": map[string]any{
			"kn_id": "kn", "ot_id": "ot", "primary_key_values": map[string]any{"id": "1"},
		},
		"missing primary_key_values": map[string]any{
			"kn_id": "kn", "ot_id": "ot", "property_values": map[string]any{"a": 1},
		},
	}
	for name, args := range cases {
		result, err := handleUpdateInstanceProperty(backend)(context.Background(),
			ruleToolRequest(toolKeyUpdateInstanceProperty, args))
		if err != nil || result == nil || !result.IsError {
			t.Fatalf("%s must be refused, got err=%v result=%v", name, err, result)
		}
	}
	if backend.updateReq != nil {
		t.Fatal("an invalid request must not reach the backend")
	}
}

func TestUpdateInstancePropertyAcceptsKnIDFromHeader(t *testing.T) {
	backend := &stubInstanceBknBackend{}
	req := ruleToolRequest(toolKeyUpdateInstanceProperty, map[string]any{
		"ot_id":              "ot",
		"primary_key_values": map[string]any{"id": "1"},
		"property_values":    map[string]any{"risk_level": "high"},
	})
	req.Header = http.Header{}
	req.Header.Set("X-Kn-ID", "kn_header")
	if _, err := handleUpdateInstanceProperty(backend)(context.Background(), req); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if backend.updateReq == nil || backend.updateReq.KnID != "kn_header" {
		t.Fatalf("kn_id = %+v, want the header fallback", backend.updateReq)
	}
}

func TestUpdateInstancePropertySurfacesBackendRefusal(t *testing.T) {
	backend := &stubInstanceBknBackend{updateErr: errors.New("instance not found")}
	result, err := handleUpdateInstanceProperty(backend)(context.Background(),
		ruleToolRequest(toolKeyUpdateInstanceProperty, map[string]any{
			"kn_id":              "kn",
			"ot_id":              "ot",
			"primary_key_values": map[string]any{"id": "1"},
			"property_values":    map[string]any{"risk_level": "high"},
		}))
	if err != nil {
		t.Fatalf("tool call itself must not fail: %v", err)
	}
	if result == nil || !result.IsError {
		t.Fatalf("a backend refusal must be a tool error, got %v", result)
	}
}

func TestCreateObjectInstanceForwardsTheWrite(t *testing.T) {
	backend := &stubInstanceBknBackend{}
	args := json.RawMessage(`{
		"kn_id": "kn",
		"ot_id": "ot",
		"branch": "dev",
		"property_values": {"order_id": "o-1", "risk_level": "high"}
	}`)
	result, err := handleCreateObjectInstance(backend)(context.Background(),
		ruleToolRequest(toolKeyCreateObjectInstance, args))
	if err != nil || result == nil || result.IsError {
		t.Fatalf("create_object_instance failed: err=%v result=%v", err, result)
	}
	if backend.createReq == nil {
		t.Fatal("create_object_instance did not reach the backend")
	}
	if backend.createReq.KnID != "kn" || backend.createReq.OtID != "ot" || backend.createReq.Branch != "dev" {
		t.Fatalf("forwarded target = %+v", backend.createReq)
	}
	if backend.createReq.PropertyValues["risk_level"] != "high" {
		t.Fatalf("property_values = %+v", backend.createReq.PropertyValues)
	}
}

// A wide integer primary key must reach the backend as written: a rounded key
// would create a different row than the caller named.
func TestCreateObjectInstanceKeepsLargeNumberPrecision(t *testing.T) {
	backend := &stubInstanceBknBackend{}
	args := json.RawMessage(`{
		"kn_id": "kn",
		"ot_id": "ot",
		"property_values": {"order_id": 9007199254740993}
	}`)
	if _, err := handleCreateObjectInstance(backend)(context.Background(),
		ruleToolRequest(toolKeyCreateObjectInstance, args)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if backend.createReq == nil {
		t.Fatal("create_object_instance did not reach the backend")
	}
	key, ok := backend.createReq.PropertyValues["order_id"].(json.Number)
	if !ok || key.String() != "9007199254740993" {
		t.Fatalf("order_id = %#v, want the exact json.Number", backend.createReq.PropertyValues["order_id"])
	}
}

func TestCreateObjectInstanceRequiresPropertiesAndObjectType(t *testing.T) {
	backend := &stubInstanceBknBackend{}
	cases := map[string]map[string]any{
		"missing ot_id": map[string]any{
			"kn_id": "kn", "property_values": map[string]any{"a": 1},
		},
		"missing property_values": map[string]any{
			"kn_id": "kn", "ot_id": "ot",
		},
	}
	for name, args := range cases {
		result, err := handleCreateObjectInstance(backend)(context.Background(),
			ruleToolRequest(toolKeyCreateObjectInstance, args))
		if err != nil || result == nil || !result.IsError {
			t.Fatalf("%s must be refused, got err=%v result=%v", name, err, result)
		}
	}
	if backend.createReq != nil {
		t.Fatal("an invalid request must not reach the backend")
	}
}

func TestDeleteObjectInstanceForwardsThePrimaryKey(t *testing.T) {
	backend := &stubInstanceBknBackend{}
	args := json.RawMessage(`{
		"kn_id": "kn",
		"ot_id": "ot",
		"branch": "dev",
		"primary_key_values": {"order_id": 9007199254740993},
		"expected_current_values": {"risk_level": "low"}
	}`)
	result, err := handleDeleteObjectInstance(backend)(context.Background(),
		ruleToolRequest(toolKeyDeleteObjectInstance, args))
	if err != nil || result == nil || result.IsError {
		t.Fatalf("delete_object_instance failed: err=%v result=%v", err, result)
	}
	if backend.deleteReq == nil {
		t.Fatal("delete_object_instance did not reach the backend")
	}
	if backend.deleteReq.KnID != "kn" || backend.deleteReq.OtID != "ot" || backend.deleteReq.Branch != "dev" {
		t.Fatalf("forwarded target = %+v", backend.deleteReq)
	}
	key, ok := backend.deleteReq.PrimaryKeyValues["order_id"].(json.Number)
	if !ok || key.String() != "9007199254740993" {
		t.Fatalf("order_id = %#v, want the exact json.Number", backend.deleteReq.PrimaryKeyValues["order_id"])
	}
	if backend.deleteReq.ExpectedCurrentValues["risk_level"] != "low" {
		t.Fatalf("expected_current_values = %+v", backend.deleteReq.ExpectedCurrentValues)
	}
}

func TestDeleteObjectInstanceRequiresPrimaryKey(t *testing.T) {
	backend := &stubInstanceBknBackend{}
	cases := map[string]map[string]any{
		"missing ot_id": map[string]any{
			"kn_id": "kn", "primary_key_values": map[string]any{"id": "1"},
		},
		"missing primary_key_values": map[string]any{
			"kn_id": "kn", "ot_id": "ot",
		},
	}
	for name, args := range cases {
		result, err := handleDeleteObjectInstance(backend)(context.Background(),
			ruleToolRequest(toolKeyDeleteObjectInstance, args))
		if err != nil || result == nil || !result.IsError {
			t.Fatalf("%s must be refused, got err=%v result=%v", name, err, result)
		}
	}
	if backend.deleteReq != nil {
		t.Fatal("an invalid request must not reach the backend")
	}
}

type fixedActionBackend struct {
	interfaces.BknBackendAccess
	network string
	input   interfaces.FixedActionRequest
}

func (b *fixedActionBackend) ExecuteFixedAction(_ context.Context, kn string, req interfaces.FixedActionRequest) (map[string]any, error) {
	b.network, b.input = kn, req
	return map[string]any{"action_type_id": req.ActionID, "status": "succeeded"}, nil
}

func TestExecuteFixedActionPreservesIdentityAndRequiresConfirmation(t *testing.T) {
	backend := &fixedActionBackend{}
	call := handleExecuteFixedAction(backend)
	req := ruleToolRequest(toolKeyExecuteFixedAction, json.RawMessage(`{
		"kn_id":"kn","action_id":"builtin:delete_instance:orders","parameters":{"id":9007199254740993}
	}`))
	result, err := call(context.Background(), req)
	if err != nil || !result.IsError || backend.network != "" {
		t.Fatal("unconfirmed write reached backend")
	}
	req.Params.Arguments = json.RawMessage(`{
		"kn_id":"kn","action_id":"builtin:delete_instance:orders","parameters":{"id":9007199254740993},"confirmed":true
	}`)
	req.Header = http.Header{"X-Kn-Id": []string{"other"}}
	result, err = call(context.Background(), req)
	if err != nil || !result.IsError || backend.network != "" {
		t.Fatal("cross-network write reached backend")
	}
	req.Header = nil
	result, err = call(context.Background(), req)
	if err != nil || result.IsError || backend.network != "kn" || backend.input.Parameters["id"] != json.Number("9007199254740993") {
		t.Fatalf("unexpected request: %+v, %v", backend, err)
	}
}
