// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func TestInstanceCleanup(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/instance-mounts/instances/cleanup" || r.Header.Get("X-Data-Ingestion-Actor-Subject") != "actor" || r.Header.Get("X-Data-Ingestion-Internal-Token") != "test-token" {
			t.Error("wrong cleanup request")
		}
		var payload map[string]any
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil || payload["target_kn_id"] != "kn" || len(payload) != 4 {
			t.Errorf("unexpected payload %v", payload)
		}
		w.WriteHeader(502)
	}))
	defer srv.Close()
	t.Setenv("DATA_INGESTION_INTERNAL_URL", srv.URL)
	t.Setenv("DATA_INGESTION_INTERNAL_TOKEN", "test-token")
	e := &interfaces.RuleTriggerEvent{KNID: "kn", ObjectTypeID: "ot", Account: interfaces.AccountInfo{ID: "actor", Type: "user"}, CreateTime: 1000, InstanceIdentity: map[string]any{"a": 1}, Before: map[string]any{"secret": "test"}}
	if err := cleanupDeletedInstance(context.Background(), e); err == nil {
		t.Fatal("failed cleanup must be retried")
	}
}

func TestInstanceDeleteSnapshot(t *testing.T) {
	c := &interfaces.RuleCondition{Operation: "and", SubConds: []*interfaces.RuleCondition{
		{Field: "serial", Operation: ">", Value: "9007199254740992"},
		{Field: "status", Operation: "==", Value: "ready"},
	}}
	before := map[string]any{"serial": json.Number("9007199254740993"), "status": "ready"}
	if !validSnapshotCondition(c) || !matchesSnapshot(c, before) {
		t.Fatal("expected a match")
	}
	delete(before, "status")
	if matchesSnapshot(c, before) {
		t.Fatal("missing property should not match")
	}
	c.SubConds[0].RelationTypeID = "bad"
	if validSnapshotCondition(c) {
		t.Fatal("cannot query relationships of deleted instances")
	}
	var input interfaces.RuleExecuteRequest
	if err := json.Unmarshal([]byte(`{"DeletedSnapshot":{"id":4}}`), &input); err != nil || input.DeletedSnapshot != nil {
		t.Fatal("snapshot injection")
	}
	if isDeleteRule(&interfaces.RuleDefinition{Branches: []*interfaces.RuleBranch{{ObjectTypeID: "ot"}}}) {
		t.Fatal("legacy rule selected for delete")
	}
}
