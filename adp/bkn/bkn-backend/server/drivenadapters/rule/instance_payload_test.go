// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"encoding/json"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"testing"
)

func TestInstanceEventRoundtrip(t *testing.T) {
	for _, kind := range []string{"create", "update", "delete"} {
		e := &interfaces.RuleTriggerEvent{Event: kind, InstanceIdentity: map[string]any{"id": json.Number("9007199254740993")}, Before: map[string]any{"label": "old"}}
		raw, err := encodeInstancePayload(e)
		if err != nil {
			t.Fatal(err)
		}
		got := &interfaces.RuleTriggerEvent{Event: kind}
		if err = decodeInstancePayload(raw, got); err != nil {
			t.Fatal(err)
		}
		if got.InstanceIdentity["id"] != e.InstanceIdentity["id"] {
			t.Fatal("primary key rounded")
		}
		if kind == "delete" && got.Before["label"] != "old" {
			t.Fatal("snapshot lost")
		}
		if kind != "delete" && string(raw) != `{"id":9007199254740993}` {
			t.Fatalf("incompatible format %s", raw)
		}
	}
}

func TestCleanupOnlySurvivesOutbox(t *testing.T) {
	e := &interfaces.RuleTriggerEvent{Event: "delete", CleanupOnly: true}
	raw, err := encodeInstancePayload(e)
	if err != nil {
		t.Fatal(err)
	}
	got := &interfaces.RuleTriggerEvent{Event: "delete"}
	if err := decodeInstancePayload(raw, got); err != nil || !got.CleanupOnly {
		t.Fatalf("automatic delete marker lost: %v", err)
	}
}

func TestUpdateEventKeepsTransitionInputs(t *testing.T) {
	event := &interfaces.RuleTriggerEvent{
		Event: "update", InstanceIdentity: map[string]any{"id": "a"},
		Before: map[string]any{"amount": json.Number("9007199254740993")},
		Changes: map[string]any{"amount": json.Number("9007199254740994")},
	}
	raw, err := encodeInstancePayload(event)
	if err != nil {
		t.Fatal(err)
	}
	got := &interfaces.RuleTriggerEvent{Event: "update"}
	if err = decodeInstancePayload(raw, got); err != nil || got.InstanceIdentity["id"] != "a" ||
		got.Before["amount"] != event.Before["amount"] || got.Changes["amount"] != event.Changes["amount"] {
		t.Fatalf("update snapshot was not preserved: %+v, %v", got, err)
	}
}
