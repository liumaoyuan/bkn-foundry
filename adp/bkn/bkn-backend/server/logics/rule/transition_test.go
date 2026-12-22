// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"testing"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func TestOnlyOnEnter(t *testing.T) {
	branch := &interfaces.RuleBranch{OnlyOnEnter: true, Condition: &interfaces.RuleCondition{
		Operation: "and", SubConds: []*interfaces.RuleCondition{
			{Field: "type", Operation: "==", Value: "shortage"},
			{Field: "status", Operation: "==", Value: "pending"},
		},
	}}
	before := map[string]any{"type": "shortage", "status": "pending"}
	for _, tc := range []struct {
		name  string
		event *interfaces.RuleTriggerEvent
		skip  bool
	}{
		{"manual", nil, false},
		{"create", &interfaces.RuleTriggerEvent{Event: "create"}, false},
		{"legacy update", &interfaces.RuleTriggerEvent{Event: "update"}, true},
		{"manual reassignment", &interfaces.RuleTriggerEvent{Event: "update", Before: before,
			Changes: map[string]any{"owner": "1"}}, true},
		{"leave", &interfaces.RuleTriggerEvent{Event: "update", Before: before,
			Changes: map[string]any{"status": "done"}}, true},
		{"enter again", &interfaces.RuleTriggerEvent{Event: "update",
			Before: map[string]any{"type": "shortage", "status": "done"},
			Changes: map[string]any{"status": "pending"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if skipUnchangedBranch(branch, tc.event) != tc.skip {
				t.Fatal("incorrect transition decision")
			}
			if skipUnchangedBranch(&interfaces.RuleBranch{}, tc.event) {
				t.Fatal("legacy branch was suppressed")
			}
		})
	}
}
