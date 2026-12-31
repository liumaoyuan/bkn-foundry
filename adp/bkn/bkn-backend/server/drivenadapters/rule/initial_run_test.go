// Copyright openbkn.ai
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package rule

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func TestExistingInstancePayloadKeepsTargetAndCompositeKey(t *testing.T) {
	event := &interfaces.RuleTriggerEvent{
		Event:  interfaces.RULE_TRIGGER_EVENT_EXISTING,
		Target: &interfaces.RuleTriggerTarget{RuleID: "new", Version: 1, CreateTime: 42},
		InstanceIdentity: map[string]any{
			"target": "north", "order_id": json.Number("9007199254740993"),
		},
	}
	payload, err := encodeInstancePayload(event)
	require.NoError(t, err)
	claimed := &interfaces.RuleTriggerEvent{Event: event.Event}
	require.NoError(t, decodeInstancePayload(payload, claimed))
	require.Equal(t, event, claimed)
}
