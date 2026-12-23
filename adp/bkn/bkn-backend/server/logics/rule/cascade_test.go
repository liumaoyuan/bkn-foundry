// Copyright openbkn.ai
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package rule

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	mock "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
)

type cascadeStore struct {
	interfaces.RuleTriggerAccess
	claims map[[32]byte]bool
	logs   []*interfaces.RuleRunLog
	events []*interfaces.RuleTriggerEvent
}

func (s *cascadeStore) CreateRunLog(_ context.Context, row *interfaces.RuleRunLog) (bool, error) {
	s.logs = append(s.logs, row)
	return true, nil
}

func (s *cascadeStore) UpdateRunLog(context.Context, *interfaces.RuleRunLog) error { return nil }

func (s *cascadeStore) ClaimRuleAction(_ context.Context, _ string, key [32]byte) (bool, error) {
	if s.claims[key] {
		return false, nil
	}
	s.claims[key] = true
	return true, nil
}

func (s *cascadeStore) Enqueue(_ context.Context, event *interfaces.RuleTriggerEvent) error {
	s.events = append(s.events, event)
	return nil
}

func TestCascadeAcrossWorkersAndConvergingBranches(t *testing.T) {
	store := &cascadeStore{claims: map[[32]byte]bool{}}
	ctx := context.Background()
	keys := map[string]any{"order_id": "o1"}
	next := func(ctx context.Context) *interfaces.RuleTriggerEvent {
		e := &interfaces.RuleTriggerEvent{
			KNID: "kn1", Branch: "main", ObjectTypeID: "ot1", Event: "update", InstanceIdentity: keys,
		}
		require.NoError(t, logics.PublishInstanceChange(ctx, store, e))
		return e
	}
	root := next(ctx)
	event := root
	for i, id := range []string{"a", "b", "c", "a"} {
		worker := &ruleTriggerService{rta: store}
		def := newSingleActionRule(fixedOrderUpdate())
		def.RuleID = id
		run, err := worker.createRunningRunLog(ctx, event, def, 0)
		require.NoError(t, err)
		require.Equal(t, root.ID, run.ChainID)
		require.Equal(t, i+1, run.Depth)
		if i > 0 {
			require.Equal(t, store.logs[i-1].ID, run.ParentRunID)
		}
		key, err := cascadeKey(run, keys)
		require.NoError(t, err)
		ok, err := store.ClaimRuleAction(ctx, run.ID, key)
		require.NoError(t, err)
		require.Equal(t, i < 3, ok)
		if ok {
			event = next(logics.WithRuleRun(ctx, run))
		}
	}
	require.Len(t, store.events, 4)
	other := *store.logs[0]
	other.ParentRunID = "sibling"
	key, err := cascadeKey(&other, keys)
	require.NoError(t, err)
	require.True(t, store.claims[key])
	otherKey, err := cascadeKey(&other, map[string]any{"order_id": "o2"})
	require.NoError(t, err)
	require.NotEqual(t, key, otherKey)
	other.ChainID = "new-write"
	newKey, err := cascadeKey(&other, keys)
	require.NoError(t, err)
	require.NotEqual(t, key, newKey)
}

func TestCascadeDepthAndDuplicateSkipBeforeWrite(t *testing.T) {
	store := &cascadeStore{claims: map[[32]byte]bool{}}
	worker := &ruleTriggerService{rta: store}
	ctx := context.Background()
	event := &interfaces.RuleTriggerEvent{
		RuleChain: interfaces.RuleChain{ChainID: "root", Depth: 10},
		InstanceIdentity: map[string]any{"order_id": "o1"},
	}
	def := newSingleActionRule(fixedOrderUpdate())
	run, err := worker.createRunningRunLog(ctx, event, def, 0)
	require.NoError(t, err)
	require.Equal(t, "running", run.Status)
	key, err := cascadeKey(run, event.InstanceIdentity)
	require.NoError(t, err)
	store.claims[key] = true
	service := &ruleService{triggers: store}
	out := service.claimAndApply(ctx, "kn1", "main", run, []*ruleExecutionPlan{{
		instance: &ruleInstanceResult{PrimaryKeyValues: event.InstanceIdentity}, action: def.Branches[0].Action,
	}, {action: def.Branches[0].Action}}, nil)
	require.Len(t, out, 2)
	require.Equal(t, "skipped", out[0].Status)
	require.Contains(t, out[1].Warnings, "duplicate_rule_instance")
	event.Depth++
	blocked, err := worker.createRunningRunLog(ctx, event, def, 0)
	require.NoError(t, err)
	require.Equal(t, "depth_limit", blocked.SkipReason)
	require.Equal(t, "skipped", blocked.Status)
	worker.appSetting = &common.AppSetting{}
	worker.appSetting.ServerSetting.RuleTriggerMaxDepth = 11
	allowed, err := worker.createRunningRunLog(ctx, event, def, 0)
	require.NoError(t, err)
	require.Equal(t, "running", allowed.Status)
}

func TestManualFixedActionRequiresConfirmationAndPreservesInputs(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ota := mock.NewMockObjectTypeAccess(ctrl)
	ots := mock.NewMockObjectTypeService(ctrl)
	service := &ruleService{ota: ota, ots: ots}
	req := interfaces.FixedActionRequest{
		ActionID: updateInstance + ":ot1", Parameters: map[string]any{"order_id": "o1", "amount": 7},
	}
	_, err := service.ExecuteFixedAction(ctx, "kn1", "main", req)
	require.Error(t, err)
	req.Confirmed = true
	ota.EXPECT().GetObjectTypesByIDs(ctx, nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	ots.EXPECT().UpdateObjectInstanceProperties(ctx, "kn1", "main", "ot1",
		&interfaces.ObjectInstancePropertyUpdateRequest{
			Branch: "main", PrimaryKeyValues: map[string]any{"order_id": "o1"},
			Properties: map[string]any{"amount": 7}, WaitForRules: true,
		}).Return(&interfaces.ObjectInstancePropertyUpdateResult{
			RuleFeedback: &interfaces.InstanceRuleFeedback{Status: "pending"},
		}, nil)
	out, err := service.ExecuteFixedAction(ctx, "kn1", "main", req)
	require.NoError(t, err)
	require.Equal(t, "pending", out.RuleFeedback.Status)
	require.Equal(t, "o1", req.Parameters["order_id"])
}

// Both JSON exports and the BKN automation.json sidecar use NetworkAutomation.
// Fixed actions are reconstructed from the imported model, not persisted action rows.
func TestFixedActionArchiveUsesTargetModel(t *testing.T) {
	source := newSingleActionRule(fixedOrderUpdate())
	source.Branches[0].OnlyOnEnter = true
	network := &interfaces.KN{}
	network.Rules = []*interfaces.RuleDefinition{source}
	for _, payload := range []any{network, network.NetworkAutomation} {
		raw, err := json.Marshal(payload)
		require.NoError(t, err)
		var restored interfaces.NetworkAutomation
		require.NoError(t, json.Unmarshal(raw, &restored))
		require.Len(t, restored.Rules, 1)
		def := restored.Rules[0]
		def.KNID = "kn2"
		require.True(t, def.Branches[0].OnlyOnEnter)
		action := def.Branches[0].Action
		require.Equal(t, "builtin:update_instance:ot1", action.ActionTypeID)
		require.Equal(t, "order_id", action.Parameters[0].Value.Property)
		require.Equal(t, float64(2000), action.Parameters[1].Value.Value)
		cache := newRuleValidationCache()
		cache.objectTypes["ot1"] = newRiskyOrderObjectType()
		ctx := WithImportModel(context.Background(), network)
		require.NoError(t, (&ruleService{}).validateRuleActionReferences(ctx, "kn2", "main", def, cache))
		require.Equal(t, interfaces.RULE_STATUS_ENABLED, def.Status)
	}
}

func TestMultiActionArchivePreservesStepOrder(t *testing.T) {
	rule := newSingleActionRule(nil)
	rule.Branches[0].Actions = []*interfaces.RuleAction{fixedOrderUpdate(), fixedOrderAction(deleteInstance + ":ot1")}
	network := &interfaces.KN{}
	network.Rules = []*interfaces.RuleDefinition{rule}
	for _, payload := range []any{network, network.NetworkAutomation} {
		raw, err := json.Marshal(payload)
		require.NoError(t, err)
		var restored interfaces.NetworkAutomation
		require.NoError(t, json.Unmarshal(raw, &restored))
		steps := restored.Rules[0].Branches[0].ActionList()
		require.Len(t, steps, 2)
		require.Equal(t, updateInstance+":ot1", steps[0].ActionTypeID)
		require.Equal(t, deleteInstance+":ot1", steps[1].ActionTypeID)
	}
}
