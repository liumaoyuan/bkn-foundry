// Copyright openbkn.ai
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package rule

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	mock "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
)

type initialRunStore struct {
	cascadeStore
	tx *sql.Tx
}

func (s *initialRunStore) EnqueueBatch(_ context.Context, tx *sql.Tx, events []*interfaces.RuleTriggerEvent) error {
	s.tx = tx
	s.events = append(s.events, events...)
	return nil
}

func TestInitialRunCapturesDistinctMappedKeysAcrossPages(t *testing.T) {
	ctrl := gomock.NewController(t)
	os := mock.NewMockOpenSearchAccess(ctrl)
	vega := mock.NewMockVegaBackendAccess(ctrl)
	store := &initialRunStore{}
	rs := &ruleService{osa: os, vba: vega, triggers: store}
	rule := newRiskyOrderRule() // Two branches share the same subject.
	rule.InitialRun = &interfaces.RuleInitialRun{}
	rule.Creator.ID = "creator"
	rule.CreateTime = 1234
	cache := newRuleValidationCache()
	object := newRiskyOrderObjectType()
	object.DataProperties[1].MappedField = &interfaces.Field{Name: "source_id"}
	cache.objectTypes["ot1"] = object
	vega.EXPECT().GetResourceByID(gomock.Any(), "res1").Return(&interfaces.VegaResource{
		LocalIndexName: "idx", LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
	}, nil)
	os.EXPECT().ScanFields(gomock.Any(), "idx", []string{"source_id"}, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, _ []string, visit func([]interfaces.Hit) error) error {
			first := interfaces.Hit{Source: map[string]any{"source_id": "a"}}
			second := interfaces.Hit{Source: map[string]any{"source_id": "b"}}
			require.NoError(t, visit([]interfaces.Hit{first}))
			return visit([]interfaces.Hit{first, second})
		})
	tx := &sql.Tx{}
	require.NoError(t, rs.enqueueExisting(context.Background(), tx, rule, cache))
	require.Same(t, tx, store.tx)
	require.Equal(t, 2, rule.InitialRun.Queued)
	require.Len(t, store.events, 2)
	require.NotEqual(t, store.events[0].ChainID, store.events[1].ChainID)
	for i, event := range store.events {
		require.Equal(t, "existing", event.Event)
		require.Equal(t, "creator", event.Account.ID)
		require.Equal(t, map[string]any{"order_id": []string{"a", "b"}[i]}, event.InstanceIdentity)
		require.True(t, matchesInitialRule(rule, event.Target))
	}
}

type initialRunExecutor struct {
	interfaces.RuleService
	ids []string
}

func (r *initialRunExecutor) ExecuteRule(_ context.Context, _ string, id string, _ interfaces.RuleExecuteRequest) (*interfaces.RuleExecuteResult, error) {
	r.ids = append(r.ids, id)
	return &interfaces.RuleExecuteResult{}, nil
}

func TestInitialRunIsPinnedToCreatedDefinition(t *testing.T) {
	access := mock.NewMockRuleAccess(gomock.NewController(t))
	store := &cascadeStore{}
	executor := &initialRunExecutor{}
	worker := &ruleTriggerService{ra: access, rules: executor, rta: store}
	rule := newRiskyOrderRule()
	rule.CreateTime = 42
	event := &interfaces.RuleTriggerEvent{
		ID: "event", KNID: "kn1", Branch: "main", ObjectTypeID: "ot1", Event: "existing",
		Target: &interfaces.RuleTriggerTarget{RuleID: rule.RuleID, Version: rule.RuleVersion, CreateTime: 42},
		InstanceIdentity: map[string]any{"order_id": "a"},
	}
	access.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{rule.RuleID}).
		Return([]*interfaces.RuleDefinition{rule}, nil).Times(3)
	require.NoError(t, worker.ProcessInstanceTrigger(context.Background(), event))
	require.Len(t, store.logs, 1)
	require.Equal(t, "rule_creation", store.logs[0].TriggerSource)
	require.Equal(t, "existing", store.logs[0].TriggerEvent)
	rule.Status = interfaces.RULE_STATUS_DISABLED
	require.NoError(t, worker.ProcessInstanceTrigger(context.Background(), event))
	rule.Status = interfaces.RULE_STATUS_ENABLED
	rule.RuleVersion++
	require.NoError(t, worker.ProcessInstanceTrigger(context.Background(), event))
	require.Equal(t, []string{rule.RuleID}, executor.ids)
}
