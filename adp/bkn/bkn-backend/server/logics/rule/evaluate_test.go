// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"testing"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"

	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	mock "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
)

func Test_buildRuleConditionFields_RewritesPropertyToMappedField(t *testing.T) {
	objectType := &interfaces.ObjectType{
		ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
			DataProperties: []*interfaces.DataProperty{
				{
					Name:        "amount",
					Type:        "double",
					DisplayName: "金额",
					MappedField: &interfaces.Field{Name: "amt"},
				},
				{Name: "order_id", Type: "string"},
			},
		},
	}

	fieldsMap, mapping := buildRuleConditionFields(objectType)
	assert.Contains(t, fieldsMap, "amt")
	assert.Contains(t, fieldsMap, "order_id")
	assert.Equal(t, "amt", mapping["amount"])

	cfg := &cond.CondCfg{
		Operation: cond.OperationAnd,
		SubConds: []*cond.CondCfg{
			{Field: "amount", Operation: cond.OperationGt, ValueOptCfg: cond.ValueOptCfg{ValueFrom: cond.ValueFrom_Const, Value: 100}},
			{Field: "order_id", Operation: cond.OperationEq, ValueOptCfg: cond.ValueOptCfg{ValueFrom: cond.ValueFrom_Const, Value: "o1"}},
		},
	}
	rewriteConditionFields(cfg, mapping)
	assert.Equal(t, "amt", cfg.SubConds[0].Field)
	assert.Equal(t, "order_id", cfg.SubConds[1].Field)

	_, err := cond.NewCondition(context.Background(), cfg, cond.CUSTOM, fieldsMap)
	assert.NoError(t, err)
}

func Test_ruleInstanceIdentity_UsesPrimaryKeyAndDisplayKey(t *testing.T) {
	objectType := &interfaces.ObjectType{
		ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
			PrimaryKeys: []string{"order_id"},
			DisplayKey:  "order_name",
		},
	}
	source := map[string]any{"order_id": "o-1", "order_name": "订单一"}

	instanceID, display := ruleInstanceIdentity(objectType, source, nil)
	assert.Equal(t, "o-1", instanceID)
	assert.Equal(t, "订单一", display)
}

func Test_ruleInstanceIdentity_FallsBackToSourceHash(t *testing.T) {
	objectType := &interfaces.ObjectType{}
	instanceID, display := ruleInstanceIdentity(objectType, map[string]any{"foo": "bar"}, nil)
	assert.Contains(t, instanceID, "md5:")
	assert.Equal(t, instanceID, display)
}

// ruleLeaf builds one subject-scope condition leaf for the given object type.
func ruleLeaf(objectTypeID string, field string, operation string, value any) *interfaces.RuleCondition {
	return &interfaces.RuleCondition{
		ObjectTypeID: objectTypeID,
		Field:        field,
		Operation:    operation,
		ValueFrom:    cond.ValueFrom_Const,
		Value:        value,
	}
}

func newRiskyOrderRule() *interfaces.RuleDefinition {
	return &interfaces.RuleDefinition{
		RuleID:         "rule-action",
		RuleName:       "风险分级",
		KNID:           "kn1",
		Branch:         "main",
		Status:         interfaces.RULE_STATUS_ENABLED,
		ConclusionType: interfaces.RULE_CONCLUSION_TYPE_ACTION,
		Branches: []*interfaces.RuleBranch{
			{
				ObjectTypeID: "ot1",
				Condition:    ruleLeaf("ot1", "amount", cond.OperationGt, 1000),
				Action: &interfaces.RuleAction{
					Kind:     interfaces.RULE_ACTION_KIND_TEXT,
					Template: "高风险订单 {{order_id}}",
				},
			},
			{
				ObjectTypeID: "ot1",
				Condition:    ruleLeaf("ot1", "amount", cond.OperationGte, 500),
				Action: &interfaces.RuleAction{
					Kind:         interfaces.RULE_ACTION_KIND_CREATE_OBJECT,
					ObjectTypeID: "ot1",
				},
			},
		},
		RuleVersion: 1,
	}
}

func newRiskyOrderObjectType() *interfaces.ObjectType {
	return &interfaces.ObjectType{
		ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
			OTID: "ot1",
			DataProperties: []*interfaces.DataProperty{
				{Name: "amount", Type: "double"},
				{Name: "order_id", Type: "string"},
			},
			PrimaryKeys: []string{"order_id"},
			DisplayKey:  "order_id",
			DataSource:  &interfaces.ResourceInfo{Type: interfaces.DATA_SOURCE_TYPE_RESOURCE, ID: "res1"},
		},
	}
}

// newMultiTypeRule puts an ot2 branch first so the ot1 branches keep their original indices 1 and 2.
func newMultiTypeRule() *interfaces.RuleDefinition {
	rule := newRiskyOrderRule()
	rule.RuleID = "rule-multi"
	rule.Branches = append([]*interfaces.RuleBranch{
		{
			ObjectTypeID: "ot2",
			Condition:    ruleLeaf("ot2", "amount", cond.OperationGt, 1000),
			Action: &interfaces.RuleAction{
				Kind:     interfaces.RULE_ACTION_KIND_TEXT,
				Template: "其它对象类命中 {{order_id}}",
			},
		},
	}, rule.Branches...)
	return rule
}

func Test_runEvaluation_ActionBranchesFirstMatchWins(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	rule := newRiskyOrderRule()
	objectType := newRiskyOrderObjectType()

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-action"}).
		Return([]*interfaces.RuleDefinition{rule}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{objectType}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	gomock.InOrder(
		// The base query reads every requested instance before any branch runs.
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{
				{Source: map[string]any{"order_id": "o1", "amount": 1500}},
				{Source: map[string]any{"order_id": "o2", "amount": 600}},
				{Source: map[string]any{"order_id": "o3", "amount": 100}},
			}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o2", "amount": 600}}}, nil),
	)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	evaluation, _, err := service.runEvaluation(context.Background(), "kn1", "main", "rule-action",
		interfaces.RuleRunRequest{InstanceIdentities: []map[string]any{
			{"order_id": "o1"}, {"order_id": "o2"}, {"order_id": "o3"},
		}})

	assert.NoError(t, err)
	assert.Len(t, evaluation.instances, 3)

	assert.Equal(t, "o1", evaluation.instances[0].InstanceID)
	assert.True(t, evaluation.instances[0].Matched)
	assert.Equal(t, 0, evaluation.instances[0].BranchIndex)
	assert.NotNil(t, evaluation.instances[0].Action)
	assert.Equal(t, interfaces.RULE_ACTION_KIND_TEXT, evaluation.instances[0].Action.Kind)
	assert.Equal(t, "高风险订单 o1", evaluation.instances[0].Action.Text)

	assert.Equal(t, "o2", evaluation.instances[1].InstanceID)
	assert.True(t, evaluation.instances[1].Matched)
	assert.Equal(t, 1, evaluation.instances[1].BranchIndex)
	assert.NotNil(t, evaluation.instances[1].Action)
	assert.Equal(t, interfaces.RULE_ACTION_KIND_CREATE_OBJECT, evaluation.instances[1].Action.Kind)
	assert.Equal(t, "ot1", evaluation.instances[1].Action.ObjectTypeID)

	assert.Equal(t, "o3", evaluation.instances[2].InstanceID)
	assert.False(t, evaluation.instances[2].Matched)
	assert.Equal(t, -1, evaluation.instances[2].BranchIndex)
	assert.Nil(t, evaluation.instances[2].Action)
}

func Test_runEvaluation_RejectsDisabledRule(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule1"}).
		Return([]*interfaces.RuleDefinition{{RuleID: "rule1", Status: interfaces.RULE_STATUS_DISABLED}}, nil)

	service := &ruleService{ra: ruleAccess}
	_, _, err := service.runEvaluation(context.Background(), "kn1", "main", "rule1",
		interfaces.RuleRunRequest{})
	assert.Error(t, err)
}

// An object type whose bound resource has no available local index cannot be evaluated.
func Test_runEvaluation_RequiresAvailableResourceIndex(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	rule := newRiskyOrderRule()
	rule.RuleID = "rule1"
	objectType := newRiskyOrderObjectType()

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule1"}).
		Return([]*interfaces.RuleDefinition{rule}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{objectType}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusUnavailable,
		}, nil)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, vba: vegaBackendAccess}
	_, _, err := service.runEvaluation(context.Background(), "kn1", "main", "rule1",
		interfaces.RuleRunRequest{})

	assert.Error(t, err)
	assert.Equal(t, berrors.BknBackend_Rule_ObjectTypeIndexNotFound,
		err.(*rest.HTTPError).BaseError.ErrorCode)
}

func Test_buildRulePrimaryKeyCondition_CompositeKeysUseEqualityAnd(t *testing.T) {
	objectType := &interfaces.ObjectType{
		ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
			PrimaryKeys: []string{"order_id", "line_no"},
			DataProperties: []*interfaces.DataProperty{
				{Name: "order_id", Type: "string"},
				{Name: "line_no", Type: "integer", MappedField: &interfaces.Field{Name: "line_no_idx"}},
			},
		},
	}
	_, mapping := buildRuleConditionFields(objectType)

	cfg, err := buildRulePrimaryKeyCondition(context.Background(), objectType, mapping,
		map[string]any{"order_id": "o-1", "line_no": "3"})

	assert.NoError(t, err)
	assert.Equal(t, cond.OperationAnd, cfg.Operation)
	assert.Len(t, cfg.SubConds, 2)
	assert.Equal(t, "order_id", cfg.SubConds[0].Field)
	assert.Equal(t, "o-1", cfg.SubConds[0].Value)
	assert.Equal(t, "line_no_idx", cfg.SubConds[1].Field)
	assert.Equal(t, int64(3), cfg.SubConds[1].Value)
}

func Test_buildRulePrimaryKeyCondition_RejectsUnknownAndMissingKeys(t *testing.T) {
	objectType := newRiskyOrderObjectType()
	_, mapping := buildRuleConditionFields(objectType)

	_, err := buildRulePrimaryKeyCondition(context.Background(), objectType, mapping,
		map[string]any{"unknown": "x"})
	assert.Error(t, err)

	_, err = buildRulePrimaryKeyCondition(context.Background(), objectType, mapping,
		map[string]any{"order_id": "  "})
	assert.Error(t, err)
}

func Test_RunRule_SingleInstanceFirstMatchingBranchWins(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-action"}).
		Return([]*interfaces.RuleDefinition{newRiskyOrderRule()}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	// The base query finds the instance and the first branch matches it, so no further branch runs.
	gomock.InOrder(
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil),
	)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	result, err := service.RunRule(context.Background(), "kn1", "rule-action", interfaces.RuleRunRequest{
		InstanceIdentities: []map[string]any{{"order_id": "o1"}},
		IncludeSource:      true,
	})

	assert.NoError(t, err)
	assert.Equal(t, interfaces.RULE_RUN_MODE_SINGLE, result.Mode)
	assert.Equal(t, "ot1", result.ObjectTypeID)
	assert.Equal(t, 1, result.Scanned)
	assert.Equal(t, 1, result.Matched)
	assert.Equal(t, 0, result.Unmatched)
	assert.Equal(t, map[string]int{"0": 1}, result.BranchCounts)
	assert.NotNil(t, result.Instance)
	assert.Equal(t, "o1", result.Instance.InstanceID)
	assert.Equal(t, "ot1", result.Instance.ObjectTypeID)
	assert.Equal(t, 0, result.Instance.BranchIndex)
	assert.NotNil(t, result.Instance.Action)
	assert.Equal(t, "高风险订单 o1", result.Instance.Action.Text)
	assert.NotNil(t, result.Instance.Source)
}

func Test_RunRule_SingleInstanceUnmatchedHasNoAction(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-action"}).
		Return([]*interfaces.RuleDefinition{newRiskyOrderRule()}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	gomock.InOrder(
		// The base query returns the instance; neither branch matches it.
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 100}}}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{}, nil),
	)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	result, err := service.RunRule(context.Background(), "kn1", "rule-action", interfaces.RuleRunRequest{
		InstanceIdentities: []map[string]any{{"order_id": "o1"}},
	})

	assert.NoError(t, err)
	assert.Equal(t, 0, result.Matched)
	assert.Equal(t, 1, result.Unmatched)
	assert.Empty(t, result.BranchCounts)
	assert.NotContains(t, result.BranchCounts, "-1")
	assert.NotNil(t, result.Instance)
	assert.False(t, result.Instance.Matched)
	assert.Equal(t, -1, result.Instance.BranchIndex)
	assert.Nil(t, result.Instance.Action)
	assert.Nil(t, result.Instance.Source)
}

func Test_RunRule_SingleInstanceNotFound(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-action"}).
		Return([]*interfaces.RuleDefinition{newRiskyOrderRule()}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	// The base query finds nothing, so no branch runs and the missing identity is reported.
	openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
		Return([]interfaces.Hit{}, nil).Times(1)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	_, err := service.RunRule(context.Background(), "kn1", "rule-action", interfaces.RuleRunRequest{
		InstanceIdentities: []map[string]any{{"order_id": "missing"}},
	})

	assert.Error(t, err)
	assert.Equal(t, berrors.BknBackend_Rule_InstanceNotFound,
		err.(*rest.HTTPError).BaseError.ErrorCode)
}

// An instance that matches no branch still exists: it must be reported as unmatched, not as a
// missing instance.
func Test_RunRule_UnmatchedInstanceIsNotNotFound(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-action"}).
		Return([]*interfaces.RuleDefinition{newRiskyOrderRule()}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	gomock.InOrder(
		// Base: both instances exist.
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{
				{Source: map[string]any{"order_id": "o1", "amount": 1500}},
				{Source: map[string]any{"order_id": "o2", "amount": 600}},
			}, nil),
		// Branch 0 matches o1 only.
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil),
		// Branch 1 matches nothing.
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{}, nil),
	)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	result, err := service.RunRule(context.Background(), "kn1", "rule-action", interfaces.RuleRunRequest{
		InstanceIdentities: []map[string]any{{"order_id": "o1"}, {"order_id": "o2"}},
	})

	assert.NoError(t, err)
	assert.Equal(t, 2, result.Scanned)
	assert.Equal(t, 1, result.Matched)
	assert.Equal(t, 1, result.Unmatched)
	assert.Len(t, result.Trace, 2)
	for _, entry := range result.Trace {
		if entry.InstanceID != "o2" {
			continue
		}
		assert.False(t, entry.Matched)
		assert.Nil(t, entry.Action)
	}
}

func Test_RunRule_DoesNotMutateRuleBranchConditions(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	rule := newRiskyOrderRule()
	objectType := newRiskyOrderObjectType()
	objectType.DataProperties[0].MappedField = &interfaces.Field{Name: "amt"}

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-action"}).
		Return([]*interfaces.RuleDefinition{rule}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{objectType}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
		Return([]interfaces.Hit{}, nil).Times(1)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	_, _, _ = service.runEvaluation(context.Background(), "kn1", "main", "rule-action",
		interfaces.RuleRunRequest{InstanceIdentities: []map[string]any{{"order_id": "o1"}}})

	assert.Equal(t, "amount", rule.Branches[0].Condition.Field)
	assert.Equal(t, "amount", rule.Branches[1].Condition.Field)
}

func Test_buildRuleRunResult_TruncatesTraceAndKeepsFullCounts(t *testing.T) {
	evaluation := &ruleEvaluationContext{
		rule:       newRiskyOrderRule(),
		objectType: newRiskyOrderObjectType(),
		indexName:  "idx-ot1",
		instances: []*ruleInstanceResult{
			{
				InstanceID:  "a",
				Matched:     true,
				BranchIndex: 0,
				Action:      &interfaces.RuleActionPreview{Kind: interfaces.RULE_ACTION_KIND_TEXT, Text: "a"},
			},
			{
				InstanceID:  "b",
				Matched:     true,
				BranchIndex: 0,
				Action:      &interfaces.RuleActionPreview{Kind: interfaces.RULE_ACTION_KIND_TEXT, Text: "b"},
			},
			{InstanceID: "c", Matched: false, BranchIndex: -1},
		},
	}
	traceLimit := 1

	result := buildRuleRunResult(evaluation, interfaces.RuleRunRequest{TraceLimit: &traceLimit}, false)

	assert.Equal(t, interfaces.RULE_RUN_MODE_LIST, result.Mode)
	assert.Equal(t, "ot1", result.ObjectTypeID)
	assert.Equal(t, 3, result.Scanned)
	assert.Equal(t, 2, result.Matched)
	assert.Equal(t, 1, result.Unmatched)
	assert.Equal(t, 3, result.TraceTotal)
	assert.True(t, result.TraceTruncated)
	assert.Len(t, result.Trace, 1)
	assert.Equal(t, "ot1", result.Trace[0].ObjectTypeID)
	assert.NotNil(t, result.Trace[0].Action)
	assert.Equal(t, "a", result.Trace[0].Action.Text)
	assert.Equal(t, map[string]int{"0": 2}, result.BranchCounts)
	assert.Nil(t, result.Instance)
}

func Test_RunRule_DeduplicatesRepeatedIdentities(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-action"}).
		Return([]*interfaces.RuleDefinition{newRiskyOrderRule()}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	// Two identical identities address one instance, so the base query and the first branch's
	// single hit finish the run.
	gomock.InOrder(
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil),
	)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	result, err := service.RunRule(context.Background(), "kn1", "rule-action", interfaces.RuleRunRequest{
		InstanceIdentities: []map[string]any{
			{"order_id": "o1"},
			{"order_id": "o1"},
		},
	})

	assert.NoError(t, err)
	assert.Equal(t, interfaces.RULE_RUN_MODE_SINGLE, result.Mode)
	assert.Equal(t, 1, result.Scanned)
	assert.NotNil(t, result.Instance)
	assert.Equal(t, "o1", result.Instance.InstanceID)
}

func Test_RunRule_ListIdentitiesEvaluatesEachInstance(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-action"}).
		Return([]*interfaces.RuleDefinition{newRiskyOrderRule()}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	gomock.InOrder(
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{
				{Source: map[string]any{"order_id": "o1", "amount": 1500}},
				{Source: map[string]any{"order_id": "o2", "amount": 600}},
			}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o2", "amount": 600}}}, nil),
	)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	result, err := service.RunRule(context.Background(), "kn1", "rule-action", interfaces.RuleRunRequest{
		InstanceIdentities: []map[string]any{{"order_id": "o1"}, {"order_id": "o2"}},
	})

	assert.NoError(t, err)
	assert.Equal(t, interfaces.RULE_RUN_MODE_LIST, result.Mode)
	assert.Nil(t, result.Instance)
	assert.Equal(t, 2, result.Scanned)
	assert.Equal(t, 2, result.Matched)
	assert.Equal(t, 0, result.Unmatched)
	assert.Equal(t, map[string]int{"0": 1, "1": 1}, result.BranchCounts)
}

// A rule spanning several object types must be told which one to evaluate.
func Test_RunRule_RequiresObjectTypeForMultiTypeRule(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-multi"}).
		Return([]*interfaces.RuleDefinition{newMultiTypeRule()}, nil)

	service := &ruleService{ra: ruleAccess}
	_, err := service.RunRule(context.Background(), "kn1", "rule-multi", interfaces.RuleRunRequest{
		InstanceIdentities: []map[string]any{{"order_id": "o1"}},
	})

	assert.Error(t, err)
	assert.Equal(t, berrors.BknBackend_Rule_InvalidParameter,
		err.(*rest.HTTPError).BaseError.ErrorCode)
}

// A run may only select an object type that at least one branch addresses.
func Test_RunRule_RejectsObjectTypeNotInBranches(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-action"}).
		Return([]*interfaces.RuleDefinition{newRiskyOrderRule()}, nil)

	service := &ruleService{ra: ruleAccess}
	_, err := service.RunRule(context.Background(), "kn1", "rule-action", interfaces.RuleRunRequest{
		ObjectTypeID:       "ot2",
		InstanceIdentities: []map[string]any{{"order_id": "o1"}},
	})

	assert.Error(t, err)
	assert.Equal(t, berrors.BknBackend_Rule_InvalidParameter,
		err.(*rest.HTTPError).BaseError.ErrorCode)
}

// Selecting ot1 skips the leading ot2 branch, and the matched entry keeps its original index.
func Test_RunRule_EvaluatesOnlyBranchesForSelectedObjectType(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-multi"}).
		Return([]*interfaces.RuleDefinition{newMultiTypeRule()}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	// Only the ot1 branch at index 1 is queried and matches.
	gomock.InOrder(
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil),
	)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	result, err := service.RunRule(context.Background(), "kn1", "rule-multi", interfaces.RuleRunRequest{
		ObjectTypeID:       "ot1",
		InstanceIdentities: []map[string]any{{"order_id": "o1"}},
	})

	assert.NoError(t, err)
	assert.Equal(t, "ot1", result.ObjectTypeID)
	assert.Equal(t, 1, result.Matched)
	assert.Equal(t, map[string]int{"1": 1}, result.BranchCounts)
	assert.NotNil(t, result.Instance)
	assert.Equal(t, 1, result.Instance.BranchIndex)
	assert.NotNil(t, result.Instance.Action)
	assert.Equal(t, "高风险订单 o1", result.Instance.Action.Text)
}

func Test_buildRuleActionPreview_TextTemplateRendersInstanceProperties(t *testing.T) {
	preview := buildRuleActionPreview(&interfaces.RuleAction{
		Kind:     interfaces.RULE_ACTION_KIND_TEXT,
		Template: "金额 {{amount}}，订单 {{order_id}}",
	}, map[string]string{"amount": "amt"}, map[string]any{"amt": 1500.0, "order_id": "o1"})

	assert.NotNil(t, preview)
	assert.Equal(t, "金额 1500，订单 o1", preview.Text)
	assert.Empty(t, preview.Warnings)
}

func Test_buildRuleActionPreview_MissingPropertyKeepsPlaceholderAndWarns(t *testing.T) {
	preview := buildRuleActionPreview(&interfaces.RuleAction{
		Kind:     interfaces.RULE_ACTION_KIND_TEXT,
		Template: "订单 {{order_id}} 金额 {{amount}}",
	}, nil, map[string]any{"order_id": "o1"})

	assert.NotNil(t, preview)
	assert.Equal(t, "订单 o1 金额 {{amount}}", preview.Text)
	assert.Equal(t, []string{"amount"}, preview.Warnings)
}

func Test_buildRuleActionPreview_CreateObjectResolvesValues(t *testing.T) {
	preview := buildRuleActionPreview(&interfaces.RuleAction{
		Kind:         interfaces.RULE_ACTION_KIND_CREATE_OBJECT,
		ObjectTypeID: "ot2",
		Properties: []*interfaces.RuleActionPropertyValue{
			{Property: "level", Value: &interfaces.RuleActionValueSource{
				Kind: interfaces.RULE_ACTION_VALUE_SOURCE_CONST, Value: "high",
			}},
			{Property: "order_id", Value: &interfaces.RuleActionValueSource{
				Kind: interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY, Property: "order_id",
			}},
			{Property: "missing", Value: &interfaces.RuleActionValueSource{
				Kind: interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY, Property: "amount",
			}},
		},
	}, nil, map[string]any{"order_id": "o1"})

	assert.NotNil(t, preview)
	assert.Equal(t, "ot2", preview.ObjectTypeID)
	assert.Len(t, preview.Properties, 3)
	assert.Equal(t, "high", preview.Properties[0].Value)
	assert.Equal(t, "o1", preview.Properties[1].Value)
	assert.Nil(t, preview.Properties[2].Value)
	assert.Equal(t, []string{"amount"}, preview.Warnings)
}

func Test_buildRuleActionPreview_ExecuteOperationResolvesParameters(t *testing.T) {
	preview := buildRuleActionPreview(&interfaces.RuleAction{
		Kind:         interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION,
		TargetType:   interfaces.RULE_ACTION_TARGET_ACTION_TYPE,
		ActionTypeID: "at1",
		Parameters: []*interfaces.RuleActionParameterValue{
			{Name: "order_id", Value: &interfaces.RuleActionValueSource{
				Kind: interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY, Property: "order_id",
			}},
			{Name: "reason", Value: &interfaces.RuleActionValueSource{
				Kind: interfaces.RULE_ACTION_VALUE_SOURCE_CONST, Value: "金额超限",
			}},
		},
	}, nil, map[string]any{"order_id": "o1"})

	assert.NotNil(t, preview)
	assert.Equal(t, interfaces.RULE_ACTION_TARGET_ACTION_TYPE, preview.TargetType)
	assert.Equal(t, "at1", preview.ActionTypeID)
	assert.Len(t, preview.Parameters, 2)
	assert.Equal(t, "order_id", preview.Parameters[0].Name)
	assert.Equal(t, "o1", preview.Parameters[0].Value)
	assert.Equal(t, "金额超限", preview.Parameters[1].Value)
}

// A missing identity fails the whole run: a partial answer would let the caller believe every
// requested instance was evaluated.
func Test_RunRule_MissingIdentityFailsWholeRun(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-action"}).
		Return([]*interfaces.RuleDefinition{newRiskyOrderRule()}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	gomock.InOrder(
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil),
	)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	_, err := service.RunRule(context.Background(), "kn1", "rule-action", interfaces.RuleRunRequest{
		InstanceIdentities: []map[string]any{{"order_id": "o1"}, {"order_id": "missing"}},
	})

	assert.Error(t, err)
	assert.Equal(t, berrors.BknBackend_Rule_InstanceNotFound,
		err.(*rest.HTTPError).BaseError.ErrorCode)
}

func Test_RunRule_RejectsOversizedIdentityList(t *testing.T) {
	identities := make([]map[string]any, interfaces.RuleRunInstanceLimitMax+1)
	for index := range identities {
		identities[index] = map[string]any{"order_id": index}
	}

	service := &ruleService{}
	_, err := service.RunRule(context.Background(), "kn1", "rule-action", interfaces.RuleRunRequest{
		InstanceIdentities: identities,
	})

	assert.Error(t, err)
	assert.Equal(t, berrors.BknBackend_Rule_InvalidParameter,
		err.(*rest.HTTPError).BaseError.ErrorCode)
}
