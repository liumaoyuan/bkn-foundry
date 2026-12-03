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

func Test_runEvaluation_EnumBranchesFirstMatchWins(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	rule := &interfaces.RuleDefinition{
		RuleID:         "rule-enum",
		RuleName:       "风险分级",
		KNID:           "kn1",
		Branch:         "main",
		ObjectTypeID:   "ot1",
		Status:         interfaces.RULE_STATUS_ENABLED,
		ConclusionType: interfaces.RULE_CONCLUSION_TYPE_ENUM,
		EnumOptions: []*interfaces.RuleEnumOption{
			{Value: "high", Label: "高风险"},
			{Value: "medium", Label: "中风险"},
			{Value: "low", Label: "低风险"},
		},
		Branches: []*interfaces.RuleBranch{
			{
				Condition: &cond.CondCfg{Field: "amount", Operation: cond.OperationGt,
					ValueOptCfg: cond.ValueOptCfg{ValueFrom: cond.ValueFrom_Const, Value: 1000}},
				Result: "high",
			},
			{
				Condition: &cond.CondCfg{Field: "amount", Operation: cond.OperationGte,
					ValueOptCfg: cond.ValueOptCfg{ValueFrom: cond.ValueFrom_Const, Value: 500}},
				Result: "medium",
			},
		},
		DefaultResult: "low",
		RuleVersion:   1,
	}
	objectType := &interfaces.ObjectType{
		ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
			OTID:           "ot1",
			DataProperties: []*interfaces.DataProperty{{Name: "amount", Type: "double"}, {Name: "order_id", Type: "string"}},
			PrimaryKeys:    []string{"order_id"},
			DisplayKey:     "order_id",
			DataSource:     &interfaces.ResourceInfo{Type: interfaces.DATA_SOURCE_TYPE_RESOURCE, ID: "res1"},
		},
	}

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-enum"}).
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
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{
				{Source: map[string]any{"order_id": "o1", "amount": 1500}},
				{Source: map[string]any{"order_id": "o2", "amount": 600}},
			}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{
				{Source: map[string]any{"order_id": "o2", "amount": 600}},
				{Source: map[string]any{"order_id": "o3", "amount": 100}},
			}, nil),
	)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	evaluation, _, err := service.runEvaluation(context.Background(), "kn1", "main", "rule-enum", []map[string]any{{"order_id": "o1"}, {"order_id": "o2"}, {"order_id": "o3"}})

	assert.NoError(t, err)
	assert.Len(t, evaluation.instances, 3)
	assert.Equal(t, "o1", evaluation.instances[0].InstanceID)
	assert.Equal(t, "high", evaluation.instances[0].Result)
	assert.Equal(t, 0, evaluation.instances[0].BranchIndex)
	assert.Equal(t, "o2", evaluation.instances[1].InstanceID)
	assert.Equal(t, "medium", evaluation.instances[1].Result)
	assert.Equal(t, 1, evaluation.instances[1].BranchIndex)
	assert.Equal(t, "o3", evaluation.instances[2].InstanceID)
	assert.Equal(t, "low", evaluation.instances[2].Result)
	assert.Equal(t, -1, evaluation.instances[2].BranchIndex)
	assert.False(t, evaluation.instances[2].Matched)
}

func Test_runEvaluation_RejectsDisabledRule(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule1"}).
		Return([]*interfaces.RuleDefinition{{RuleID: "rule1", Status: interfaces.RULE_STATUS_DISABLED}}, nil)

	service := &ruleService{ra: ruleAccess}
	_, _, err := service.runEvaluation(context.Background(), "kn1", "main", "rule1", nil)
	assert.Error(t, err)
}

// An object type whose bound resource has no available local index cannot be evaluated, no matter
// what the retired per-object-type index column still holds.
func Test_runEvaluation_RequiresAvailableResourceIndex(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	rule := &interfaces.RuleDefinition{
		RuleID:         "rule1",
		KNID:           "kn1",
		Branch:         "main",
		ObjectTypeID:   "ot1",
		Status:         interfaces.RULE_STATUS_ENABLED,
		ConclusionType: interfaces.RULE_CONCLUSION_TYPE_ENUM,
		DefaultResult:  "unknown",
		RuleVersion:    1,
	}
	objectType := &interfaces.ObjectType{
		ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
			OTID:       "ot1",
			DataSource: &interfaces.ResourceInfo{Type: interfaces.DATA_SOURCE_TYPE_RESOURCE, ID: "res1"},
		},
		Status: &interfaces.ObjectTypeStatus{Index: "legacy-index"},
	}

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
	_, _, err := service.runEvaluation(context.Background(), "kn1", "main", "rule1", nil)

	assert.Error(t, err)
	assert.Equal(t, berrors.BknBackend_Rule_ObjectTypeIndexNotFound,
		err.(*rest.HTTPError).BaseError.ErrorCode)
}

func newRiskyOrderRule() *interfaces.RuleDefinition {
	return &interfaces.RuleDefinition{
		RuleID:         "rule-enum",
		RuleName:       "风险分级",
		KNID:           "kn1",
		Branch:         "main",
		ObjectTypeID:   "ot1",
		Status:         interfaces.RULE_STATUS_ENABLED,
		ConclusionType: interfaces.RULE_CONCLUSION_TYPE_ENUM,
		EnumOptions: []*interfaces.RuleEnumOption{
			{Value: "high", Label: "高风险"},
			{Value: "medium", Label: "中风险"},
			{Value: "low", Label: "低风险"},
		},
		Branches: []*interfaces.RuleBranch{
			{
				Condition: &cond.CondCfg{Field: "amount", Operation: cond.OperationGt,
					ValueOptCfg: cond.ValueOptCfg{ValueFrom: cond.ValueFrom_Const, Value: 1000}},
				Result: "high",
			},
			{
				Condition: &cond.CondCfg{Field: "amount", Operation: cond.OperationGte,
					ValueOptCfg: cond.ValueOptCfg{ValueFrom: cond.ValueFrom_Const, Value: 500}},
				Result: "medium",
			},
		},
		DefaultResult: "low",
		RuleVersion:   1,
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

	rule := newRiskyOrderRule()
	objectType := newRiskyOrderObjectType()

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-enum"}).
		Return([]*interfaces.RuleDefinition{rule}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{objectType}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	// The first branch matches, so no further query runs.
	openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
		Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	result, err := service.RunRule(context.Background(), "kn1", "rule-enum", interfaces.RuleRunRequest{
		InstanceIdentities: []map[string]any{{"order_id": "o1"}},
		IncludeSource:      true,
	})

	assert.NoError(t, err)
	assert.Equal(t, interfaces.RULE_RUN_MODE_SINGLE, result.Mode)
	assert.Equal(t, 1, result.Scanned)
	assert.Equal(t, 1, result.Matched)
	assert.Equal(t, map[string]int{"high": 1}, result.ResultCounts)
	assert.Equal(t, map[string]int{"0": 1}, result.BranchCounts)
	assert.NotNil(t, result.Instance)
	assert.Equal(t, "o1", result.Instance.InstanceID)
	assert.Equal(t, "high", result.Instance.Result)
	assert.Equal(t, 0, result.Instance.BranchIndex)
	assert.NotNil(t, result.Instance.Source)
}

func Test_RunRule_SingleInstanceFallsBackToDefaultBranch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	rule := newRiskyOrderRule()
	objectType := newRiskyOrderObjectType()

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-enum"}).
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
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 100}}}, nil),
	)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	result, err := service.RunRule(context.Background(), "kn1", "rule-enum", interfaces.RuleRunRequest{
		InstanceIdentities: []map[string]any{{"order_id": "o1"}},
	})

	assert.NoError(t, err)
	assert.Equal(t, 0, result.Matched)
	assert.Equal(t, map[string]int{"low": 1}, result.ResultCounts)
	assert.Equal(t, map[string]int{"-1": 1}, result.BranchCounts)
	assert.NotNil(t, result.Instance)
	assert.False(t, result.Instance.Matched)
	assert.Equal(t, "low", result.Instance.Result)
	assert.Equal(t, -1, result.Instance.BranchIndex)
	assert.Nil(t, result.Instance.Source)
}

func Test_RunRule_SingleInstanceNotFound(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-enum"}).
		Return([]*interfaces.RuleDefinition{newRiskyOrderRule()}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
		Return([]interfaces.Hit{}, nil).Times(3)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	_, err := service.RunRule(context.Background(), "kn1", "rule-enum", interfaces.RuleRunRequest{
		InstanceIdentities: []map[string]any{{"order_id": "missing"}},
	})

	assert.Error(t, err)
	assert.Equal(t, berrors.BknBackend_Rule_InstanceNotFound,
		err.(*rest.HTTPError).BaseError.ErrorCode)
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

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-enum"}).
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
		Return([]interfaces.Hit{}, nil).Times(3)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	_, _, _ = service.runEvaluation(context.Background(), "kn1", "main", "rule-enum",
		[]map[string]any{{"order_id": "o1"}})

	assert.Equal(t, "amount", rule.Branches[0].Condition.Field)
	assert.Equal(t, "amount", rule.Branches[1].Condition.Field)
}

func Test_buildRuleRunResult_TruncatesTraceAndKeepsFullCounts(t *testing.T) {
	rule := newRiskyOrderRule()
	evaluation := &ruleEvaluationContext{
		rule:      rule,
		indexName: "idx-ot1",
		instances: []*ruleInstanceResult{
			{InstanceID: "a", Matched: true, Result: "high", BranchIndex: 0},
			{InstanceID: "b", Matched: true, Result: "high", BranchIndex: 0},
			{InstanceID: "c", Matched: false, Result: "low", BranchIndex: -1},
		},
	}
	traceLimit := 1

	result := buildRuleRunResult(evaluation, interfaces.RuleRunRequest{TraceLimit: &traceLimit}, false)

	assert.Equal(t, interfaces.RULE_RUN_MODE_LIST, result.Mode)
	assert.Equal(t, 3, result.Scanned)
	assert.Equal(t, 2, result.Matched)
	assert.Equal(t, 3, result.TraceTotal)
	assert.True(t, result.TraceTruncated)
	assert.Len(t, result.Trace, 1)
	assert.Equal(t, "high", result.Trace[0].Result)
	assert.Equal(t, "高风险", result.Trace[0].ResultLabel)
	assert.Equal(t, map[string]int{"high": 2, "low": 1}, result.ResultCounts)
	assert.Equal(t, map[string]int{"0": 2, "-1": 1}, result.BranchCounts)
	assert.Nil(t, result.Instance)
}
func Test_RunRule_DeduplicatesRepeatedIdentities(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	vegaBackendAccess := mock.NewMockVegaBackendAccess(ctrl)

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-enum"}).
		Return([]*interfaces.RuleDefinition{newRiskyOrderRule()}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	// Two identical identities address one instance, so the first branch's single hit finishes
	// the run.
	openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
		Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1500}}}, nil).Times(1)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	result, err := service.RunRule(context.Background(), "kn1", "rule-enum", interfaces.RuleRunRequest{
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

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-enum"}).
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
			Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o2", "amount": 600}}}, nil),
	)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	result, err := service.RunRule(context.Background(), "kn1", "rule-enum", interfaces.RuleRunRequest{
		InstanceIdentities: []map[string]any{{"order_id": "o1"}, {"order_id": "o2"}},
	})

	assert.NoError(t, err)
	assert.Equal(t, interfaces.RULE_RUN_MODE_LIST, result.Mode)
	assert.Nil(t, result.Instance)
	assert.Equal(t, 2, result.Scanned)
	assert.Equal(t, 2, result.Matched)
	assert.Equal(t, map[string]int{"high": 1, "medium": 1}, result.ResultCounts)
	assert.Equal(t, map[string]int{"0": 1, "1": 1}, result.BranchCounts)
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

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-enum"}).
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
			Return([]interfaces.Hit{}, nil),
		openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
			Return([]interfaces.Hit{}, nil),
	)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess, vba: vegaBackendAccess}
	_, err := service.RunRule(context.Background(), "kn1", "rule-enum", interfaces.RuleRunRequest{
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
	_, err := service.RunRule(context.Background(), "kn1", "rule-enum", interfaces.RuleRunRequest{
		InstanceIdentities: identities,
	})

	assert.Error(t, err)
	assert.Equal(t, berrors.BknBackend_Rule_InvalidParameter,
		err.(*rest.HTTPError).BaseError.ErrorCode)
}
