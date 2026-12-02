// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"

	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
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

func Test_renderRuleTemplate(t *testing.T) {
	source := map[string]any{"amt": 1200, "order_name": "订单一"}
	mapping := map[string]string{"amount": "amt"}

	assert.Equal(t, "订单一 金额 1200 超限", renderRuleTemplate("{{order_name}} 金额 {{ amount }} 超限", source, mapping, ""))
	assert.Equal(t, "默认标题", renderRuleTemplate("", source, mapping, "默认标题"))
	assert.Equal(t, "缺失：", renderRuleTemplate("缺失：{{missing}}", source, mapping, ""))
}

func Test_runEvaluation_HappyPath(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)

	rule := &interfaces.RuleDefinition{
		RuleID:       "rule1",
		RuleName:     "金额超限",
		KNID:         "kn1",
		Branch:       "main",
		ObjectTypeID: "ot1",
		Status:       interfaces.RULE_STATUS_ENABLED,
		Level:        "high",
		RuleVersion:  1,
		Condition: &cond.CondCfg{
			Field:       "amount",
			Operation:   cond.OperationGt,
			ValueOptCfg: cond.ValueOptCfg{ValueFrom: cond.ValueFrom_Const, Value: 1000},
		},
	}
	objectType := &interfaces.ObjectType{
		ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
			OTID: "ot1",
			DataProperties: []*interfaces.DataProperty{
				{Name: "amount", Type: "double"},
			},
			PrimaryKeys: []string{"order_id"},
			DisplayKey:  "order_id",
		},
		Status: &interfaces.ObjectTypeStatus{Index: "idx-ot1", DocCount: 10},
	}
	objectType.DataProperties = append(objectType.DataProperties, &interfaces.DataProperty{Name: "order_id", Type: "string"})

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule1"}).
		Return([]*interfaces.RuleDefinition{rule}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{objectType}, nil)
	openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).
		Return([]interfaces.Hit{{Source: map[string]any{"order_id": "o1", "amount": 1200}}}, nil)

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess}
	evaluation, err := service.runEvaluation(context.Background(), "kn1", "main", "rule1", 0)

	assert.NoError(t, err)
	assert.Equal(t, "idx-ot1", evaluation.indexName)
	assert.Equal(t, 10, evaluation.scanned)
	assert.Len(t, evaluation.instances, 1)
	trace := buildRuleTrace(evaluation.instances)
	assert.Len(t, trace, 1)
	assert.Equal(t, "o1", trace[0].InstanceID)
	assert.True(t, trace[0].Matched)
}

func Test_runEvaluation_EnumBranchesFirstMatchWins(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ruleAccess := mock.NewMockRuleAccess(ctrl)
	objectTypeAccess := mock.NewMockObjectTypeAccess(ctrl)
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)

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
		},
		Status: &interfaces.ObjectTypeStatus{Index: "idx-ot1", DocCount: 10},
	}

	ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{"rule-enum"}).
		Return([]*interfaces.RuleDefinition{rule}, nil)
	objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{objectType}, nil)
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

	service := &ruleService{ra: ruleAccess, ota: objectTypeAccess, osa: openSearchAccess}
	evaluation, err := service.runEvaluation(context.Background(), "kn1", "main", "rule-enum", 0)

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
	_, err := service.runEvaluation(context.Background(), "kn1", "main", "rule1", 0)
	assert.Error(t, err)
}
