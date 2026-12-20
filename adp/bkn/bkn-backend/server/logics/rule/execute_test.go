// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	mock "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
)

// ruleExecuteTestEnv wires the accesses ExecuteRule reads before it writes. Optional accesses stay
// nil until a test needs them, so a missing expectation means the code under test did not call it.
type ruleExecuteTestEnv struct {
	ruleAccess        *mock.MockRuleAccess
	objectTypeAccess  *mock.MockObjectTypeAccess
	openSearchAccess  *mock.MockOpenSearchAccess
	vegaBackendAccess *mock.MockVegaBackendAccess
	ata               *mock.MockActionTypeAccess
	aoa               *mock.MockAgentOperatorAccess
	aea               *mock.MockActionExecutionAccess
	ots               *mock.MockObjectTypeService
	ps                *mock.MockPermissionService
}

// newRuleExecuteTestEnv expects the rule, object type, resource and base/branch searches of one
// single-branch rule over ot1.
func newRuleExecuteTestEnv(t *testing.T, rule *interfaces.RuleDefinition,
	base, branch []interfaces.Hit) *ruleExecuteTestEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	env := &ruleExecuteTestEnv{
		ruleAccess:        mock.NewMockRuleAccess(ctrl),
		objectTypeAccess:  mock.NewMockObjectTypeAccess(ctrl),
		openSearchAccess:  mock.NewMockOpenSearchAccess(ctrl),
		vegaBackendAccess: mock.NewMockVegaBackendAccess(ctrl),
		ata:               mock.NewMockActionTypeAccess(ctrl),
		aoa:               mock.NewMockAgentOperatorAccess(ctrl),
		aea:               mock.NewMockActionExecutionAccess(ctrl),
		ots:               mock.NewMockObjectTypeService(ctrl),
		ps:                mock.NewMockPermissionService(ctrl),
	}
	env.ruleAccess.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{rule.RuleID}).
		Return([]*interfaces.RuleDefinition{rule}, nil)
	env.objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	env.vegaBackendAccess.EXPECT().GetResourceByID(gomock.Any(), "res1").
		Return(&interfaces.VegaResource{
			ID:               "res1",
			LocalIndexName:   "idx-ot1",
			LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	gomock.InOrder(
		env.openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).Return(base, nil),
		env.openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot1", gomock.Any()).Return(branch, nil),
	)
	return env
}

func (env *ruleExecuteTestEnv) service() *ruleService {
	return &ruleService{
		ra:  env.ruleAccess,
		ota: env.objectTypeAccess,
		osa: env.openSearchAccess,
		vba: env.vegaBackendAccess,
	}
}

func newSingleActionRule(action *interfaces.RuleAction) *interfaces.RuleDefinition {
	return &interfaces.RuleDefinition{
		RuleID:         "rule-exec",
		RuleName:       "执行测试",
		KNID:           "kn1",
		Branch:         "main",
		Status:         interfaces.RULE_STATUS_ENABLED,
		ConclusionType: interfaces.RULE_CONCLUSION_TYPE_ACTION,
		Branches: []*interfaces.RuleBranch{{
			ObjectTypeID: "ot1",
			Condition:    ruleLeaf("ot1", "amount", cond.OperationGt, 1000),
			Action:       action,
		}},
		RuleVersion: 3,
	}
}

func orderHit(orderID string, amount int) interfaces.Hit {
	return interfaces.Hit{Source: map[string]any{"order_id": orderID, "amount": amount}}
}

func Test_ExecuteRule_UpdatePropertyWritesSubject(t *testing.T) {
	rule := newSingleActionRule(&interfaces.RuleAction{
		Kind:               interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY,
		UpdateTargetTypeID: "ot1",
		Properties: []*interfaces.RuleActionPropertyValue{{
			Property: "amount",
			Value: &interfaces.RuleActionValueSource{
				Kind:  interfaces.RULE_ACTION_VALUE_SOURCE_CONST,
				Value: 2000,
			},
		}},
	})
	env := newRuleExecuteTestEnv(t, rule, []interfaces.Hit{orderHit("o1", 1500)}, []interfaces.Hit{orderHit("o1", 1500)})
	service := env.service()
	service.ots = env.ots
	env.ots.EXPECT().UpdateObjectInstanceProperties(gomock.Any(), "kn1", "main", "ot1", gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, _ string, _ string,
			request *interfaces.ObjectInstancePropertyUpdateRequest) (*interfaces.ObjectInstancePropertyUpdateResult, error) {
			assert.Equal(t, map[string]any{"order_id": "o1"}, request.PrimaryKeyValues)
			assert.Equal(t, map[string]any{"amount": 2000}, request.Properties)
			assert.Equal(t, map[string]any{"amount": 1500}, request.ExpectedCurrentValues)
			return &interfaces.ObjectInstancePropertyUpdateResult{InstanceID: "o1"}, nil
		})

	result, err := service.ExecuteRule(context.Background(), "kn1", "rule-exec", interfaces.RuleExecuteRequest{
		InstanceIdentities: []map[string]any{{"order_id": "o1"}},
	})

	require.NoError(t, err)
	assert.Equal(t, interfaces.RULE_RUN_MODE_SINGLE, result.Mode)
	assert.Equal(t, 1, result.Scanned)
	assert.Equal(t, 1, result.Matched)
	assert.Equal(t, 1, result.Succeeded)
	require.Len(t, result.Results, 1)
	action := result.Results[0].Action
	require.NotNil(t, action)
	assert.Equal(t, interfaces.RULE_EXECUTE_STATUS_SUCCEEDED, action.Status)
	assert.Equal(t, 1, action.UpdateTotal)
	require.Len(t, action.Updates, 1)
	assert.Equal(t, interfaces.RULE_EXECUTE_STATUS_SUCCEEDED, action.Updates[0].Status)
	require.Len(t, action.Updates[0].Properties, 1)
	assert.Equal(t, 1500, action.Updates[0].Properties[0].Previous)
	assert.Equal(t, 2000, action.Updates[0].Properties[0].Value)
}

func Test_ExecuteRule_UpdatePropertyPartialWhenValueUnresolved(t *testing.T) {
	rule := newSingleActionRule(&interfaces.RuleAction{
		Kind:               interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY,
		UpdateTargetTypeID: "ot1",
		Properties: []*interfaces.RuleActionPropertyValue{
			{
				Property: "amount",
				Value: &interfaces.RuleActionValueSource{
					Kind:  interfaces.RULE_ACTION_VALUE_SOURCE_CONST,
					Value: 3000,
				},
			},
			{
				Property: "missing",
				Value: &interfaces.RuleActionValueSource{
					Kind:     interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY,
					Property: "no_such_property",
				},
			},
		},
	})
	env := newRuleExecuteTestEnv(t, rule, []interfaces.Hit{orderHit("o1", 1500)}, []interfaces.Hit{orderHit("o1", 1500)})
	service := env.service()
	service.ots = env.ots
	env.ots.EXPECT().UpdateObjectInstanceProperties(gomock.Any(), "kn1", "main", "ot1", gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, _ string, _ string,
			request *interfaces.ObjectInstancePropertyUpdateRequest) (*interfaces.ObjectInstancePropertyUpdateResult, error) {
			// The unresolved property must not be written as null.
			assert.Equal(t, map[string]any{"amount": 3000}, request.Properties)
			return &interfaces.ObjectInstancePropertyUpdateResult{InstanceID: "o1"}, nil
		})

	result, err := service.ExecuteRule(context.Background(), "kn1", "rule-exec", interfaces.RuleExecuteRequest{
		InstanceIdentities: []map[string]any{{"order_id": "o1"}},
	})

	require.NoError(t, err)
	assert.Equal(t, 1, result.Partial)
	action := result.Results[0].Action
	require.NotNil(t, action)
	assert.Equal(t, interfaces.RULE_EXECUTE_STATUS_PARTIAL, action.Status)
	require.Len(t, action.Updates, 1)
	assert.Equal(t, interfaces.RULE_EXECUTE_STATUS_PARTIAL, action.Updates[0].Status)
	require.Len(t, action.Updates[0].Properties, 2)
	assert.Equal(t, "no_such_property", action.Updates[0].Properties[1].Warning)
}

func Test_ExecuteRule_TextActionIsSkipped(t *testing.T) {
	rule := newSingleActionRule(&interfaces.RuleAction{
		Kind:     interfaces.RULE_ACTION_KIND_TEXT,
		Template: "高风险订单 {{order_id}}",
	})
	env := newRuleExecuteTestEnv(t, rule, []interfaces.Hit{orderHit("o1", 1500)}, []interfaces.Hit{orderHit("o1", 1500)})

	result, err := env.service().ExecuteRule(context.Background(), "kn1", "rule-exec",
		interfaces.RuleExecuteRequest{InstanceIdentities: []map[string]any{{"order_id": "o1"}}})

	require.NoError(t, err)
	assert.Equal(t, 1, result.Skipped)
	assert.Equal(t, 0, result.Succeeded)
	action := result.Results[0].Action
	require.NotNil(t, action)
	assert.Equal(t, interfaces.RULE_EXECUTE_STATUS_SKIPPED, action.Status)
}

func Test_ExecuteRule_CreateObjectCreatesInstance(t *testing.T) {
	rule := newSingleActionRule(&interfaces.RuleAction{
		Kind:         interfaces.RULE_ACTION_KIND_CREATE_OBJECT,
		ObjectTypeID: "ot2",
		Properties: []*interfaces.RuleActionPropertyValue{{
			Property: "order_id",
			Value: &interfaces.RuleActionValueSource{
				Kind:     interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY,
				Property: "order_id",
			},
		}},
	})
	env := newRuleExecuteTestEnv(t, rule, []interfaces.Hit{orderHit("o1", 1500)}, []interfaces.Hit{orderHit("o1", 1500)})
	service := env.service()
	service.ots = env.ots
	env.ots.EXPECT().CreateObjectInstance(gomock.Any(), "kn1", "main", "ot2", gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, _ string, _ string,
			request *interfaces.ObjectInstanceCreateRequest) (*interfaces.ObjectInstanceCreateResult, error) {
			assert.Equal(t, map[string]any{"order_id": "o1"}, request.Properties)
			return &interfaces.ObjectInstanceCreateResult{
				InstanceID:       "doc-1",
				PrimaryKeyValues: map[string]any{"order_id": "o1"},
			}, nil
		})

	result, err := service.ExecuteRule(context.Background(), "kn1", "rule-exec",
		interfaces.RuleExecuteRequest{InstanceIdentities: []map[string]any{{"order_id": "o1"}}})

	require.NoError(t, err)
	assert.Equal(t, 1, result.Succeeded)
	action := result.Results[0].Action
	require.NotNil(t, action)
	assert.Equal(t, interfaces.RULE_EXECUTE_STATUS_SUCCEEDED, action.Status)
	require.NotNil(t, action.Created)
	assert.Equal(t, "doc-1", action.Created.InstanceID)
	assert.Equal(t, "ot2", action.Created.ObjectTypeID)
}

func Test_ExecuteRule_CreateObjectFailureIsReported(t *testing.T) {
	rule := newSingleActionRule(&interfaces.RuleAction{
		Kind:         interfaces.RULE_ACTION_KIND_CREATE_OBJECT,
		ObjectTypeID: "ot2",
		Properties: []*interfaces.RuleActionPropertyValue{{
			Property: "order_id",
			Value: &interfaces.RuleActionValueSource{
				Kind:     interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY,
				Property: "order_id",
			},
		}},
	})
	env := newRuleExecuteTestEnv(t, rule, []interfaces.Hit{orderHit("o1", 1500)}, []interfaces.Hit{orderHit("o1", 1500)})
	service := env.service()
	service.ots = env.ots
	env.ots.EXPECT().CreateObjectInstance(gomock.Any(), "kn1", "main", "ot2", gomock.Any()).
		Return(nil, errors.New("primary key already exists"))

	result, err := service.ExecuteRule(context.Background(), "kn1", "rule-exec",
		interfaces.RuleExecuteRequest{InstanceIdentities: []map[string]any{{"order_id": "o1"}}})

	require.NoError(t, err)
	assert.Equal(t, 1, result.Failed)
	action := result.Results[0].Action
	require.NotNil(t, action)
	assert.Equal(t, interfaces.RULE_EXECUTE_STATUS_FAILED, action.Status)
	assert.Contains(t, action.Error, "primary key already exists")
}

func Test_ExecuteRule_ActionTypeExecutionIsAccepted(t *testing.T) {
	rule := newSingleActionRule(&interfaces.RuleAction{
		Kind:         interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION,
		ActionTypeID: "at1",
		Parameters: []*interfaces.RuleActionParameterValue{{
			Name: "reason",
			Value: &interfaces.RuleActionValueSource{
				Kind:  interfaces.RULE_ACTION_VALUE_SOURCE_CONST,
				Value: "risk",
			},
		}},
	})
	env := newRuleExecuteTestEnv(t, rule, []interfaces.Hit{orderHit("o1", 1500)}, []interfaces.Hit{orderHit("o1", 1500)})
	service := env.service()
	service.ata = env.ata
	service.aea = env.aea
	env.ata.EXPECT().GetActionTypesByIDs(gomock.Any(), "kn1", "main", []string{"at1"}).
		Return([]*interfaces.ActionType{{}}, nil)
	env.aea.EXPECT().ExecuteAction(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, request interfaces.ActionExecutionRequest) (*interfaces.ActionExecutionResult, error) {
			assert.Equal(t, "kn1", request.KNID)
			assert.Equal(t, "at1", request.ActionTypeID)
			assert.Equal(t, interfaces.RULE_EXECUTE_TRIGGER_TYPE, request.TriggerType)
			assert.Equal(t, []map[string]any{{"order_id": "o1"}}, request.InstanceIdentities)
			assert.Equal(t, map[string]any{"reason": "risk"}, request.DynamicParams)
			return &interfaces.ActionExecutionResult{ExecutionID: "exec-1"}, nil
		})

	result, err := service.ExecuteRule(context.Background(), "kn1", "rule-exec",
		interfaces.RuleExecuteRequest{InstanceIdentities: []map[string]any{{"order_id": "o1"}}})

	require.NoError(t, err)
	assert.Equal(t, 1, result.Accepted)
	action := result.Results[0].Action
	require.NotNil(t, action)
	assert.Equal(t, interfaces.RULE_EXECUTE_STATUS_ACCEPTED, action.Status)
	assert.Equal(t, "exec-1", action.ExecutionID)
}

func Test_ExecuteRule_FunctionExitCodeFails(t *testing.T) {
	rule := newSingleActionRule(&interfaces.RuleAction{
		Kind:       interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION,
		TargetType: interfaces.RULE_ACTION_TARGET_FUNCTION,
		Function:   &interfaces.RuleActionFunctionRef{BoxID: "box1", ToolID: "tool1"},
		Parameters: []*interfaces.RuleActionParameterValue{{Name: "reason", Value: &interfaces.RuleActionValueSource{Kind: interfaces.RULE_ACTION_VALUE_SOURCE_CONST, Value: "risk"}}},
	})
	env := newRuleExecuteTestEnv(t, rule, []interfaces.Hit{orderHit("o1", 1500)}, []interfaces.Hit{orderHit("o1", 1500)})
	service := env.service()
	service.aoa = env.aoa
	env.aoa.EXPECT().GetToolByID(gomock.Any(), "box1", "tool1").Return(nil)
	env.aoa.EXPECT().ExecuteTool(gomock.Any(), "box1", "tool1", gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, _ string,
			request interfaces.ToolExecutionRequest) (any, error) {
			assert.Equal(t, map[string]any{"reason": "risk"}, request.Body)
			assert.EqualValues(t, ruleFunctionExecutionTimeoutSeconds, request.Timeout)
			return map[string]any{"exit_code": 1}, nil
		})

	result, err := service.ExecuteRule(context.Background(), "kn1", "rule-exec",
		interfaces.RuleExecuteRequest{InstanceIdentities: []map[string]any{{"order_id": "o1"}}})

	require.NoError(t, err)
	assert.Equal(t, 1, result.Failed)
	action := result.Results[0].Action
	require.NotNil(t, action)
	assert.Equal(t, interfaces.RULE_EXECUTE_STATUS_FAILED, action.Status)
	assert.Equal(t, "function exited with code 1", action.Error)
}

func Test_ExecuteRule_FunctionSucceeds(t *testing.T) {
	rule := newSingleActionRule(&interfaces.RuleAction{
		Kind:       interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION,
		TargetType: interfaces.RULE_ACTION_TARGET_FUNCTION,
		Function:   &interfaces.RuleActionFunctionRef{BoxID: "box1", ToolID: "tool1"},
		Parameters: []*interfaces.RuleActionParameterValue{{Name: "reason", Value: &interfaces.RuleActionValueSource{Kind: interfaces.RULE_ACTION_VALUE_SOURCE_CONST, Value: "risk"}}},
	})
	env := newRuleExecuteTestEnv(t, rule, []interfaces.Hit{orderHit("o1", 1500)}, []interfaces.Hit{orderHit("o1", 1500)})
	service := env.service()
	service.aoa = env.aoa
	env.aoa.EXPECT().GetToolByID(gomock.Any(), "box1", "tool1").Return(nil)
	env.aoa.EXPECT().ExecuteTool(gomock.Any(), "box1", "tool1", gomock.Any()).
		Return(map[string]any{"exit_code": 0}, nil)

	result, err := service.ExecuteRule(context.Background(), "kn1", "rule-exec",
		interfaces.RuleExecuteRequest{InstanceIdentities: []map[string]any{{"order_id": "o1"}}})

	require.NoError(t, err)
	assert.Equal(t, 1, result.Succeeded)
	assert.Equal(t, interfaces.RULE_EXECUTE_STATUS_SUCCEEDED, result.Results[0].Action.Status)
}

func Test_ExecuteRule_MissingInstanceReturnsNotFound(t *testing.T) {
	rule := newSingleActionRule(&interfaces.RuleAction{
		Kind:     interfaces.RULE_ACTION_KIND_TEXT,
		Template: "高风险订单 {{order_id}}",
	})
	// o2 does not exist, so the base query returns only o1.
	env := newRuleExecuteTestEnv(t, rule, []interfaces.Hit{orderHit("o1", 1500)}, []interfaces.Hit{orderHit("o1", 1500)})

	_, err := env.service().ExecuteRule(context.Background(), "kn1", "rule-exec", interfaces.RuleExecuteRequest{
		InstanceIdentities: []map[string]any{{"order_id": "o1"}, {"order_id": "o2"}},
	})

	require.Error(t, err)
	var httpErr *rest.HTTPError
	require.ErrorAs(t, err, &httpErr)
	assert.Equal(t, http.StatusNotFound, httpErr.HTTPCode)
}

func Test_ExecuteRule_PermissionDeniedStopsBeforeWrites(t *testing.T) {
	rule := newSingleActionRule(&interfaces.RuleAction{
		Kind:               interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY,
		UpdateTargetTypeID: "ot1",
		Properties: []*interfaces.RuleActionPropertyValue{{
			Property: "amount",
			Value:    &interfaces.RuleActionValueSource{Kind: interfaces.RULE_ACTION_VALUE_SOURCE_CONST, Value: 2000},
		}},
	})
	env := newRuleExecuteTestEnv(t, rule, []interfaces.Hit{orderHit("o1", 1500)}, []interfaces.Hit{orderHit("o1", 1500)})
	service := env.service()
	service.ots = env.ots
	service.ps = env.ps
	gomock.InOrder(
		env.ps.EXPECT().CheckPermission(gomock.Any(), interfaces.PermissionResource{
			Type: interfaces.RESOURCE_TYPE_KN,
			ID:   "kn1",
		}, []string{interfaces.OPERATION_TYPE_MODIFY}).Return(nil),
		env.ps.EXPECT().CheckPermission(gomock.Any(), gomock.Any(),
			[]string{interfaces.OPERATION_TYPE_MODIFY}).Return(errors.New("no modify permission")),
	)

	// No UpdateObjectInstanceProperties expectation: a write here fails the test.
	_, err := service.ExecuteRule(context.Background(), "kn1", "rule-exec",
		interfaces.RuleExecuteRequest{InstanceIdentities: []map[string]any{{"order_id": "o1"}}})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "no modify permission")
}

func TestExecuteRuleUsesDeletedInstanceSnapshot(t *testing.T) {
	ctrl := gomock.NewController(t)
	ra := mock.NewMockRuleAccess(ctrl)
	ota := mock.NewMockObjectTypeAccess(ctrl)
	ots := mock.NewMockObjectTypeService(ctrl)
	// No search or resource access is wired. A reused primary key must never be queried.
	service := &ruleService{ra: ra, ota: ota, ots: ots}
	rule := newSingleActionRule(&interfaces.RuleAction{
		Kind:         interfaces.RULE_ACTION_KIND_CREATE_OBJECT,
		ObjectTypeID: "ot2",
		Properties: []*interfaces.RuleActionPropertyValue{{
			Property: "order_id",
			Value: &interfaces.RuleActionValueSource{
				Kind:     interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY,
				Property: "order_id",
			},
		}},
	})
	rule.Branches[0].TriggerEvent = interfaces.RULE_TRIGGER_EVENT_DELETE
	ra.EXPECT().GetRulesByIDs(gomock.Any(), "kn1", "main", []string{rule.RuleID}).
		Return([]*interfaces.RuleDefinition{rule}, nil)
	ota.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	ots.EXPECT().CreateObjectInstance(gomock.Any(), "kn1", "main", "ot2", &interfaces.ObjectInstanceCreateRequest{
		Branch: "main", Properties: map[string]any{"order_id": "o1"},
	}).Return(&interfaces.ObjectInstanceCreateResult{InstanceID: "new"}, nil)

	result, err := service.ExecuteRule(context.Background(), "kn1", rule.RuleID, interfaces.RuleExecuteRequest{
		ObjectTypeID:       "ot1",
		InstanceIdentities: []map[string]any{{"order_id": "o1"}},
		DeletedSnapshot:    map[string]any{"order_id": "o1", "amount": 1500},
	})
	require.NoError(t, err)
	require.Equal(t, 1, result.Succeeded)
}
