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

func fixedOrderAction(id string) *interfaces.RuleAction {
	return &interfaces.RuleAction{
		Kind: interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION,
		TargetType: interfaces.RULE_ACTION_TARGET_ACTION_TYPE,
		ActionTypeID: id,
		Parameters: []*interfaces.RuleActionParameterValue{{
			Name: "order_id",
			Value: &interfaces.RuleActionValueSource{Kind: interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY, Property: "order_id"},
		}},
	}
}

func fixedOrderUpdate() *interfaces.RuleAction {
	action := fixedOrderAction(updateInstance + ":ot1")
	action.Parameters = append(action.Parameters, &interfaces.RuleActionParameterValue{
		Name: "amount", Value: &interfaces.RuleActionValueSource{Kind: interfaces.RULE_ACTION_VALUE_SOURCE_CONST, Value: 2000},
	})
	return action
}

func TestExecuteFixedInstanceAction(t *testing.T) {
	for _, op := range []string{createInstance, deleteInstance, updateInstance} {
		t.Run(op, func(t *testing.T) {
			action := fixedOrderAction(op + ":ot1")
			if op == updateInstance {
				action = fixedOrderUpdate()
			}
			hits := []interfaces.Hit{orderHit("o1", 1500)}
			env := newRuleExecuteTestEnv(t, newSingleActionRule(action), hits, hits)
			env.objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
				Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
			service := env.service()
			service.ots = env.ots
			keys := map[string]any{"order_id": "o1"}
			switch op {
			case createInstance:
				env.ots.EXPECT().CreateObjectInstance(gomock.Any(), "kn1", "main", "ot1",
					&interfaces.ObjectInstanceCreateRequest{Branch: "main", Properties: keys}).
					Return(&interfaces.ObjectInstanceCreateResult{InstanceID: "new"}, nil)
			case deleteInstance:
				env.ots.EXPECT().DeleteObjectInstance(gomock.Any(), "kn1", "main", "ot1",
					&interfaces.ObjectInstanceDeleteRequest{Branch: "main", PrimaryKeyValues: keys}).
					Return(&interfaces.ObjectInstanceDeleteResult{}, nil)
			case updateInstance:
				env.ots.EXPECT().UpdateObjectInstanceProperties(gomock.Any(), "kn1", "main", "ot1",
					&interfaces.ObjectInstancePropertyUpdateRequest{Branch: "main", PrimaryKeyValues: keys, Properties: map[string]any{"amount": 2000}, ExpectedCurrentValues: map[string]any{"amount": 1500}}).
					Return(&interfaces.ObjectInstancePropertyUpdateResult{}, nil)
			}
			result, err := service.ExecuteRule(context.Background(), "kn1", "rule-exec",
				interfaces.RuleExecuteRequest{InstanceIdentities: []map[string]any{keys}})
			require.NoError(t, err)
			require.Equal(t, 1, result.Succeeded)
			assert.Equal(t, action.ActionTypeID, result.Results[0].Action.ActionTypeID)
		})
	}
}

func TestFixedSchemaRejectsLegacyAndInvalidMappings(t *testing.T) {
	cache := newRuleValidationCache()
	cache.objectTypes["ot1"] = newRiskyOrderObjectType()
	service := &ruleService{}
	require.Len(t, FixedActions([]*interfaces.ObjectType{cache.objectTypes["ot1"]}), 6)
	for _, a := range []*interfaces.RuleAction{
		{Kind: interfaces.RULE_ACTION_KIND_TEXT},
		{Kind: interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION, TargetType: interfaces.RULE_ACTION_TARGET_FUNCTION, ActionTypeID: deleteInstance + ":ot1"},
		fixedOrderAction("custom"),
		fixedOrderAction(updateInstance + ":ot1"),
		{Kind: interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION, ActionTypeID: deleteInstance + ":ot1"},
	} {
		_, err := service.resolveFixedAction(context.Background(), "kn1", "main", a, cache)
		require.Error(t, err)
	}
}

func TestBranchActionInputsUsePropertiesOutsideConditions(t *testing.T) {
	cache := newRuleValidationCache()
	order := newRiskyOrderObjectType()
	order.DataProperties = append(order.DataProperties, &interfaces.DataProperty{Name: "discount", Type: "double"})
	cache.objectTypes["ot1"] = order
	cache.objectTypes["invoice"] = &interfaces.ObjectType{ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
		OTID: "invoice", DataProperties: []*interfaces.DataProperty{
			{Name: "status", Type: "string"}, {Name: "total", Type: "double"},
		},
	}}
	cache.relations["invoices"] = &interfaces.RelationType{RelationTypeWithKeyField: interfaces.RelationTypeWithKeyField{
		RTID: "invoices", Type: interfaces.RELATION_TYPE_DIRECT, SourceObjectTypeID: "ot1", TargetObjectTypeID: "invoice",
	}}
	action := fixedOrderUpdate()
	source := &interfaces.RuleActionValueSource{
		Kind: interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY, Property: "discount",
	}
	action.Parameters[1].Value = source
	rule := newSingleActionRule(action)
	service := &ruleService{}
	validate := func() error {
		return service.validateRuleActionReferences(context.Background(), "kn1", "main", rule, cache)
	}
	require.NoError(t, validate())
	source.Property = "total"
	require.Error(t, validate(), "an invoice field is not a subject field")
	source.Scope = &interfaces.RuleScope{ObjectTypeID: "invoice", RelationTypeID: "invoices", RelationDirection: "forward"}
	require.Error(t, validate(), "a cached object type must not expose unrelated instances")

	related := ruleLeaf("invoice", "status", "==", "open")
	related.RelationTypeID, related.RelationDirection = "invoices", "forward"
	branch := rule.Branches[0]
	branch.Condition = &interfaces.RuleCondition{
		Operation: "and", SubConds: []*interfaces.RuleCondition{branch.Condition, related},
	}
	require.NoError(t, validate())
	source.Scope.RelationDirection = "backward"
	require.Error(t, validate())
	source.Scope.RelationDirection = "forward"
	source.Property = "discount"
	require.Error(t, validate(), "a subject field is not an invoice field")
	source.Scope = &interfaces.RuleScope{ObjectTypeID: "ot1"}
	require.Error(t, validate(), "subject property sources must omit scope")
}

func TestBranchActionInputsUseOnlyTheSelectedPath(t *testing.T) {
	scope := interfaces.RuleScope{ObjectTypeID: "invoice", RelationTypeID: "invoices", RelationDirection: "forward"}
	source := &interfaces.RuleActionValueSource{
		Kind: interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY, Property: "amount", Scope: &scope,
	}
	witnesses := map[string]map[string]*ruleRelatedInstance{
		scope.Key(): {"one": {
			ObjectTypeID: "invoice", Mapping: map[string]string{"amount": "total"},
			Source: map[string]any{"total": 200},
		}},
	}
	subject := map[string]any{"amount": 100}
	action := fixedOrderUpdate()
	action.Parameters[1].Value = source
	preview := buildRuleActionPreviewWithWitnesses(action, nil, subject, witnesses, nil)
	require.Equal(t, 200, preview.Parameters[1].Value)
	value, warning := resolveBranchActionValue(source, subject, nil, witnesses, nil)
	require.Empty(t, warning)
	require.Equal(t, 200, value)
	witnesses[scope.Key()]["two"] = &ruleRelatedInstance{ObjectTypeID: "invoice"}
	_, warning = resolveBranchActionValue(source, subject, nil, witnesses, nil)
	require.NotEmpty(t, warning)
	_, warning = resolveBranchActionValue(source, subject, nil, nil, nil)
	require.NotEmpty(t, warning)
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
	rule := newSingleActionRule(fixedOrderUpdate())
	env := newRuleExecuteTestEnv(t, rule, []interfaces.Hit{orderHit("o1", 1500)}, []interfaces.Hit{orderHit("o1", 1500)})
	env.objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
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
	rule := newSingleActionRule(fixedOrderAction(createInstance + ":ot2"))
	target := newRiskyOrderObjectType()
	target.OTID = "ot2"
	ota.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot2"}).
		Return([]*interfaces.ObjectType{target}, nil)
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

type recordingModelWriter struct {
	object *interfaces.ObjectType
	relation *interfaces.RelationType
}

func (w *recordingModelWriter) CreateActionObjectType(_ context.Context, ot *interfaces.ObjectType) error {
	w.object = ot
	return nil
}

func (w *recordingModelWriter) CreateActionRelationType(_ context.Context, rt *interfaces.RelationType) error {
	w.relation = rt
	return nil
}

func TestManagedCatalogDoesNotChangeOrdinaryModelActions(t *testing.T) {
	for _, action := range FixedActions(nil) {
		managed := managedModelAction(action)
		for n, p := range action.Parameters {
			if p.Name == "primary_keys" || p.Name == "display_key" || p.Name == "mapping_rules" {
				require.True(t, p.Required)
				require.False(t, managed.Parameters[n].Required)
			}
		}
		if action.ID == createRelationType {
			require.Len(t, managed.Parameters, len(action.Parameters)+1)
			require.Equal(t, "reference_side", managed.Parameters[len(action.Parameters)].Name)
		}
	}
}

func TestGlobalActionsUseRuleNetworkAndBranch(t *testing.T) {
	writer := &recordingModelWriter{}
	rs := &ruleService{modelWriter: writer}
	result := &interfaces.RuleActionExecution{}
	for _, schema := range FixedActions(nil) {
		switch schema.ID {
		case createObjectType:
			err := rs.executeFixed(context.Background(), "kn1", "branch1", &schema, map[string]any{
				"id": "customer", "name": "Customer", "primary_keys": `["id"]`, "display_key": "id",
				"data_properties": `[{"name":"id","display_name":"ID","type":"string"}]`,
			}, nil, result)
			require.NoError(t, err)
			require.NotNil(t, writer.object)
			assert.Equal(t, "kn1", writer.object.KNID)
			assert.Equal(t, "branch1", writer.object.Branch)
			assert.Equal(t, []string{"id"}, writer.object.PrimaryKeys)
		case createRelationType:
			err := rs.executeFixed(context.Background(), "kn1", "branch1", &schema, map[string]any{
				"id": "buyer", "name": "Buyer", "source_object_type_id": "order",
				"target_object_type_id": "customer", "type": "direct",
				"mapping_rules": `[{"source_property":{"name":"buyer_id"},"target_property":{"name":"id"}}]`,
			}, nil, result)
			require.NoError(t, err)
			require.NotNil(t, writer.relation)
			assert.Equal(t, "kn1", writer.relation.KNID)
			assert.Equal(t, "branch1", writer.relation.Branch)
			assert.Equal(t, "buyer", writer.relation.RTID)
		}
	}
}

func testLinkMapping(from, to string) interfaces.Mapping {
	return interfaces.Mapping{
		SourceProp: interfaces.SimpleProperty{Name: from}, TargetProp: interfaces.SimpleProperty{Name: to},
	}
}

func TestDirectLinkReplacesMappedValueAndProtectsKeys(t *testing.T) {
	ctx := context.Background()
	source := &linkEndpoint{model: newRiskyOrderObjectType(), values: map[string]any{"buyer_id": "old"}}
	target := &linkEndpoint{model: newRiskyOrderObjectType(), values: map[string]any{"order_id": "new"}}
	plan := &relationPlan{left: []interfaces.Mapping{testLinkMapping("buyer_id", "order_id")}}
	owner, patch, expected, err := directLinkPatch(ctx, plan, source, target)
	require.NoError(t, err)
	require.Same(t, source, owner)
	assert.Equal(t, map[string]any{"buyer_id": "new"}, patch)
	assert.Equal(t, map[string]any{"buyer_id": "old"}, expected)
	plan.side = "target"
	_, _, _, err = directLinkPatch(ctx, plan, source, target)
	require.Error(t, err)
	source.values["buyer_id"] = "new"
	owner, _, _, err = directLinkPatch(ctx, plan, source, target)
	require.NoError(t, err)
	assert.Nil(t, owner)
}

func TestDirectLinkRequiresDirectionForTwoPopulatedNonKeys(t *testing.T) {
	source := &linkEndpoint{model: newRiskyOrderObjectType(), values: map[string]any{"code": "a"}}
	target := &linkEndpoint{model: newRiskyOrderObjectType(), values: map[string]any{"ref": "b"}}
	plan := &relationPlan{left: []interfaces.Mapping{testLinkMapping("code", "ref")}}
	_, _, _, err := directLinkPatch(context.Background(), plan, source, target)
	require.Error(t, err)
	plan.side = "target"
	owner, patch, _, err := directLinkPatch(context.Background(), plan, source, target)
	require.NoError(t, err)
	require.Same(t, target, owner)
	assert.Equal(t, map[string]any{"ref": "a"}, patch)
}

func TestIndirectLinkInsertsOnlyMissingRows(t *testing.T) {
	ctx := context.Background()
	vega := mock.NewMockVegaBackendAccess(gomock.NewController(t))
	rs := &ruleService{vba: vega}
	plan := &relationPlan{
		resource: "bridge",
		left: []interfaces.Mapping{testLinkMapping("order_id", "order_ref")},
		right: []interfaces.Mapping{testLinkMapping("buyer_ref", "customer_id")},
	}
	source := &linkEndpoint{values: map[string]any{"order_id": "o1"}}
	target := &linkEndpoint{values: map[string]any{"customer_id": "c1"}}
	row := map[string]any{"order_ref": "o1", "buyer_ref": "c1"}
	vega.EXPECT().GetResourceSchema(ctx, "bridge", interfaces.OPERATION_TYPE_QUERY_DATA).
		Return(&interfaces.VegaResource{Category: "table"}, nil).Times(2)
	vega.EXPECT().QueryResourceDataAs(ctx, gomock.Any(), "bridge", gomock.Any()).
		Return(&interfaces.DatasetQueryResponse{}, nil)
	vega.EXPECT().CreateTableRow(ctx, "bridge", &interfaces.TableRowCreateRequest{Values: row}).
		Return(&interfaces.TableRowWriteResult{}, nil)
	require.NoError(t, rs.insertLinkRow(ctx, plan, source, target))
	vega.EXPECT().QueryResourceDataAs(ctx, gomock.Any(), "bridge", gomock.Any()).
		Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{row}}, nil)
	require.NoError(t, rs.insertLinkRow(ctx, plan, source, target))
}

func TestBranchInstanceResolvesCompositeKeys(t *testing.T) {
	keys := map[string]any{"org": "acme", "id": "42"}
	value := &interfaces.RuleActionValueSource{
		Kind: interfaces.RULE_ACTION_VALUE_SOURCE_BRANCH_INSTANCE,
		Scope: &interfaces.RuleScope{ObjectTypeID: "order"},
	}
	got, warning := resolveBranchActionValue(value, nil, nil, nil, keys)
	require.Empty(t, warning)
	assert.Equal(t, keys, got)
	value.Scope.RelationTypeID = "orders"
	value.Scope.RelationDirection = "forward"
	_, warning = resolveBranchActionValue(value, nil, nil, nil, keys)
	assert.NotEmpty(t, warning)
}

func TestRelationActionUpdatesTheExistingSourceThroughObjectService(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	vega := mock.NewMockVegaBackendAccess(ctrl)
	ots := mock.NewMockObjectTypeService(ctrl)
	ps := mock.NewMockPermissionService(ctrl)
	rs := &ruleService{vba: vega, ots: ots, ps: ps}
	order := newRiskyOrderObjectType()
	order.DataProperties = append(order.DataProperties, &interfaces.DataProperty{Name: "buyer_id", Type: "string"})
	buyer := &interfaces.ObjectType{ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
		OTID: "customer", PrimaryKeys: []string{"id"}, DataProperties: []*interfaces.DataProperty{{Name: "id", Type: "string"}},
		DataSource: &interfaces.ResourceInfo{ID: "customers"},
	}}
	cache := newRuleValidationCache()
	cache.objectTypes["ot1"], cache.objectTypes["customer"] = order, buyer
	cache.relations["buyer"] = &interfaces.RelationType{RelationTypeWithKeyField: interfaces.RelationTypeWithKeyField{
		RTID: "buyer", Type: interfaces.RELATION_TYPE_DIRECT, SourceObjectTypeID: "ot1", TargetObjectTypeID: "customer",
		MappingRules: []interfaces.Mapping{testLinkMapping("buyer_id", "id")},
	}}
	action := &interfaces.RuleAction{
		Kind: interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION, ActionTypeID: createRelationInstance,
		Parameters: []*interfaces.RuleActionParameterValue{
			{Name: "relation_type_id", Value: &interfaces.RuleActionValueSource{Kind: "const", Value: "buyer"}},
			{Name: "source_instance", Value: &interfaces.RuleActionValueSource{Kind: "branch_instance", Scope: &interfaces.RuleScope{ObjectTypeID: "ot1"}}},
			{Name: "target_instance", Value: &interfaces.RuleActionValueSource{Kind: "const", Value: `{"id":"new"}`}},
		},
	}
	schema, err := rs.resolveFixedAction(ctx, "kn1", "main", action, cache)
	require.NoError(t, err)
	ots.EXPECT().FilterObjectTypesForRead(ctx, "kn1", []*interfaces.ObjectType{order}).Return([]*interfaces.ObjectType{order}, nil)
	ots.EXPECT().FilterObjectTypesForRead(ctx, "kn1", []*interfaces.ObjectType{buyer}).Return([]*interfaces.ObjectType{buyer}, nil)
	vega.EXPECT().QueryResourceDataAs(ctx, gomock.Any(), "res1", gomock.Any()).Return(
		&interfaces.DatasetQueryResponse{Entries: []map[string]any{{"order_id": "o1", "buyer_id": "old"}}}, nil)
	vega.EXPECT().QueryResourceDataAs(ctx, gomock.Any(), "customers", gomock.Any()).Return(
		&interfaces.DatasetQueryResponse{Entries: []map[string]any{{"id": "new"}}}, nil)
	ps.EXPECT().CheckPermission(ctx, gomock.Any(), []string{interfaces.OPERATION_TYPE_MODIFY}).Return(nil)
	keys := map[string]any{"order_id": "o1"}
	ots.EXPECT().UpdateObjectInstanceProperties(ctx, "kn1", "main", "ot1", &interfaces.ObjectInstancePropertyUpdateRequest{
		Branch: "main", PrimaryKeyValues: keys, Properties: map[string]any{"buyer_id": "new"},
		ExpectedCurrentValues: map[string]any{"buyer_id": "old"},
	}).Return(&interfaces.ObjectInstancePropertyUpdateResult{}, nil)
	result := rs.applyRuleAction(ctx, "kn1", "main", &ruleExecutionPlan{
		instance: &ruleInstanceResult{PrimaryKeyValues: keys}, fixed: schema, action: action, subject: "ot1",
	}, nil, nil)
	require.Equal(t, interfaces.RULE_EXECUTE_STATUS_SUCCEEDED, result.Status)
	require.Equal(t, 1, result.UpdateTotal)
}

func TestExecuteOrderedActionsStopsAtFailure(t *testing.T) {
	rule := newSingleActionRule(nil)
	rule.Branches[0].Actions = []*interfaces.RuleAction{
		fixedOrderUpdate(), fixedOrderAction(deleteInstance + ":ot1"), fixedOrderAction(createInstance + ":ot1"),
	}
	hits := []interfaces.Hit{orderHit("o1", 1500)}
	env := newRuleExecuteTestEnv(t, rule, hits, hits)
	env.objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	service := env.service()
	service.ots = env.ots
	gomock.InOrder(
		env.ots.EXPECT().UpdateObjectInstanceProperties(gomock.Any(), "kn1", "main", "ot1", gomock.Any()).
			Return(&interfaces.ObjectInstancePropertyUpdateResult{}, nil),
		env.ots.EXPECT().DeleteObjectInstance(gomock.Any(), "kn1", "main", "ot1", gomock.Any()).
			Return(nil, errors.New("delete failed")),
	)
	result, err := service.ExecuteRule(context.Background(), "kn1", rule.RuleID, interfaces.RuleExecuteRequest{
		InstanceIdentities: []map[string]any{{"order_id": "o1"}},
	})
	require.NoError(t, err)
	require.Equal(t, 1, result.Partial)
	require.Equal(t, 1, result.Matched)
	require.Len(t, result.Results, 1)
	steps := result.Results[0].Actions
	require.Len(t, steps, 3)
	assert.Equal(t, "succeeded", steps[0].Status)
	assert.Equal(t, "failed", steps[1].Status)
	assert.Equal(t, "skipped", steps[2].Status)
	assert.Contains(t, steps[2].Warnings, "previous_action_failed")
}

func TestRuleBranchRejectsAmbiguousOrIncompleteActions(t *testing.T) {
	action := fixedOrderUpdate()
	branch := &interfaces.RuleBranch{Action: action}
	require.Equal(t, []*interfaces.RuleAction{action}, branch.ActionList())
	branch.Actions = []*interfaces.RuleAction{action}
	require.Empty(t, branch.ActionList())
	branch.Action = nil
	branch.Actions = append(branch.Actions, nil)
	require.Empty(t, branch.ActionList())
}

func TestOrderedUpdatesAdvanceOnlyTheSubjectLock(t *testing.T) {
	first, second := fixedOrderUpdate(), fixedOrderUpdate()
	second.Parameters[1].Value.Value = 2500
	rule := newSingleActionRule(nil)
	rule.Branches[0].Actions = []*interfaces.RuleAction{first, second}
	hits := []interfaces.Hit{orderHit("o1", 1500)}
	env := newRuleExecuteTestEnv(t, rule, hits, hits)
	env.objectTypeAccess.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn1", "main", []string{"ot1"}).
		Return([]*interfaces.ObjectType{newRiskyOrderObjectType()}, nil)
	service := env.service()
	service.ots = env.ots
	keys := map[string]any{"order_id": "o1"}
	update := func(previous, next int) *gomock.Call {
		values := map[string]any{"amount": next}
		return env.ots.EXPECT().UpdateObjectInstanceProperties(gomock.Any(), "kn1", "main", "ot1",
			&interfaces.ObjectInstancePropertyUpdateRequest{
				Branch: "main", PrimaryKeyValues: keys, Properties: values,
				ExpectedCurrentValues: map[string]any{"amount": previous},
			}).Return(&interfaces.ObjectInstancePropertyUpdateResult{UpdatedProperties: values}, nil)
	}
	gomock.InOrder(update(1500, 2000), update(2000, 2500))
	result, err := service.ExecuteRule(context.Background(), "kn1", rule.RuleID, interfaces.RuleExecuteRequest{
		InstanceIdentities: []map[string]any{keys},
	})
	require.NoError(t, err)
	require.Equal(t, 1, result.Succeeded)
	require.Len(t, result.Results[0].Actions, 2)
}
