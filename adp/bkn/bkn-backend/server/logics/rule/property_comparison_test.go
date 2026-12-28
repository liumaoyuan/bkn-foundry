// Copyright openbkn.ai
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package rule

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	mock "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
)

func TestInventoryComparisonTwoHops(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	objects := mock.NewMockObjectTypeAccess(ctrl)
	links := mock.NewMockRelationTypeAccess(ctrl)
	vega := mock.NewMockVegaBackendAccess(ctrl)
	search := mock.NewMockOpenSearchAccess(ctrl)
	rs := &ruleService{ota: objects, rta: links, vba: vega, osa: search}
	model := func(id string) *interfaces.ObjectType {
		return &interfaces.ObjectType{ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
			OTID: id, PrimaryKeys: []string{"id"},
			DataSource: &interfaces.ResourceInfo{Type: interfaces.DATA_SOURCE_TYPE_RESOURCE, ID: id},
			DataProperties: []*interfaces.DataProperty{
				{Name: "id", Type: "string"}, {Name: "product", Type: "string"},
				{Name: "order_id", Type: "string"}, {Name: "order_no", Type: "string"},
				{Name: "quantity", Type: "integer"}, {Name: "available", Type: "integer", MappedField: &interfaces.Field{Name: "free"}},
				{Name: "warehouse", Type: "string"}, {Name: "snapshot", Type: "datetime"},
			},
		}}
	}
	line := model("line")
	cache := newRuleValidationCache()
	var path []interfaces.RuleScope
	for _, pair := range [][2]string{{"line", "product"}, {"product", "stock"}} {
		id := pair[1]
		rt := &interfaces.RelationType{RelationTypeWithKeyField: interfaces.RelationTypeWithKeyField{
			RTID: "to_" + id, Type: interfaces.RELATION_TYPE_DIRECT, SourceObjectTypeID: pair[0], TargetObjectTypeID: id,
			MappingRules: []interfaces.Mapping{{SourceProp: interfaces.SimpleProperty{Name: "product"}, TargetProp: interfaces.SimpleProperty{Name: "product"}}},
		}}
		cache.objectTypes[id], cache.relations[rt.RTID] = model(id), rt
		path = append(path, interfaces.RuleScope{ObjectTypeID: id, RelationTypeID: rt.RTID, RelationDirection: "forward"})
		links.EXPECT().GetRelationTypesByIDs(gomock.Any(), "kn", "main", []string{rt.RTID}).Return([]*interfaces.RelationType{rt}, nil)
		objects.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn", "main", []string{id}).Return([]*interfaces.ObjectType{model(id)}, nil)
		vega.EXPECT().GetResourceByID(gomock.Any(), id).Return(&interfaces.VegaResource{
			ID: id, LocalIndexName: id, LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
		}, nil)
	}
	c := &interfaces.RuleCondition{ObjectTypeID: "line", Field: "quantity", Operation: ">", ValueFrom: "property",
		CompareProperty: &interfaces.RulePropertyOperand{Path: path, Field: "available", Aggregate: "sum",
			GroupBy: []string{"warehouse"}, LatestBy: "snapshot"}}
	require.NoError(t, validateRuleConditionTree(ctx, c, "line"))
	require.NoError(t, rs.validatePropertyOperand(ctx, "kn", "main", c, line, cache))
	search.EXPECT().SearchData(gomock.Any(), "product", gomock.Any()).Return([]interfaces.Hit{
		{Source: map[string]any{"id": "A", "product": "A"}}, {Source: map[string]any{"id": "B", "product": "B"}},
	}, nil)
	search.EXPECT().SearchData(gomock.Any(), "stock", gomock.Any()).Return([]interfaces.Hit{
		{Source: map[string]any{"id": "old", "product": "A", "warehouse": "W1", "free": 90, "snapshot": "2026-01-01"}},
		{Source: map[string]any{"id": "new", "product": "A", "warehouse": "W1", "free": 2, "snapshot": "2026-01-02"}},
		{Source: map[string]any{"id": "other", "product": "A", "warehouse": "W2", "free": 3, "snapshot": "2026-01-01"}},
	}, nil)
	orderLink := &interfaces.RelationType{RelationTypeWithKeyField: interfaces.RelationTypeWithKeyField{
		RTID: "order_lines", Type: interfaces.RELATION_TYPE_DIRECT, SourceObjectTypeID: "order", TargetObjectTypeID: "line",
		MappingRules: []interfaces.Mapping{{SourceProp: interfaces.SimpleProperty{Name: "order_id"}, TargetProp: interfaces.SimpleProperty{Name: "order_id"}}},
	}}
	links.EXPECT().GetRelationTypesByIDs(gomock.Any(), "kn", "main", []string{"order_lines"}).Return([]*interfaces.RelationType{orderLink}, nil)
	objects.EXPECT().GetObjectTypesByIDs(gomock.Any(), nil, "kn", "main", []string{"order"}).Return([]*interfaces.ObjectType{model("order")}, nil)
	vega.EXPECT().GetResourceByID(gomock.Any(), "order").Return(&interfaces.VegaResource{
		ID: "order", LocalIndexName: "order", LocalIndexStatus: interfaces.ResourceLocalIndexStatusAvailable,
	}, nil)
	search.EXPECT().SearchData(gomock.Any(), "order", gomock.Any()).Return([]interfaces.Hit{
		{Source: map[string]any{"id": "order1", "order_id": "o1", "order_no": "ORD-01"}},
	}, nil)
	fields, mapping := buildRuleConditionFields(line)
	base := []*ruleInstanceResult{
		{InstanceID: "short", Source: map[string]any{"product": "A", "quantity": 6}},
		{InstanceID: "equal", Source: map[string]any{"product": "A", "quantity": 5}},
		{InstanceID: "enough", Source: map[string]any{"product": "A", "quantity": 4}},
		{InstanceID: "missing", Source: map[string]any{"product": "B", "quantity": 100}},
	}
	for _, item := range base {
		item.Source["order_id"] = "o1"
	}
	e := newRuleConditionEvaluator(ctx, rs, line, "line", fields, mapping, nil, base,
		newRuleRelationResolver(ctx, rs, "kn", "main", line, mapping))
	branch := &interfaces.RuleBranch{OnlyOnEnter: true, Condition: &interfaces.RuleCondition{
		Operation: "and", SubConds: []*interfaces.RuleCondition{c,
			{Field: "order_id", RelationTypeID: "order_lines", RelationDirection: "backward", ObjectTypeID: "order", Operation: "exist"},
			{Field: "order_no", RelationTypeID: "order_lines", RelationDirection: "backward", ObjectTypeID: "order", Operation: "exist"}},
	}}
	res, err := e.evaluate(branch.Condition)
	require.NoError(t, err)
	require.Equal(t, map[string]struct{}{"short": {}}, res.matched)
	for name, expected := range map[string]string{"order_id": "o1", "order_no": "ORD-01"} {
		ref := &interfaces.RuleActionValueSource{Kind: "instance_property", Property: name,
			Scope: &interfaces.RuleScope{ObjectTypeID: "order", RelationTypeID: "order_lines", RelationDirection: "backward"}}
		value, warning := resolveBranchActionValue(ref, base[0].Source, mapping, res.witnesses["short"], nil)
		require.Empty(t, warning)
		require.Equal(t, expected, value)
	}
	require.True(t, validTransitionCondition(c))
	require.True(t, validTransitionCondition(branch.Condition))
	event := &interfaces.RuleTriggerEvent{Event: "update", Before: map[string]any{"quantity": 5}, Changes: map[string]any{"quantity": 6}}
	require.False(t, skipRuleTransition(branch, event, base[0]))
	event.Before["quantity"] = 8
	require.True(t, skipRuleTransition(branch, event, base[0]))
	event.Changes = map[string]any{"price": 22}
	require.True(t, skipRuleTransition(branch, event, base[0]))
	require.False(t, skipRuleTransition(branch, nil, base[0]))
	require.False(t, skipRuleTransition(branch, &interfaces.RuleTriggerEvent{Event: "create"}, base[0]))
	c.CompareProperty.Path[1].RelationDirection = "backward"
	require.Error(t, rs.validatePropertyOperand(ctx, "kn", "main", c, line, cache))
	c.CompareProperty.Path = append(path, path[0])
	require.Error(t, validateRuleConditionTree(ctx, c, "line"))
}

func TestAutoIDGeneratedOnlyForCreateKey(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ots := mock.NewMockObjectTypeService(ctrl)
	rs := &ruleService{ots: ots}
	cache := newRuleValidationCache()
	cache.objectTypes["ot1"] = newRiskyOrderObjectType()
	action := fixedOrderAction(createInstance + ":ot1")
	action.Parameters[0].Value = &interfaces.RuleActionValueSource{Kind: "auto_id"}
	schema, err := rs.resolveFixedAction(ctx, "kn", "main", action, cache)
	require.NoError(t, err)
	plan := &ruleExecutionPlan{instance: &ruleInstanceResult{}, action: action, fixed: schema}
	ids := map[string]bool{}
	ots.EXPECT().CreateObjectInstance(gomock.Any(), "kn", "main", "ot1", gomock.Any()).Times(2).
		DoAndReturn(func(_ context.Context, _, _, _ string, req *interfaces.ObjectInstanceCreateRequest) (*interfaces.ObjectInstanceCreateResult, error) {
			id := req.Properties["order_id"].(string)
			require.NoError(t, uuid.Validate(id))
			ids[id] = true
			return &interfaces.ObjectInstanceCreateResult{InstanceID: id}, nil
		})
	for range 2 {
		out := rs.applyRuleAction(ctx, "kn", "main", plan, nil, nil)
		require.Equal(t, interfaces.RULE_EXECUTE_STATUS_SUCCEEDED, out.Status)
	}
	require.Len(t, ids, 2)
	action.ActionTypeID = deleteInstance + ":ot1"
	_, err = rs.resolveFixedAction(ctx, "kn", "main", action, cache)
	require.Error(t, err)
}
