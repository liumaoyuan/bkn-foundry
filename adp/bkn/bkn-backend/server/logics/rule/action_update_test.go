// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	mock "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
)

func newRuleUpdateTestSubject() *ruleInstanceResult {
	return &ruleInstanceResult{
		InstanceID:       "o-1",
		Display:          "Order 1",
		Source:           map[string]any{"order_id": "o-1", "status": "open", "owner": "alice"},
		PrimaryKeyValues: map[string]any{"order_id": "o-1"},
	}
}

func newRuleUpdateTestObjectType() *interfaces.ObjectType {
	return &interfaces.ObjectType{
		ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{OTID: "ot1"},
	}
}

func Test_resolveRuleUpdateTargets_SubjectTarget(t *testing.T) {
	ctx := context.Background()
	action := &interfaces.RuleAction{UpdateTargetTypeID: "ot1"}
	resolver := &ruleRelationResolver{ctx: ctx}

	targets, err := resolveRuleUpdateTargets(ctx, action, newRuleUpdateTestSubject(),
		newRuleUpdateTestObjectType(), nil, nil, nil, resolver)
	require.NoError(t, err)
	require.Len(t, targets, 1)
	assert.Equal(t, "subject", targets[0].Kind)
	assert.Equal(t, "ot1", targets[0].ObjectTypeID)
	assert.Equal(t, "o-1", targets[0].InstanceID)
	assert.Equal(t, "open", targets[0].Source["status"])
}

func Test_resolveRuleUpdateTargets_RejectsSubjectMismatch(t *testing.T) {
	ctx := context.Background()
	action := &interfaces.RuleAction{UpdateTargetTypeID: "ot9"}
	resolver := &ruleRelationResolver{ctx: ctx}

	targets, err := resolveRuleUpdateTargets(ctx, action, newRuleUpdateTestSubject(),
		newRuleUpdateTestObjectType(), nil, nil, nil, resolver)
	assert.Error(t, err)
	assert.Nil(t, targets)
}

func Test_resolveRuleUpdateTargets_RelatedScopeUsesSortedWitnesses(t *testing.T) {
	ctx := context.Background()
	scope := interfaces.RuleScope{
		ObjectTypeID:      "ot2",
		RelationTypeID:    "rel-1",
		RelationDirection: interfaces.RULE_RELATION_DIRECTION_FORWARD,
	}
	resolver := &ruleRelationResolver{
		ctx: ctx,
		scopes: map[string]*ruleRelationScope{
			scope.Key(): {Scope: scope, RelatedMapping: map[string]string{"invoice_id": "invoice_id"}},
		},
	}
	witnesses := map[string]map[string]*ruleRelatedInstance{
		scope.Key(): {
			"b": {InstanceID: "b", ObjectTypeID: "ot2", Source: map[string]any{"invoice_id": "b"}},
			"a": {InstanceID: "a", ObjectTypeID: "ot2", Source: map[string]any{"invoice_id": "a"}},
		},
	}
	action := &interfaces.RuleAction{
		UpdateTargetTypeID:            "ot2",
		UpdateTargetRelationTypeID:    "rel-1",
		UpdateTargetRelationDirection: interfaces.RULE_RELATION_DIRECTION_FORWARD,
	}

	conditionScopes := map[string]struct{}{scope.Key(): {}}
	targets, err := resolveRuleUpdateTargets(ctx, action, newRuleUpdateTestSubject(),
		newRuleUpdateTestObjectType(), nil, conditionScopes, witnesses, resolver)
	require.NoError(t, err)
	require.Len(t, targets, 2)
	assert.Equal(t, "a", targets[0].InstanceID)
	assert.Equal(t, "b", targets[1].InstanceID)
	assert.Equal(t, "related", targets[0].Kind)
	assert.Equal(t, "rel-1", targets[0].RelationTypeID)
	assert.Equal(t, interfaces.RULE_RELATION_DIRECTION_FORWARD, targets[0].RelationDirection)
	assert.Equal(t, map[string]string{"invoice_id": "invoice_id"}, targets[0].Mapping)
}

func Test_resolveRuleUpdateTargets_RelatedScopeWithoutWitnessesIsEmpty(t *testing.T) {
	ctx := context.Background()
	scope := interfaces.RuleScope{
		ObjectTypeID:      "ot2",
		RelationTypeID:    "rel-1",
		RelationDirection: interfaces.RULE_RELATION_DIRECTION_FORWARD,
	}
	resolver := &ruleRelationResolver{
		ctx: ctx,
		scopes: map[string]*ruleRelationScope{
			scope.Key(): {Scope: scope},
		},
	}
	action := &interfaces.RuleAction{
		UpdateTargetTypeID:            "ot2",
		UpdateTargetRelationTypeID:    "rel-1",
		UpdateTargetRelationDirection: interfaces.RULE_RELATION_DIRECTION_FORWARD,
	}

	conditionScopes := map[string]struct{}{scope.Key(): {}}
	targets, err := resolveRuleUpdateTargets(ctx, action, newRuleUpdateTestSubject(),
		newRuleUpdateTestObjectType(), nil, conditionScopes, nil, resolver)
	require.NoError(t, err)
	assert.Empty(t, targets)
}

func Test_resolveRuleUpdateTargets_UnreferencedScopeResolvesEveryRelatedInstance(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ctx := context.Background()
	openSearchAccess := mock.NewMockOpenSearchAccess(ctrl)
	openSearchAccess.EXPECT().SearchData(gomock.Any(), "idx-ot2", gomock.Any()).
		Return([]interfaces.Hit{
			{Source: map[string]any{"invoice_id": "i-2", "invoice_order_id": "o-1"}},
			{Source: map[string]any{"invoice_id": "i-1", "invoice_order_id": "o-1"}},
			{Source: map[string]any{"invoice_id": "i-3", "invoice_order_id": "other"}},
		}, nil)

	scope := interfaces.RuleScope{
		ObjectTypeID:      "ot2",
		RelationTypeID:    "rel-1",
		RelationDirection: interfaces.RULE_RELATION_DIRECTION_FORWARD,
	}
	invoiceType := &interfaces.ObjectType{
		ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
			OTID:        "ot2",
			PrimaryKeys: []string{"invoice_id"},
			DisplayKey:  "invoice_id",
			DataProperties: []*interfaces.DataProperty{
				{Name: "invoice_id", Type: "string"},
				{Name: "invoice_order_id", Type: "string"},
			},
		},
	}
	fieldsMap, relatedMapping := buildRuleConditionFields(invoiceType)
	resolver := &ruleRelationResolver{
		ctx:            ctx,
		service:        &ruleService{osa: openSearchAccess},
		subjectMapping: map[string]string{"order_id": "order_id"},
		scopes: map[string]*ruleRelationScope{
			scope.Key(): {
				Scope:             scope,
				RelatedObjectType: invoiceType,
				RelatedIndexName:  "idx-ot2",
				RelatedFieldsMap:  fieldsMap,
				RelatedMapping:    relatedMapping,
				Joins: []ruleRelationJoin{{
					SubjectProperty: "order_id", SubjectField: "order_id",
					RelatedProperty: "invoice_order_id", RelatedField: "invoice_order_id",
				}},
			},
		},
	}
	action := &interfaces.RuleAction{
		UpdateTargetTypeID:            "ot2",
		UpdateTargetRelationTypeID:    "rel-1",
		UpdateTargetRelationDirection: interfaces.RULE_RELATION_DIRECTION_FORWARD,
	}

	// The condition never referenced this scope, so it has no witnesses and must be resolved fully.
	targets, err := resolveRuleUpdateTargets(ctx, action, newRuleUpdateTestSubject(),
		newRuleUpdateTestObjectType(), map[string]string{"order_id": "order_id"}, nil, nil, resolver)
	require.NoError(t, err)
	require.Len(t, targets, 2)
	assert.Equal(t, "i-1", targets[0].InstanceID)
	assert.Equal(t, "i-2", targets[1].InstanceID)
	assert.Equal(t, "related", targets[0].Kind)
}

func Test_ruleUpdateTargetScopeKey_MatchesConditionScopeKeys(t *testing.T) {
	assert.Equal(t, "subject", ruleUpdateTargetScopeKey(
		&interfaces.RuleAction{UpdateTargetTypeID: "ot1"}))
	assert.Equal(t, "rel-1:forward", ruleUpdateTargetScopeKey(&interfaces.RuleAction{
		UpdateTargetTypeID:            "ot2",
		UpdateTargetRelationTypeID:    "rel-1",
		UpdateTargetRelationDirection: interfaces.RULE_RELATION_DIRECTION_FORWARD,
	}))
}

func Test_buildRuleUpdatePreview_ResolvesOldAndNewValues(t *testing.T) {
	ctx := context.Background()
	action := &interfaces.RuleAction{
		Kind:               interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY,
		UpdateTargetTypeID: "ot1",
		Properties: []*interfaces.RuleActionPropertyValue{
			{Property: "status", Value: &interfaces.RuleActionValueSource{
				Kind: interfaces.RULE_ACTION_VALUE_SOURCE_CONST, Value: "closed"}},
			{Property: "owner", Value: &interfaces.RuleActionValueSource{
				Kind: interfaces.RULE_ACTION_VALUE_SOURCE_TARGET_PROPERTY, Property: "owner"}},
		},
	}
	preview := &interfaces.RuleActionPreview{Kind: interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY}

	err := (&ruleService{}).buildRuleUpdatePreview(ctx, preview, action,
		newRuleUpdateTestSubject(), newRuleUpdateTestObjectType(), nil, nil, nil,
		&ruleRelationResolver{ctx: ctx})
	require.NoError(t, err)

	assert.Equal(t, "ot1", preview.ObjectTypeID)
	assert.Equal(t, 1, preview.UpdateTotal)
	assert.False(t, preview.UpdatesTruncated)
	require.Len(t, preview.Updates, 1)
	assert.Equal(t, "subject", preview.Updates[0].TargetKind)
	assert.Equal(t, "o-1", preview.Updates[0].InstanceID)

	require.Len(t, preview.Updates[0].Properties, 2)
	assert.Equal(t, "open", preview.Updates[0].Properties[0].Previous)
	assert.Equal(t, "closed", preview.Updates[0].Properties[0].Value)
	assert.Equal(t, interfaces.RULE_ACTION_VALUE_SOURCE_CONST,
		preview.Updates[0].Properties[0].SourceKind)
	assert.Equal(t, "alice", preview.Updates[0].Properties[1].Value)
	assert.Equal(t, interfaces.RULE_ACTION_VALUE_SOURCE_TARGET_PROPERTY,
		preview.Updates[0].Properties[1].SourceKind)
}

func Test_buildRuleUpdatePreview_WarnsWhenTargetScopeHasNoWitness(t *testing.T) {
	ctx := context.Background()
	scope := interfaces.RuleScope{
		ObjectTypeID:      "ot2",
		RelationTypeID:    "rel-1",
		RelationDirection: interfaces.RULE_RELATION_DIRECTION_FORWARD,
	}
	resolver := &ruleRelationResolver{
		ctx:    ctx,
		scopes: map[string]*ruleRelationScope{scope.Key(): {Scope: scope}},
	}
	action := &interfaces.RuleAction{
		Kind:                          interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY,
		UpdateTargetTypeID:            "ot2",
		UpdateTargetRelationTypeID:    "rel-1",
		UpdateTargetRelationDirection: interfaces.RULE_RELATION_DIRECTION_FORWARD,
	}
	preview := &interfaces.RuleActionPreview{Kind: interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY}

	conditionScopes := map[string]struct{}{scope.Key(): {}}
	err := (&ruleService{}).buildRuleUpdatePreview(ctx, preview, action,
		newRuleUpdateTestSubject(), newRuleUpdateTestObjectType(), nil, conditionScopes, nil, resolver)
	require.NoError(t, err)
	assert.Equal(t, 0, preview.UpdateTotal)
	assert.Empty(t, preview.Updates)
	assert.Contains(t, preview.Warnings, "update_target_empty:rel-1:forward")
}

func Test_buildRuleUpdatePreview_TruncatesAtPreviewLimit(t *testing.T) {
	ctx := context.Background()
	scope := interfaces.RuleScope{
		ObjectTypeID:      "ot2",
		RelationTypeID:    "rel-1",
		RelationDirection: interfaces.RULE_RELATION_DIRECTION_FORWARD,
	}
	resolver := &ruleRelationResolver{
		ctx:    ctx,
		scopes: map[string]*ruleRelationScope{scope.Key(): {Scope: scope}},
	}
	instances := make(map[string]*ruleRelatedInstance, 25)
	for index := 0; index < 25; index++ {
		id := fmt.Sprintf("r-%02d", index)
		instances[id] = &ruleRelatedInstance{
			InstanceID:   id,
			ObjectTypeID: "ot2",
			Source:       map[string]any{"invoice_id": id},
		}
	}
	witnesses := map[string]map[string]*ruleRelatedInstance{scope.Key(): instances}
	action := &interfaces.RuleAction{
		Kind:                          interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY,
		UpdateTargetTypeID:            "ot2",
		UpdateTargetRelationTypeID:    "rel-1",
		UpdateTargetRelationDirection: interfaces.RULE_RELATION_DIRECTION_FORWARD,
		Properties: []*interfaces.RuleActionPropertyValue{
			{Property: "invoice_id", Value: &interfaces.RuleActionValueSource{
				Kind: interfaces.RULE_ACTION_VALUE_SOURCE_CONST, Value: "updated"}},
		},
	}
	preview := &interfaces.RuleActionPreview{Kind: interfaces.RULE_ACTION_KIND_UPDATE_PROPERTY}

	conditionScopes := map[string]struct{}{scope.Key(): {}}
	err := (&ruleService{}).buildRuleUpdatePreview(ctx, preview, action,
		newRuleUpdateTestSubject(), newRuleUpdateTestObjectType(), nil, conditionScopes, witnesses, resolver)
	require.NoError(t, err)

	assert.Equal(t, 25, preview.UpdateTotal)
	assert.True(t, preview.UpdatesTruncated)
	require.Len(t, preview.Updates, interfaces.RuleActionPreviewUpdateLimit)
	assert.Equal(t, "r-00", preview.Updates[0].InstanceID)
	assert.Equal(t, fmt.Sprintf("r-%02d", interfaces.RuleActionPreviewUpdateLimit-1),
		preview.Updates[len(preview.Updates)-1].InstanceID)
	assert.Equal(t, "related", preview.Updates[0].TargetKind)
}
