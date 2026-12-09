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
	"github.com/stretchr/testify/require"

	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func ruleSubjectLeaf(objectTypeID string, field string) *interfaces.RuleCondition {
	return &interfaces.RuleCondition{
		ObjectTypeID: objectTypeID,
		Field:        field,
		Operation:    cond.OperationEq,
		Value:        "x",
	}
}

func ruleRelatedLeaf(objectTypeID string, relationTypeID string, direction string,
	field string) *interfaces.RuleCondition {
	return &interfaces.RuleCondition{
		ObjectTypeID:      objectTypeID,
		RelationTypeID:    relationTypeID,
		RelationDirection: direction,
		Field:             field,
		Operation:         cond.OperationEq,
		Value:             "x",
	}
}

func Test_deriveRuleBranchSubject_LocksFirstLeaf(t *testing.T) {
	ctx := context.Background()
	condition := &interfaces.RuleCondition{
		Operation: cond.OperationAnd,
		SubConds: []*interfaces.RuleCondition{
			ruleSubjectLeaf("ot1", "amount"),
			ruleRelatedLeaf("ot2", "rel-1", interfaces.RULE_RELATION_DIRECTION_FORWARD, "status"),
		},
	}

	subject, err := deriveRuleBranchSubject(ctx, condition)
	require.NoError(t, err)
	assert.Equal(t, "ot1", subject)

	_, err = deriveRuleBranchSubject(ctx, &interfaces.RuleCondition{
		Operation: cond.OperationAnd,
		SubConds: []*interfaces.RuleCondition{
			ruleRelatedLeaf("ot2", "rel-1", interfaces.RULE_RELATION_DIRECTION_FORWARD, "status"),
		},
	})
	assert.Error(t, err, "a branch cannot start with an associated leaf")

	_, err = deriveRuleBranchSubject(ctx, nil)
	assert.Error(t, err, "a missing condition has no subject")

	_, err = deriveRuleBranchSubject(ctx, &interfaces.RuleCondition{Operation: cond.OperationAnd})
	assert.Error(t, err, "an empty condition has no subject")
}

func Test_validateRuleConditionTree(t *testing.T) {
	ctx := context.Background()

	validRelated := ruleRelatedLeaf("ot2", "rel-1",
		interfaces.RULE_RELATION_DIRECTION_BACKWARD, "invoice_amount")
	require.NoError(t, validateRuleConditionTree(ctx, validRelated, "ot1"))

	invalidCases := map[string]*interfaces.RuleCondition{
		"leaf without object type": {
			Field: "amount", Operation: cond.OperationEq, Value: 1,
		},
		"subject leaf with direction": {
			ObjectTypeID: "ot1", RelationDirection: interfaces.RULE_RELATION_DIRECTION_FORWARD,
			Field: "amount", Operation: cond.OperationEq, Value: 1,
		},
		"subject leaf of another object type": {
			ObjectTypeID: "ot9", Field: "amount", Operation: cond.OperationEq, Value: 1,
		},
		"related leaf without direction": {
			ObjectTypeID: "ot2", RelationTypeID: "rel-1",
			Field: "status", Operation: cond.OperationEq, Value: "open",
		},
		"related leaf with unknown direction": {
			ObjectTypeID: "ot2", RelationTypeID: "rel-1", RelationDirection: "sideways",
			Field: "status", Operation: cond.OperationEq, Value: "open",
		},
		"group carrying leaf fields": {
			Operation: cond.OperationAnd, ObjectTypeID: "ot1", Field: "amount",
			SubConds: []*interfaces.RuleCondition{ruleSubjectLeaf("ot1", "amount")},
		},
		"group with a comparison operation": {
			Operation: cond.OperationEq,
			SubConds:  []*interfaces.RuleCondition{ruleSubjectLeaf("ot1", "amount")},
		},
		"group operation used on a leaf": {
			ObjectTypeID: "ot1", Operation: cond.OperationAnd,
		},
		"leaf with a non-const value source": {
			ObjectTypeID: "ot1", Field: "amount", Operation: cond.OperationEq,
			ValueFrom: "field", Value: 1,
		},
		"group with an invalid child": {
			Operation: cond.OperationOr,
			SubConds:  []*interfaces.RuleCondition{{Field: "amount", Operation: cond.OperationEq}},
		},
	}
	for name, condition := range invalidCases {
		assert.Error(t, validateRuleConditionTree(ctx, condition, "ot1"), name)
	}

	validGroup := &interfaces.RuleCondition{
		Operation: cond.OperationOr,
		SubConds: []*interfaces.RuleCondition{
			ruleSubjectLeaf("ot1", "amount"),
			validRelated,
		},
	}
	require.NoError(t, validateRuleConditionTree(ctx, validGroup, "ot1"))
}

func Test_collectRuleConditionScopes_DeduplicatesByRelationAndDirection(t *testing.T) {
	condition := &interfaces.RuleCondition{
		Operation: cond.OperationAnd,
		SubConds: []*interfaces.RuleCondition{
			ruleSubjectLeaf("ot1", "amount"),
			&interfaces.RuleCondition{
				Operation: cond.OperationOr,
				SubConds: []*interfaces.RuleCondition{
					ruleRelatedLeaf("ot2", "rel-1",
						interfaces.RULE_RELATION_DIRECTION_FORWARD, "status"),
					ruleRelatedLeaf("ot2", "rel-1",
						interfaces.RULE_RELATION_DIRECTION_FORWARD, "amount"),
				},
			},
			ruleRelatedLeaf("ot1", "rel-2", interfaces.RULE_RELATION_DIRECTION_BACKWARD, "code"),
		},
	}

	scopes := collectRuleConditionScopes(condition)
	require.Len(t, scopes, 3)
	assert.Equal(t, "subject", scopes[0].Key())
	assert.Equal(t, "rel-1:forward", scopes[1].Key())
	assert.Equal(t, "rel-2:backward", scopes[2].Key())
	assert.True(t, ruleConditionHasAssociatedLeaf(condition))
	assert.False(t, ruleConditionHasAssociatedLeaf(
		&interfaces.RuleCondition{Operation: cond.OperationAnd,
			SubConds: []*interfaces.RuleCondition{ruleSubjectLeaf("ot1", "amount")}}))
}

func Test_splitRuleAndChildren_GroupsLeavesOfTheSameScope(t *testing.T) {
	condition := &interfaces.RuleCondition{
		Operation: cond.OperationAnd,
		SubConds: []*interfaces.RuleCondition{
			ruleSubjectLeaf("ot1", "amount"),
			ruleSubjectLeaf("ot1", "order_id"),
			ruleRelatedLeaf("ot2", "rel-1", interfaces.RULE_RELATION_DIRECTION_FORWARD, "status"),
			{Operation: cond.OperationOr,
				SubConds: []*interfaces.RuleCondition{ruleSubjectLeaf("ot1", "owner")}},
		},
	}

	leavesByScope, groupChildren := splitRuleAndChildren(condition)
	require.Len(t, leavesByScope, 2)
	require.Len(t, groupChildren, 1)
	assert.Equal(t, cond.OperationOr, groupChildren[0].Operation)

	subjectLeaf := leavesByScope["subject"]
	require.NotNil(t, subjectLeaf)
	assert.Equal(t, cond.OperationAnd, subjectLeaf.Operation, "same-scope leaves merge into one AND")
	assert.Len(t, subjectLeaf.SubConds, 2)
	assert.Contains(t, leavesByScope, "rel-1:forward")
}

func Test_ruleConditionToCondCfg_DropsScopeFields(t *testing.T) {
	cfg, err := ruleConditionToCondCfg(context.Background(), &interfaces.RuleCondition{
		Operation: cond.OperationAnd,
		SubConds: []*interfaces.RuleCondition{
			ruleRelatedLeaf("ot2", "rel-1", interfaces.RULE_RELATION_DIRECTION_FORWARD, "status"),
		},
	})
	require.NoError(t, err)
	require.NotNil(t, cfg)
	assert.Equal(t, cond.OperationAnd, cfg.Operation)
	require.Len(t, cfg.SubConds, 1)
	assert.Equal(t, "status", cfg.SubConds[0].Field)
	assert.Equal(t, cond.OperationEq, cfg.SubConds[0].Operation)
	assert.Equal(t, cond.ValueFrom_Const, cfg.SubConds[0].ValueOptCfg.ValueFrom)
}

func Test_cloneRuleCondition_DoesNotShareSubtrees(t *testing.T) {
	original := &interfaces.RuleCondition{
		Operation: cond.OperationAnd,
		SubConds: []*interfaces.RuleCondition{
			ruleSubjectLeaf("ot1", "amount"),
		},
	}

	cloned := cloneRuleCondition(original)
	require.NotNil(t, cloned)
	cloned.SubConds[0].Field = "changed"

	assert.Equal(t, "amount", original.SubConds[0].Field)
}
