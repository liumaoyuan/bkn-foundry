// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func Test_flattenRuleGroup_FlattensOnlyTheSameOperation(t *testing.T) {
	nestedAnd := &interfaces.RuleCondition{
		Operation: cond.OperationAnd,
		SubConds: []*interfaces.RuleCondition{
			ruleSubjectLeaf("ot1", "a"),
			{Operation: cond.OperationAnd,
				SubConds: []*interfaces.RuleCondition{ruleSubjectLeaf("ot1", "b")}},
		},
	}
	orGroup := &interfaces.RuleCondition{
		Operation: cond.OperationOr,
		SubConds:  []*interfaces.RuleCondition{ruleSubjectLeaf("ot1", "c")},
	}
	root := &interfaces.RuleCondition{
		Operation: cond.OperationAnd,
		SubConds: []*interfaces.RuleCondition{
			ruleSubjectLeaf("ot1", "root"), nil, nestedAnd, orGroup,
		},
	}

	children := flattenRuleGroup(root, cond.OperationAnd)
	require.Len(t, children, 4)
	assert.Equal(t, "root", children[0].Field)
	assert.Equal(t, "a", children[1].Field)
	assert.Equal(t, "b", children[2].Field)
	assert.Equal(t, cond.OperationOr, children[3].Operation)
}

func Test_intersectRuleEvalResults_KeepsCommonSubjectsAndUnionsWitnesses(t *testing.T) {
	first := newRuleEvalResult()
	first.addMatched("s1")
	first.addMatched("s2")
	first.addWitness("s1", "rel-1:forward",
		&ruleRelatedInstance{InstanceID: "r1", ObjectTypeID: "ot2"})

	second := newRuleEvalResult()
	second.addMatched("s1")
	second.addWitness("s1", "rel-2:backward",
		&ruleRelatedInstance{InstanceID: "r2", ObjectTypeID: "ot3"})

	merged := intersectRuleEvalResults([]*ruleEvalResult{first, second})
	assert.Equal(t, map[string]struct{}{"s1": {}}, merged.matched)
	assert.Contains(t, merged.witnesses["s1"]["rel-1:forward"], "r1")
	assert.Contains(t, merged.witnesses["s1"]["rel-2:backward"], "r2")
	assert.NotContains(t, merged.witnesses, "s2", "a subject missing from one child is not matched")
}

func Test_intersectRuleEvalResults_EmptyInputMatchesNothing(t *testing.T) {
	merged := intersectRuleEvalResults(nil)
	require.NotNil(t, merged)
	assert.Empty(t, merged.matched)
	assert.Empty(t, merged.witnesses)
}

func Test_unionRuleEvalResult_UnionsSubjectsAndWitnesses(t *testing.T) {
	destination := newRuleEvalResult()
	destination.addMatched("s1")
	destination.addWitness("s1", "rel-1:forward", &ruleRelatedInstance{InstanceID: "r1"})

	source := newRuleEvalResult()
	source.addMatched("s1")
	source.addMatched("s2")
	source.addWitness("s1", "rel-1:forward", &ruleRelatedInstance{InstanceID: "r2"})
	source.addWitness("s2", "rel-1:forward", &ruleRelatedInstance{InstanceID: "r3"})

	unionRuleEvalResult(destination, source)
	assert.Equal(t, map[string]struct{}{"s1": {}, "s2": {}}, destination.matched)
	assert.Len(t, destination.witnesses["s1"]["rel-1:forward"], 2)
	assert.Contains(t, destination.witnesses["s2"]["rel-1:forward"], "r3")
}

func Test_ruleEvalResult_AddWitnessCreatesScopeOnDemand(t *testing.T) {
	result := newRuleEvalResult()
	instance := &ruleRelatedInstance{InstanceID: "r1"}
	result.addWitness("s1", "rel-1:forward", instance)
	result.addWitness("s1", "rel-1:forward", instance)

	require.Contains(t, result.witnesses, "s1")
	require.Contains(t, result.witnesses["s1"], "rel-1:forward")
	assert.Same(t, instance, result.witnesses["s1"]["rel-1:forward"]["r1"])
	assert.Len(t, result.witnesses["s1"]["rel-1:forward"], 1, "witnesses deduplicate by instance")
}
