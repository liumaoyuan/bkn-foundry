// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func Test_ruleJoinValues_ExpandsArraysAndDropsBlankSubjects(t *testing.T) {
	source := map[string]any{
		"order_id": "o-1",
		"tags":     []any{nil, "b"},
		"blank":    "   ",
		"missing":  nil,
	}

	assert.Equal(t, []any{"o-1"}, ruleJoinValues(source, "order_id", nil))
	assert.Equal(t, []any{"b"}, ruleJoinValues(source, "tags", nil))
	assert.Nil(t, ruleJoinValues(source, "blank", nil))
	assert.Nil(t, ruleJoinValues(source, "missing", nil))
	assert.Nil(t, ruleJoinValues(source, "absent", nil))
	assert.Nil(t, ruleJoinValues(map[string]any{}, "order_id", nil))

	mapping := map[string]string{"order_id": "order_id"}
	assert.Equal(t, []any{"o-1"}, ruleJoinValues(map[string]any{"order_id": "o-1"},
		"order_id", mapping))
}

func Test_ruleJoinValueKey_NormalizesNumbersButNotStrings(t *testing.T) {
	assert.Equal(t, "n:1", ruleJoinValueKey(1))
	assert.Equal(t, ruleJoinValueKey(1), ruleJoinValueKey(int64(1)))
	assert.Equal(t, ruleJoinValueKey(1), ruleJoinValueKey(float64(1)))
	assert.Equal(t, ruleJoinValueKey(1), ruleJoinValueKey(json.Number("1")))
	assert.NotEqual(t, ruleJoinValueKey(1), ruleJoinValueKey("1"))
	assert.Equal(t, "s:o-1", ruleJoinValueKey("o-1"))
	assert.Equal(t, "b:true", ruleJoinValueKey(true))
}

func Test_buildRuleSubjectJoinIndex_MatchesCompositeMappings(t *testing.T) {
	joins := []ruleRelationJoin{
		{SubjectProperty: "order_id", SubjectField: "order_id",
			RelatedProperty: "order_id", RelatedField: "order_id"},
		{SubjectProperty: "region", SubjectField: "region",
			RelatedProperty: "region", RelatedField: "region"},
	}
	base := []*ruleInstanceResult{
		{InstanceID: "s1", Source: map[string]any{"order_id": "o1", "region": "r1"}},
		{InstanceID: "s2", Source: map[string]any{"order_id": "o1", "region": "r2"}},
		{InstanceID: "s3", Source: map[string]any{"order_id": "o2", "region": "r1"}},
	}

	index := buildRuleSubjectJoinIndex(joins, base, nil)
	require.Len(t, index, 2)

	matched := matchRuleRelatedSubjects(joins, index,
		map[string]any{"order_id": "o1", "region": "r1"}, nil)
	assert.Equal(t, map[string]struct{}{"s1": {}}, matched)

	// An array on the related side matches every subject whose value is in the array.
	matched = matchRuleRelatedSubjects(joins, index,
		map[string]any{"order_id": []any{"o1", "o2"}, "region": "r1"}, nil)
	assert.Equal(t, map[string]struct{}{"s1": {}, "s3": {}}, matched)

	// A missing join value cannot be treated as "matches everything".
	matched = matchRuleRelatedSubjects(joins, index, map[string]any{"order_id": "o1"}, nil)
	assert.Empty(t, matched)
}

func Test_buildRuleSubjectJoinCondition_BuildsOrOverAnd(t *testing.T) {
	joins := []ruleRelationJoin{
		{SubjectProperty: "order_id", SubjectField: "order_id",
			RelatedProperty: "invoice_order_id", RelatedField: "invoice_order_id"},
		{SubjectProperty: "region", SubjectField: "region",
			RelatedProperty: "invoice_region", RelatedField: "invoice_region"},
	}
	base := []*ruleInstanceResult{
		{InstanceID: "s1", Source: map[string]any{"order_id": "o1", "region": "r1"}},
		{InstanceID: "s2", Source: map[string]any{"order_id": "o2", "region": "r2"}},
	}

	condition := buildRuleSubjectJoinCondition(joins, base, nil)
	require.NotNil(t, condition)
	assert.Equal(t, cond.OperationOr, condition.Operation)
	require.Len(t, condition.SubConds, 2)
	for _, subject := range condition.SubConds {
		assert.Equal(t, cond.OperationAnd, subject.Operation)
		require.Len(t, subject.SubConds, 2)
		assert.Equal(t, cond.OperationEq, subject.SubConds[0].Operation)
		assert.Equal(t, cond.ValueFrom_Const, subject.SubConds[0].ValueOptCfg.ValueFrom)
	}

	// A subject missing one join value contributes no clause, and if no subject contributes any
	// clause there is no join query to run.
	assert.Nil(t, buildRuleSubjectJoinCondition(joins,
		[]*ruleInstanceResult{{InstanceID: "s3", Source: map[string]any{"order_id": "o3"}}}, nil))
	assert.Nil(t, buildRuleSubjectJoinCondition(joins, nil, nil))
}

func Test_buildRuleSubjectJoinCondition_ExpandsArrayToOr(t *testing.T) {
	joins := []ruleRelationJoin{
		{SubjectProperty: "order_id", SubjectField: "order_id",
			RelatedProperty: "invoice_order_id", RelatedField: "invoice_order_id"},
	}
	base := []*ruleInstanceResult{
		{InstanceID: "s1", Source: map[string]any{"order_id": []any{"o1", "o2"}}},
	}

	condition := buildRuleSubjectJoinCondition(joins, base, nil)
	require.NotNil(t, condition)
	assert.Equal(t, cond.OperationOr, condition.Operation)
	require.Len(t, condition.SubConds, 2)
}

func Test_directRelationMappings_AcceptsConcreteAndDecodedShapes(t *testing.T) {
	direct := []interfaces.Mapping{{
		SourceProp: interfaces.SimpleProperty{Name: "order_id"},
		TargetProp: interfaces.SimpleProperty{Name: "invoice_order_id"},
	}}
	relation := &interfaces.RelationType{
		RelationTypeWithKeyField: interfaces.RelationTypeWithKeyField{MappingRules: direct},
	}
	mappings, err := directRelationMappings(relation)
	require.NoError(t, err)
	require.Len(t, mappings, 1)
	assert.Equal(t, "order_id", mappings[0].SourceProp.Name)
	assert.Equal(t, "invoice_order_id", mappings[0].TargetProp.Name)

	pointerRelation := &interfaces.RelationType{
		RelationTypeWithKeyField: interfaces.RelationTypeWithKeyField{MappingRules: &direct},
	}
	mappings, err = directRelationMappings(pointerRelation)
	require.NoError(t, err)
	require.Len(t, mappings, 1)

	jsonRelation := &interfaces.RelationType{
		RelationTypeWithKeyField: interfaces.RelationTypeWithKeyField{
			MappingRules: []map[string]any{{
				"source_property": map[string]any{"name": "order_id"},
				"target_property": map[string]any{"name": "invoice_order_id"},
			}},
		},
	}
	mappings, err = directRelationMappings(jsonRelation)
	require.NoError(t, err)
	require.Len(t, mappings, 1)
	assert.Equal(t, "order_id", mappings[0].SourceProp.Name)
	assert.Equal(t, "invoice_order_id", mappings[0].TargetProp.Name)

	emptyRelation := &interfaces.RelationType{}
	mappings, err = directRelationMappings(emptyRelation)
	require.NoError(t, err)
	assert.Empty(t, mappings)
}
