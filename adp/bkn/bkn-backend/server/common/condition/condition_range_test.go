// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package condition

import (
	"context"
	"testing"

	. "github.com/smartystreets/goconvey/convey"

	dtype "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/data_type"
)

func TestRangeAndExistConditions(t *testing.T) {
	ctx := context.Background()
	fieldsMap := map[string]*ViewField{
		"amount": {Name: "amount", Type: "double"},
		"name":   {Name: "name", Type: dtype.DATATYPE_STRING},
	}

	convert := func(cfg *CondCfg) string {
		condition, err := NewCondition(ctx, cfg, CUSTOM, fieldsMap)
		So(err, ShouldBeNil)
		dsl, err := condition.Convert(ctx, nil)
		So(err, ShouldBeNil)
		return dsl
	}

	Convey("comparison operators emit range queries", t, func() {
		cases := []struct {
			operation string
			rangeKey  string
		}{
			{OperationGt, "gt"},
			{OperationGte, "gte"},
			{OperationLt, "lt"},
			{OperationLte, "lte"},
		}
		for _, item := range cases {
			dsl := convert(&CondCfg{
				Field:       "amount",
				Operation:   item.operation,
				ValueOptCfg: ValueOptCfg{ValueFrom: ValueFrom_Const, Value: 1000},
			})
			So(dsl, ShouldContainSubstring, `"range"`)
			So(dsl, ShouldContainSubstring, `"`+item.rangeKey+`": 1000`)
		}
	})

	Convey("comparison operators reject slice and field values", t, func() {
		_, err := NewGtCond(ctx, &CondCfg{
			Field: "amount", Operation: OperationGt,
			ValueOptCfg: ValueOptCfg{ValueFrom: ValueFrom_Const, Value: []any{1, 2}},
		}, fieldsMap)
		So(err, ShouldNotBeNil)

		_, err = NewGtCond(ctx, &CondCfg{
			Field: "amount", Operation: OperationGt,
			ValueOptCfg: ValueOptCfg{ValueFrom: ValueFrom_Field, Value: "other"},
		}, fieldsMap)
		So(err, ShouldNotBeNil)
	})

	Convey("between and range emit inclusive bounds", t, func() {
		for _, operation := range []string{OperationBetween, OperationRange} {
			dsl := convert(&CondCfg{
				Field:       "amount",
				Operation:   operation,
				ValueOptCfg: ValueOptCfg{ValueFrom: ValueFrom_Const, Value: []any{10, 20}},
			})
			So(dsl, ShouldContainSubstring, `"gte": 10`)
			So(dsl, ShouldContainSubstring, `"lte": 20`)
		}
	})

	Convey("out_range negates the range", t, func() {
		dsl := convert(&CondCfg{
			Field:       "amount",
			Operation:   OperationOutRange,
			ValueOptCfg: ValueOptCfg{ValueFrom: ValueFrom_Const, Value: []string{"a", "b"}},
		})
		So(dsl, ShouldContainSubstring, `"must_not"`)
		So(dsl, ShouldContainSubstring, `"gte": "a"`)
	})

	Convey("exist and not_exist emit exists queries", t, func() {
		dsl := convert(&CondCfg{Field: "name", Operation: OperationExist})
		So(dsl, ShouldContainSubstring, `"exists"`)

		dsl = convert(&CondCfg{Field: "name", Operation: OperationNotExist})
		So(dsl, ShouldContainSubstring, `"must_not"`)
	})
}
