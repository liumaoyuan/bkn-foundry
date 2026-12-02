// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package condition

import (
	"context"
	"fmt"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common"
)

// Comparison and range operators. They translate to OpenSearch range/exists queries and are used
// by threshold-style rules such as "amount > 1000".

type rangeCompareCond struct {
	mCfg             *CondCfg
	mFilterFieldName string
	mRangeKey        string // gt | gte | lt | lte
}

func newRangeCompareCond(cfg *CondCfg, fieldsMap map[string]*ViewField, rangeKey string) (Condition, error) {
	if cfg.ValueFrom != ValueFrom_Const {
		return nil, fmt.Errorf("condition [%s] does not support value_from type '%s'", cfg.Operation, cfg.ValueFrom)
	}
	if common.IsSlice(cfg.Value) {
		return nil, fmt.Errorf("condition [%s] only supports single value", cfg.Operation)
	}
	return &rangeCompareCond{
		mCfg:             cfg,
		mFilterFieldName: getFilterFieldName(cfg.Field, fieldsMap, false),
		mRangeKey:        rangeKey,
	}, nil
}

func (cond *rangeCompareCond) Convert(ctx context.Context, vectorizer func(ctx context.Context, words []string) ([]*VectorResp, error)) (string, error) {
	dslStr := fmt.Sprintf(`
					{
						"range": {
							"%s": {
								"%s": %s
							}
						}
					}`, cond.mFilterFieldName, cond.mRangeKey, formatRangeValue(cond.mCfg.Value))
	return dslStr, nil
}

func (cond *rangeCompareCond) Convert2SQL(ctx context.Context) (string, error) {
	operator := map[string]string{"gt": ">", "gte": ">=", "lt": "<", "lte": "<="}[cond.mRangeKey]
	return fmt.Sprintf(`"%s" %s %s`, cond.mFilterFieldName, operator, formatRangeValue(cond.mCfg.Value)), nil
}

func NewGtCond(ctx context.Context, cfg *CondCfg, fieldsMap map[string]*ViewField) (Condition, error) {
	return newRangeCompareCond(cfg, fieldsMap, "gt")
}

func NewGteCond(ctx context.Context, cfg *CondCfg, fieldsMap map[string]*ViewField) (Condition, error) {
	return newRangeCompareCond(cfg, fieldsMap, "gte")
}

func NewLtCond(ctx context.Context, cfg *CondCfg, fieldsMap map[string]*ViewField) (Condition, error) {
	return newRangeCompareCond(cfg, fieldsMap, "lt")
}

func NewLteCond(ctx context.Context, cfg *CondCfg, fieldsMap map[string]*ViewField) (Condition, error) {
	return newRangeCompareCond(cfg, fieldsMap, "lte")
}

// boundedRangeCond covers between/range (inclusive) and out_range (negated inclusive).
type boundedRangeCond struct {
	mCfg             *CondCfg
	mFilterFieldName string
	mNegate          bool
}

func newBoundedRangeCond(cfg *CondCfg, fieldsMap map[string]*ViewField, negate bool) (Condition, error) {
	if cfg.ValueFrom != ValueFrom_Const {
		return nil, fmt.Errorf("condition [%s] does not support value_from type '%s'", cfg.Operation, cfg.ValueFrom)
	}
	if !common.IsSlice(cfg.Value) {
		return nil, fmt.Errorf("condition [%s] requires a two-value array", cfg.Operation)
	}
	values := valueSlice(cfg.Value)
	if len(values) != 2 {
		return nil, fmt.Errorf("condition [%s] requires a two-value array", cfg.Operation)
	}
	return &boundedRangeCond{
		mCfg:             cfg,
		mFilterFieldName: getFilterFieldName(cfg.Field, fieldsMap, false),
		mNegate:          negate,
	}, nil
}

func (cond *boundedRangeCond) Convert(ctx context.Context, vectorizer func(ctx context.Context, words []string) ([]*VectorResp, error)) (string, error) {
	values := valueSlice(cond.mCfg.Value)
	rangeDSL := fmt.Sprintf(`
					{
						"range": {
							"%s": {
								"gte": %s,
								"lte": %s
							}
						}
					}`, cond.mFilterFieldName, formatRangeValue(values[0]), formatRangeValue(values[1]))
	if !cond.mNegate {
		return rangeDSL, nil
	}
	return fmt.Sprintf(`
					{
						"bool": {
							"must_not": [
								%s
							]
						}
					}`, rangeDSL), nil
}

func (cond *boundedRangeCond) Convert2SQL(ctx context.Context) (string, error) {
	values := valueSlice(cond.mCfg.Value)
	operator := "BETWEEN"
	if cond.mNegate {
		operator = "NOT BETWEEN"
	}
	return fmt.Sprintf(`"%s" %s %s AND %s`, cond.mFilterFieldName, operator,
		formatRangeValue(values[0]), formatRangeValue(values[1])), nil
}

func NewBetweenCond(ctx context.Context, cfg *CondCfg, fieldsMap map[string]*ViewField) (Condition, error) {
	return newBoundedRangeCond(cfg, fieldsMap, false)
}

func NewRangeCond(ctx context.Context, cfg *CondCfg, fieldsMap map[string]*ViewField) (Condition, error) {
	return newBoundedRangeCond(cfg, fieldsMap, false)
}

func NewOutRangeCond(ctx context.Context, cfg *CondCfg, fieldsMap map[string]*ViewField) (Condition, error) {
	return newBoundedRangeCond(cfg, fieldsMap, true)
}

// existCond covers exist/not_exist.
type existCond struct {
	mCfg             *CondCfg
	mFilterFieldName string
	mNegate          bool
}

func newExistCond(cfg *CondCfg, fieldsMap map[string]*ViewField, negate bool) (Condition, error) {
	return &existCond{
		mCfg:             cfg,
		mFilterFieldName: getFilterFieldName(cfg.Field, fieldsMap, false),
		mNegate:          negate,
	}, nil
}

func (cond *existCond) Convert(ctx context.Context, vectorizer func(ctx context.Context, words []string) ([]*VectorResp, error)) (string, error) {
	existDSL := fmt.Sprintf(`
					{
						"exists": {
							"field": "%s"
						}
					}`, cond.mFilterFieldName)
	if !cond.mNegate {
		return existDSL, nil
	}
	return fmt.Sprintf(`
					{
						"bool": {
							"must_not": [
								%s
							]
						}
					}`, existDSL), nil
}

func (cond *existCond) Convert2SQL(ctx context.Context) (string, error) {
	if cond.mNegate {
		return fmt.Sprintf(`"%s" IS NULL`, cond.mFilterFieldName), nil
	}
	return fmt.Sprintf(`"%s" IS NOT NULL`, cond.mFilterFieldName), nil
}

func NewExistCond(ctx context.Context, cfg *CondCfg, fieldsMap map[string]*ViewField) (Condition, error) {
	return newExistCond(cfg, fieldsMap, false)
}

func NewNotExistCond(ctx context.Context, cfg *CondCfg, fieldsMap map[string]*ViewField) (Condition, error) {
	return newExistCond(cfg, fieldsMap, true)
}

func formatRangeValue(value any) string {
	if text, ok := value.(string); ok {
		return fmt.Sprintf("%q", text)
	}
	return fmt.Sprint(value)
}

func valueSlice(value any) []any {
	switch values := value.(type) {
	case []any:
		return values
	case []string:
		result := make([]any, 0, len(values))
		for _, item := range values {
			result = append(result, item)
		}
		return result
	default:
		return nil
	}
}
