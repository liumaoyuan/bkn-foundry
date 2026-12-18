// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package logics

import (
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
)

// NormalizeInstanceInteger preserves the same identity across writes and rule execution.
func NormalizeInstanceInteger(value any) (any, error) {
	switch typed := value.(type) {
	case json.Number:
		if parsed, err := typed.Int64(); err == nil {
			return parsed, nil
		}
		// Decimal and exponent forms must also be exact integers in the int64 range.
		if _, err := typed.Float64(); err != nil {
			return nil, err
		}
		parsed, ok := new(big.Rat).SetString(typed.String())
		if !ok || !parsed.IsInt() || !parsed.Num().IsInt64() {
			return nil, fmt.Errorf("value is not an int64")
		}
		return parsed.Num().Int64(), nil
	case float64:
		if math.Abs(typed) > 1<<53-1 || typed != math.Trunc(typed) {
			return nil, fmt.Errorf("value is not an integer")
		}
		return int64(typed), nil
	case float32:
		if math.Abs(float64(typed)) > 1<<24-1 || float64(typed) != math.Trunc(float64(typed)) {
			return nil, fmt.Errorf("value is not an integer")
		}
		return int64(typed), nil
	case int:
		return int64(typed), nil
	case int32:
		return int64(typed), nil
	case int64:
		return typed, nil
	case string:
		parsed, err := strconv.ParseInt(strings.TrimSpace(typed), 10, 64)
		if err != nil {
			return nil, err
		}
		return parsed, nil
	default:
		return nil, fmt.Errorf("unsupported integer value type %T", value)
	}
}
