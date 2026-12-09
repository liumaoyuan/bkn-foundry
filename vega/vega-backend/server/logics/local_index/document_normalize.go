// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package local_index

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/bytedance/sonic"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/common"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/logics/filter_condition"
)

// NormalizeDocumentFields 规范源端 JSON、日历日期与日内时间，不套用 HTTP 过滤输入的接受集。
// sourceTypes 来自 CDC 消息 schema；缺失逻辑类型时不猜测数字的时间单位。
// 构建任务与行写入共用该函数，保证同一源行写入本地索引后形态一致。
func NormalizeDocumentFields(document map[string]any, properties []*interfaces.Property, sourceTypes map[string]string) error {
	for _, property := range properties {
		if property == nil || (property.Type != interfaces.DataType_Json && property.Type != interfaces.DataType_Time && property.Type != interfaces.DataType_Date) {
			continue
		}
		value, exists := document[property.Name]
		if !exists || value == nil {
			continue
		}

		if property.Type == interfaces.DataType_Time || property.Type == interfaces.DataType_Date {
			logicalType := sourceTypes[property.Name]
			if logicalType == "" {
				logicalType = sourceTypes[property.OriginalName]
			}
			document[property.Name] = normalizeTemporalValue(property.Type, value, logicalType)
		} else {
			normalized, err := normalizeJSONValue(value)
			if err != nil {
				return fmt.Errorf("JSON field %q: %w", property.Name, err)
			}
			document[property.Name] = normalized
		}
	}
	return nil
}

// normalizeJSONValue 解析数据库返回的 JSON 文本或字节，也接受已解码的 JSON 值。
func normalizeJSONValue(value any) (any, error) {
	var text string
	switch typed := value.(type) {
	case string:
		text = typed
	case []byte:
		text = string(typed)
	default:
		// 已解码值保持原形；拒绝无法编码的值，避免在 bulk 写入时才发现。
		if _, err := sonic.Marshal(value); err != nil {
			return nil, fmt.Errorf("invalid JSON value: %w", err)
		}
		return value, nil
	}
	if strings.TrimSpace(text) == "" {
		return text, nil // 空字符串是内容，不用空值替代。
	}
	var parsed any
	if err := common.UnmarshalPreciseJSON([]byte(text), &parsed); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	return parsed, nil
}

// normalizeTemporalValue 只规范可识别的源端日期/日内时间。
// MySQL 的有符号时长、超 24 小时 TIME 以及未知表示保留源值，不能当作非法 HTTP 常量拒绝构建。
func normalizeTemporalValue(fieldType string, value any, logicalType string) any {
	layout := time.DateOnly
	if fieldType == interfaces.DataType_Time {
		layout = common.TimeLayout
	}
	if native, ok := value.(time.Time); ok {
		return native.Format(layout)
	}
	if raw, ok := value.([]byte); ok {
		value = string(raw)
	}
	if text, ok := value.(string); ok {
		// 源值超出 Go 时间精度时保留原文，不能让 time.Parse 静默截断。
		if err := filter_condition.ValidateTemporalPrecision(fieldType, text); err != nil {
			return value
		}
		if native, err := time.Parse(layout, text); err == nil {
			return native.Format(layout)
		}
		if native, err := time.Parse(time.RFC3339Nano, text); err == nil {
			return native.Format(layout)
		}
		return value
	}
	var number int64
	var ok bool
	if precise, preciseNumber := value.(json.Number); preciseNumber {
		var err error
		number, err = precise.Int64()
		ok = err == nil
	} else {
		number, ok = common.NumberAsInt64(value)
	}
	if !ok {
		return value
	}
	if fieldType == interfaces.DataType_Date {
		if (logicalType == "io.debezium.time.Date" || logicalType == "org.apache.kafka.connect.data.Date") && number >= math.MinInt64/86400 && number <= math.MaxInt64/86400 {
			day := time.Unix(number*86400, 0).UTC().Format(time.DateOnly)
			if len(day) == len(time.DateOnly) {
				return day
			}
		}
		return value
	}
	var unit time.Duration
	switch logicalType {
	case "io.debezium.time.Time", "org.apache.kafka.connect.data.Time":
		unit = time.Millisecond
	case "io.debezium.time.MicroTime":
		unit = time.Microsecond
	case "io.debezium.time.NanoTime":
		unit = time.Nanosecond
	}
	if unit != 0 && number >= 0 && number < int64(24*time.Hour/unit) {
		return time.Unix(0, number*int64(unit)).UTC().Format(common.TimeLayout)
	}
	return value
}
