// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package local_index

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/common"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

func TestNormalizeDocumentFields(t *testing.T) {
	t.Run("calendar dates keep source days and durations remain source values", func(t *testing.T) {
		native := time.Date(2026, 10, 19, 0, 0, 0, 0, time.FixedZone("test", 8*3600))
		doc := map[string]any{"day": native}
		require.NoError(t, NormalizeDocumentFields(doc, []*interfaces.Property{{Name: "day", Type: interfaces.DataType_Date}}, nil))
		assert.Equal(t, "2026-10-19", doc["day"])
		for _, value := range []any{"100:00:00", "-01:02:03.400000", json.Number("43200123456")} {
			doc := map[string]any{"clock": value}
			require.NoError(t, NormalizeDocumentFields(doc, []*interfaces.Property{{Name: "clock", Type: interfaces.DataType_Time}}, nil))
			assert.Equal(t, value, doc["clock"])
		}
	})
	t.Run("normalizes source clocks and preserves other fields", func(t *testing.T) {
		for _, input := range []any{"12:00:00.100000", []byte("12:00:00.100"), time.Date(2026, 10, 19, 12, 0, 0, 100000000, time.UTC)} {
			doc := map[string]any{"clock": input, "label": "12:00:00.100", "empty": nil}
			require.NoError(t, NormalizeDocumentFields(doc, []*interfaces.Property{{Name: "clock", Type: interfaces.DataType_Time}, {Name: "label", Type: interfaces.DataType_String}, {Name: "empty", Type: interfaces.DataType_Time}, {Name: "missing", Type: interfaces.DataType_Time}}, nil))
			assert.Equal(t, "12:00:00.1", doc["clock"])
			assert.Equal(t, "12:00:00.100", doc["label"])
			assert.Nil(t, doc["empty"])
			assert.NotContains(t, doc, "missing")
		}
	})
	schema := []*interfaces.Property{
		{Name: "payload", Type: interfaces.DataType_Json},
		{Name: "name", Type: interfaces.DataType_String},
	}

	t.Run("normalizes nulls and preserves string contents through storage and preview", func(t *testing.T) {
		for _, tc := range []struct{ source, stored, preview any }{
			{nil, nil, nil}, {"null", nil, nil}, {[]byte("null"), nil, nil},
			{`"null"`, "null", "null"}, {`""`, "", ""}, {"", "", ""},
			{`"scalar"`, "scalar", "scalar"}, {`42`, json.Number("42"), "42"},
		} {
			document := map[string]any{"payload": tc.source}
			require.NoError(t, NormalizeDocumentFields(document, schema, nil))
			assert.Equal(t, tc.stored, document["payload"])
			encoded, err := json.Marshal(document)
			require.NoError(t, err)
			var stored map[string]any
			require.NoError(t, common.UnmarshalPreciseJSON(encoded, &stored))
			assert.Contains(t, stored, "payload")
			preview, err := common.JSONQueryValueText(stored["payload"])
			require.NoError(t, err)
			assert.Equal(t, tc.preview, preview)
		}
	})

	t.Run("normalizes objects JSON text bytes null and empty values", func(t *testing.T) {
		document := map[string]any{
			"object":  map[string]any{"region": "cn"},
			"payload": `{"region":"cn"}`,
			"name":    "unchanged",
		}
		schemaWithValues := append([]*interfaces.Property{}, schema...)
		schemaWithValues = append(schemaWithValues,
			&interfaces.Property{Name: "object", Type: interfaces.DataType_Json},
			&interfaces.Property{Name: "bytes", Type: interfaces.DataType_Json},
			&interfaces.Property{Name: "null_value", Type: interfaces.DataType_Json},
			&interfaces.Property{Name: "empty_value", Type: interfaces.DataType_Json},
		)
		document["bytes"] = []byte(`{"tier":2}`)
		document["null_value"] = "null"
		document["empty_value"] = "  "

		require.NoError(t, NormalizeDocumentFields(document, schemaWithValues, nil))
		assert.Equal(t, map[string]any{"region": "cn"}, document["object"])
		assert.Equal(t, map[string]any{"region": "cn"}, document["payload"])
		assert.Equal(t, map[string]any{"tier": json.Number("2")}, document["bytes"])
		assert.Nil(t, document["null_value"])
		assert.Equal(t, "  ", document["empty_value"])
		assert.Equal(t, "unchanged", document["name"])
	})

	t.Run("preserves heterogeneous nested values and all JSON roots", func(t *testing.T) {
		for _, text := range []string{`{"items":[{"sku":"BOX-01","count":2}]}`, `{"items":["SENSOR-A","SENSOR-B"]}`, `{"items":[]}`, `{"items":null}`, `[{"id":9007199254740993}]`, `"value"`, `true`, `42`, `null`} {
			t.Run(text, func(t *testing.T) {
				doc := map[string]any{"payload": text}
				require.NoError(t, NormalizeDocumentFields(doc, schema, nil))
				encoded, err := json.Marshal(doc["payload"])
				require.NoError(t, err)
				assert.JSONEq(t, text, string(encoded))
				if text == `[{"id":9007199254740993}]` {
					assert.Contains(t, string(encoded), "9007199254740993")
				}
			})
		}
		values := []any{map[string]any{"items": []any{"a", map[string]any{"sku": "b"}}}, []any{1, true}, true, int64(9007199254740993)}
		for _, value := range values {
			doc := map[string]any{"payload": value}
			require.NoError(t, NormalizeDocumentFields(doc, schema, nil))
			assert.Equal(t, value, doc["payload"])
		}
	})

	for name, value := range map[string]any{
		"invalid JSON":         `{`,
		"unsupported Go value": make(chan int),
	} {
		t.Run(name, func(t *testing.T) {
			document := map[string]any{"payload": value}

			err := NormalizeDocumentFields(document, schema, nil)

			require.Error(t, err)
			assert.ErrorContains(t, err, `JSON field "payload"`)
		})
	}
}

func TestNormalizeTemporalValue(t *testing.T) {
	for _, tc := range []struct {
		name, fieldType, logicalType string
		input, want                  any
	}{
		{"source calendar day", interfaces.DataType_Date, "", time.Date(2026, 10, 19, 0, 0, 0, 0, time.FixedZone("test", 8*3600)), "2026-10-19"},
		{"CDC days", interfaces.DataType_Date, "io.debezium.time.Date", json.Number("20745"), "2026-10-19"},
		{"Connect days", interfaces.DataType_Date, "org.apache.kafka.connect.data.Date", json.Number("-1"), "1969-12-31"},
		{"unknown date unit", interfaces.DataType_Date, "", json.Number("20745"), json.Number("20745")},
		{"milliseconds", interfaces.DataType_Time, "io.debezium.time.Time", json.Number("43200123"), "12:00:00.123"},
		{"Connect milliseconds", interfaces.DataType_Time, "org.apache.kafka.connect.data.Time", json.Number("43200123"), "12:00:00.123"},
		{"microseconds", interfaces.DataType_Time, "io.debezium.time.MicroTime", json.Number("43200123456"), "12:00:00.123456"},
		{"nanoseconds", interfaces.DataType_Time, "io.debezium.time.NanoTime", json.Number("43200123456789"), "12:00:00.123456789"},
		{"last microsecond", interfaces.DataType_Time, "io.debezium.time.MicroTime", json.Number("86399999999"), "23:59:59.999999"},
		{"zero", interfaces.DataType_Time, "io.debezium.time.MicroTime", json.Number("0"), "00:00:00"},
		{"unknown time unit", interfaces.DataType_Time, "unknown", json.Number("43200123456"), json.Number("43200123456")},
		{"negative duration", interfaces.DataType_Time, "io.debezium.time.MicroTime", json.Number("-3600000000"), json.Number("-3600000000")},
		{"over day duration", interfaces.DataType_Time, "io.debezium.time.MicroTime", json.Number("86400000000"), json.Number("86400000000")},
		{"unsupported source precision", interfaces.DataType_Time, "", "12:00:00.1234567891", "12:00:00.1234567891"},
		{"long source time", interfaces.DataType_Time, "", "100:00:00", "100:00:00"},
		{"negative source time", interfaces.DataType_Time, "", "-01:02:03.400000", "-01:02:03.400000"},
		{"calendar bytes", interfaces.DataType_Date, "", []byte("2026-10-19"), "2026-10-19"},
		{"serialized native clock", interfaces.DataType_Time, "", "0000-01-01T12:00:00.100000+08:00", "12:00:00.1"},
		{"noninteger", interfaces.DataType_Time, "io.debezium.time.MicroTime", json.Number("1.5"), json.Number("1.5")},
		{"overflow", interfaces.DataType_Time, "io.debezium.time.MicroTime", json.Number("9223372036854775808"), json.Number("9223372036854775808")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, normalizeTemporalValue(tc.fieldType, tc.input, tc.logicalType))
		})
	}
}
