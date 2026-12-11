// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package catalog_ddl

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

func requireDDLReason(t *testing.T, err error, reason interfaces.CatalogDDLErrorReason) {
	t.Helper()
	var ddlErr *interfaces.CatalogDDLError
	require.ErrorAs(t, err, &ddlErr)
	assert.Equal(t, reason, ddlErr.Reason)
}

func TestValidateDDLName(t *testing.T) {
	t.Run("accepts underscore prefixed names and trims spaces", func(t *testing.T) {
		name, err := validateDDLNamespaceName("  _shop_2024  ")
		require.NoError(t, err)
		assert.Equal(t, "_shop_2024", name)
	})

	t.Run("rejects empty and over long names", func(t *testing.T) {
		_, err := validateDDLTableName("   ")
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidTable)

		_, err = validateDDLTableName(strings.Repeat("a", ddlIdentifierMaxLength+1))
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidTable)
	})

	t.Run("rejects unsafe characters", func(t *testing.T) {
		for _, value := range []string{"1orders", "order-items", "order items", "order`;drop"} {
			_, err := validateDDLColumnName("orders", value)
			requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)
		}
	})
}

func TestBuildDDLTableDefinition(t *testing.T) {
	t.Run("normalizes types and applies defaults", func(t *testing.T) {
		definition, err := buildDDLTableDefinition(&interfaces.CatalogDDLTableCreateRequest{
			Namespace: "shop",
			Name:      "orders",
			Columns: []*interfaces.CatalogDDLColumnRequest{
				{Name: "title", Type: " STRING "},
				{Name: "price", Type: interfaces.DataType_Decimal},
				{Name: "active", Type: interfaces.DataType_Boolean, Nullable: boolPtr(false)},
			},
		})
		require.NoError(t, err)
		assert.Equal(t, interfaces.DataType_String, definition.Columns[0].Type)
		assert.Equal(t, ddlDefaultStringLength, definition.Columns[0].Length)
		assert.Equal(t, ddlDefaultDecimalPrecision, definition.Columns[1].Precision)
		assert.True(t, definition.Columns[0].Nullable)
		assert.False(t, definition.Columns[2].Nullable)
	})

	t.Run("requires at least one column", func(t *testing.T) {
		_, err := buildDDLTableDefinition(&interfaces.CatalogDDLTableCreateRequest{
			Namespace: "shop", Name: "orders",
		})
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidTable)
	})

	t.Run("rejects case-insensitive duplicate columns", func(t *testing.T) {
		_, err := buildDDLTableDefinition(&interfaces.CatalogDDLTableCreateRequest{
			Namespace: "shop", Name: "orders",
			Columns: []*interfaces.CatalogDDLColumnRequest{
				{Name: "Title", Type: interfaces.DataType_String},
				{Name: "title", Type: interfaces.DataType_String},
			},
		})
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)
	})

	t.Run("rejects more than one auto_increment column", func(t *testing.T) {
		nullable := false
		_, err := buildDDLTableDefinition(&interfaces.CatalogDDLTableCreateRequest{
			Namespace: "shop", Name: "orders",
			Columns: []*interfaces.CatalogDDLColumnRequest{
				{Name: "id", Type: interfaces.DataType_LargeInteger, Nullable: &nullable,
					PrimaryKey: true, AutoIncrement: true},
				{Name: "seq", Type: interfaces.DataType_Integer, PrimaryKey: true, AutoIncrement: true},
			},
		})
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidTable)
	})
}

func TestBuildDDLColumnDefinition(t *testing.T) {
	t.Run("rejects unsupported type", func(t *testing.T) {
		_, err := buildDDLColumnDefinition(&interfaces.CatalogDDLColumnRequest{
			Name: "shape", Type: "geometry",
		}, "orders", true)
		requireDDLReason(t, err, interfaces.CatalogDDLUnsupportedType)
	})

	t.Run("rejects misplaced type parameters", func(t *testing.T) {
		_, err := buildDDLColumnDefinition(&interfaces.CatalogDDLColumnRequest{
			Name: "age", Type: interfaces.DataType_Integer, Length: 10,
		}, "orders", true)
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)

		_, err = buildDDLColumnDefinition(&interfaces.CatalogDDLColumnRequest{
			Name: "name", Type: interfaces.DataType_String, Precision: 10,
		}, "orders", true)
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)
	})

	t.Run("rejects scale above precision", func(t *testing.T) {
		_, err := buildDDLColumnDefinition(&interfaces.CatalogDDLColumnRequest{
			Name: "price", Type: interfaces.DataType_Decimal, Precision: 5, Scale: 6,
		}, "orders", true)
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)
	})

	t.Run("auto_increment requires integer primary key without default", func(t *testing.T) {
		_, err := buildDDLColumnDefinition(&interfaces.CatalogDDLColumnRequest{
			Name: "code", Type: interfaces.DataType_String, PrimaryKey: true, AutoIncrement: true,
		}, "orders", true)
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)

		_, err = buildDDLColumnDefinition(&interfaces.CatalogDDLColumnRequest{
			Name: "id", Type: interfaces.DataType_Integer, AutoIncrement: true,
		}, "orders", true)
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)

		defaultValue := "1"
		_, err = buildDDLColumnDefinition(&interfaces.CatalogDDLColumnRequest{
			Name: "id", Type: interfaces.DataType_Integer, PrimaryKey: true,
			AutoIncrement: true, DefaultValue: &defaultValue,
		}, "orders", true)
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)
	})

	t.Run("primary key forces NOT NULL", func(t *testing.T) {
		column, err := buildDDLColumnDefinition(&interfaces.CatalogDDLColumnRequest{
			Name: "id", Type: interfaces.DataType_LargeInteger, PrimaryKey: true,
		}, "orders", true)
		require.NoError(t, err)
		assert.False(t, column.Nullable)
		assert.True(t, column.PrimaryKey)
	})

	t.Run("adding a column rejects key and identity flags", func(t *testing.T) {
		_, err := buildDDLColumnDefinition(&interfaces.CatalogDDLColumnRequest{
			Name: "id", Type: interfaces.DataType_Integer, PrimaryKey: true,
		}, "orders", false)
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)

		_, err = buildDDLColumnDefinition(&interfaces.CatalogDDLColumnRequest{
			Name: "id", Type: interfaces.DataType_Integer, PrimaryKey: true, AutoIncrement: true,
		}, "orders", false)
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)
	})
}

func TestValidateDDLDefaultValue(t *testing.T) {
	t.Run("allows NULL only on nullable columns", func(t *testing.T) {
		value := "NULL"
		_, err := validateDDLDefaultValue("orders", "title", interfaces.DataType_String, &value, false)
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)

		result, err := validateDDLDefaultValue("orders", "title", interfaces.DataType_String, &value, true)
		require.NoError(t, err)
		assert.Equal(t, "NULL", *result)
	})

	t.Run("restricts temporal expressions to temporal types", func(t *testing.T) {
		value := "CURRENT_TIMESTAMP"
		_, err := validateDDLDefaultValue("orders", "title", interfaces.DataType_String, &value, true)
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)

		result, err := validateDDLDefaultValue("orders", "created_at",
			interfaces.DataType_Timestamp, &value, false)
		require.NoError(t, err)
		assert.Equal(t, value, *result)
	})

	t.Run("validates literals per type", func(t *testing.T) {
		cases := []struct {
			columnType string
			value      string
			wantErr    bool
		}{
			{interfaces.DataType_Integer, "42", false},
			{interfaces.DataType_Integer, "4.2", true},
			{interfaces.DataType_UnsignedInteger, "-1", true},
			{interfaces.DataType_Float, "1.5e3", false},
			{interfaces.DataType_Decimal, "12.50", false},
			{interfaces.DataType_Decimal, "12,5", true},
			{interfaces.DataType_Boolean, "true", false},
			{interfaces.DataType_Boolean, "yes", true},
			{interfaces.DataType_String, "it's fine", false},
		}
		for _, tc := range cases {
			value := tc.value
			_, err := validateDDLDefaultValue("orders", "col", tc.columnType, &value, true)
			if tc.wantErr {
				requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)
			} else {
				require.NoError(t, err, "value %q for %s", tc.value, tc.columnType)
			}
		}
	})
}

func TestConfirmDDLTarget(t *testing.T) {
	require.NoError(t, confirmDDLTarget("table", "orders", "orders", "orders"))

	err := confirmDDLTarget("table", "orders", "order", "orders")
	requireDDLReason(t, err, interfaces.CatalogDDLConfirmMismatch)
}

func boolPtr(value bool) *bool { return &value }
