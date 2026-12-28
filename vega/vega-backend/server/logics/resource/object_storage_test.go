// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package resource

import (
	"testing"

	"github.com/stretchr/testify/require"

	i "github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

type storageTestConnector struct{ objectTableExtender }

func (storageTestConnector) BuildSourceIdentifier(meta *i.TableMeta) string {
	return meta.Database + "." + meta.Name
}

func TestOnlyReproducibleTableIdentifiersCanBeExtended(t *testing.T) {
	resource := &i.Resource{ID: "01a2aae7-0637-7eba-b4c1-ccadaa457d8a", Schema: "demo"}
	for _, name := range append(physicalTableNames(resource.ID, "order"), autoPhysicalTableName(resource.ID)) {
		resource.SourceIdentifier = "demo." + name
		require.Equal(t, name, ownedTableName(resource, "order", storageTestConnector{}))
	}
	for _, other := range []string{"demo.orders", "other.o_order_ccadaa457d8a", "demo.o_user_ccadaa457d8a"} {
		resource.SourceIdentifier = other
		require.Empty(t, ownedTableName(resource, "order", storageTestConnector{}))
	}
}

func TestStorageProbeClassifiesDriftBeforeDDL(t *testing.T) {
	resource := &i.Resource{
		SourceMetadata: map[string]any{"primary_keys": []string{"number"}},
		SchemaDefinition: []*i.Property{
			{Name: "number", Type: i.DataType_String},
			{Name: "name", Type: i.DataType_String},
			{Name: "bkn_updated_at", Type: i.DataType_Datetime},
		},
	}
	meta := &i.TableMeta{TableType: i.TableTypeTable, PKs: []string{"number"}, Columns: []i.TableColumnMeta{
		{Name: "number", Type: "varchar(255)"}, {Name: "bkn_updated_at", Type: "datetime(6)"},
	}}
	mapType := func(s string) string { return s }
	out := &i.StorageReport{}
	add := inspectColumns(resource, meta, mapType, out)
	require.Equal(t, "missing_fields", out.State)
	require.Equal(t, []string{"name"}, out.Missing)
	require.Len(t, add, 1)
	meta.Columns = append(meta.Columns, i.TableColumnMeta{Name: "name", Type: "varchar(255)"})
	out = &i.StorageReport{}
	require.Empty(t, inspectColumns(resource, meta, mapType, out))
	require.Equal(t, "ready", out.State)
	meta.Columns[2].Type = "bigint"
	out = &i.StorageReport{}
	inspectColumns(resource, meta, mapType, out)
	require.Equal(t, "schema_conflict", out.State)
	meta.Columns = meta.Columns[:1]
	meta.PKs = nil
	out = &i.StorageReport{}
	inspectColumns(resource, meta, mapType, out)
	require.Equal(t, "schema_conflict", out.State)
	require.Contains(t, out.Conflicts, "bkn_updated_at")
	require.Contains(t, out.Conflicts, "number")
	meta.TableType = i.TableTypeView
	out = &i.StorageReport{}
	require.Empty(t, inspectColumns(resource, meta, mapType, out))
	require.Equal(t, "protected_binding", out.State)
}
