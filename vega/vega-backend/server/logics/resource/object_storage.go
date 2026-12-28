// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package resource

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"

	i "github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

// Probe a single persisted binding. The caller never supplies an SQL name or
// column definition. Only an owner-matched table can receive nullable columns.
func (rs *resourceService) InspectObjectStorage(ctx context.Context, id string, probe i.StorageProbe) (*i.StorageReport, error) {
	r, err := rs.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	out := &i.StorageReport{State: "external", Schema: r.Schema, Table: r.SourceIdentifier, Columns: len(r.SchemaDefinition)}
	if r.Category != i.ResourceCategoryTable || !r.Enabled {
		out.State = "not_writable"
		return out, nil
	}
	owned := r.SourceMetadata[ownerNetwork] == probe.Network && r.SourceMetadata[ownerObject] == probe.Object
	cat, err := rs.cs.InternalGetByID(ctx, r.CatalogID, true)
	if err != nil {
		return nil, err
	}
	if cat == nil || !cat.Enabled || cat.Type != i.CatalogTypePhysical || (owned && cat.Builtin) {
		return nil, unsupportedResourceUpdateError(ctx, "physical catalog unavailable")
	}
	out.CatalogName = cat.Name
	if !owned && cat.ConnectorType != "mysql" && cat.ConnectorType != "mariadb" && cat.ConnectorType != "postgresql" {
		return out, nil
	}
	connector, err := rs.cf.CreateConnectorInstance(ctx, cat.ConnectorType, cat.ConnectorCfg)
	if err != nil {
		return nil, tableConnectorCreationError(ctx, err)
	}
	defer func() { _ = connector.Close(ctx) }()
	ddl, ok := connector.(objectTableExtender)
	if !ok {
		return nil, unsupportedResourceUpdateError(ctx, "unsupported table connector")
	}
	var meta *i.TableMeta
	if owned {
		name := ownedTableName(r, probe.Object, ddl)
		if name == "" {
			out.State = "protected_binding"
			return out, nil
		}
		meta = &i.TableMeta{Name: name, Schema: r.Schema, Database: r.Schema}
	} else {
		meta, err = ddl.DecodeTableMeta(r.SourceMetadata)
		if err != nil || meta == nil || ddl.BuildSourceIdentifier(meta) != r.SourceIdentifier {
			// Some legacy external connectors expose only the quoted source
			// identifier. Never guess a table name or alter external schemas.
			return out, nil
		}
	}
	out.Table = meta.Name
	if err = connector.Connect(ctx); err != nil {
		return nil, tableSourceError(ctx, "connect to data source", err)
	}
	if err = ddl.GetTableMeta(ctx, meta, true); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			out.State = "table_unavailable"
			return out, nil
		}
		return nil, tableSourceError(ctx, "inspect table", err)
	}
	out.Columns = len(meta.Columns)
	if !owned {
		return out, nil
	}
	missing := inspectColumns(r, meta, ddl.MapType, out)
	if out.State != "missing_fields" || !probe.Repair {
		return out, nil
	}
	if err = rs.ps.CheckPermission(ctx, i.PermissionResource{Type: i.AUTH_RESOURCE_TYPE_RESOURCE, ID: id}, []string{i.OPERATION_TYPE_MODIFY}); err != nil {
		return nil, err
	}
	allowed, _, err := rs.cs.CheckCatalogPermission(ctx, r.CatalogID, []string{i.OPERATION_TYPE_RESOURCE_MANAGE}, true)
	if err != nil {
		return nil, err
	}
	if !allowed {
		return nil, unsupportedResourceUpdateError(ctx, "catalog resource management permission required")
	}
	if err = ddl.AddObjectColumns(ctx, r.Schema, meta.Name, missing); err != nil {
		return nil, tableSourceError(ctx, "restore object columns", err)
	}
	out.Columns += len(missing)
	out.Missing, out.State, out.Repaired = nil, "ready", true
	return out, nil
}

func inspectColumns(r *i.Resource, meta *i.TableMeta, mapType func(string) string, out *i.StorageReport) []*i.Property {
	out.State = "ready"
	if meta.TableType != i.TableTypeTable {
		out.State = "protected_binding"
		return nil
	}
	keys, _ := i.ResolvePrimaryKeyFields(r)
	if len(keys) != len(meta.PKs) {
		out.Conflicts = append(out.Conflicts, "PRIMARY KEY")
	}
	columns := make(map[string]string, len(meta.Columns))
	for _, col := range meta.Columns {
		columns[col.Name] = col.Type
	}
	var missing []*i.Property
	for _, field := range r.SchemaDefinition {
		if field == nil {
			out.State = "protected_binding"
			return nil
		}
		name := field.OriginalName
		if name == "" {
			name = field.Name
		}
		native, found := columns[name]
		key := slices.Contains(keys, field.Name)
		if (key && !slices.Contains(meta.PKs, name)) || (!found && (key || strings.TrimRight(name, "_") == "bkn_updated_at" || name != field.Name)) {
			out.Conflicts = append(out.Conflicts, name)
		} else if !found {
			out.Missing = append(out.Missing, name)
			missing = append(missing, field)
		} else if !compatibleColumn(field.Type, native, mapType(native)) {
			out.Conflicts = append(out.Conflicts, name)
		}
	}
	if len(out.Conflicts) != 0 {
		out.State = "schema_conflict"
	} else if len(missing) > 0 {
		out.State = "missing_fields"
	}
	return missing
}

// SQL storage types can represent several logical types. Accept the same
// native representations that the connector uses to create BKN tables.
func compatibleColumn(expected, native, mapped string) bool {
	if expected == mapped {
		return true
	}
	base, _, _ := strings.Cut(strings.ToLower(native), "(")
	switch expected {
	case i.DataType_Integer, i.DataType_LargeInteger:
		return base == "bigint" && !strings.Contains(strings.ToLower(native), "unsigned")
	case i.DataType_UnsignedInteger:
		return base == "bigint unsigned" || (base == "bigint" && strings.Contains(strings.ToLower(native), "unsigned"))
	case i.DataType_Ip, i.DataType_String:
		return base == "varchar" || base == "character varying"
	case i.DataType_Json:
		return base == "longtext" || base == "jsonb"
	case i.DataType_Boolean:
		return strings.EqualFold(native, "tinyint(1)")
	case i.DataType_Float:
		return base == "double" || base == "double precision"
	case i.DataType_Datetime, i.DataType_Timestamp:
		return base == "timestamp" || base == "timestamp without time zone" || base == "datetime"
	case i.DataType_Text:
		return base == "longtext"
	}
	return false
}
