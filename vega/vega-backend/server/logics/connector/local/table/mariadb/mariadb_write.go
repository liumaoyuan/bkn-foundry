// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package mariadb

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	sq "github.com/Masterminds/squirrel"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/common"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/logics/filter_condition"
)

// rowWriteSchema resolves the logical field names and source column names used
// by row writes. Primary keys are always stored as logical property names.
type rowWriteSchema struct {
	properties map[string]*interfaces.Property
	primary    []*interfaces.Property
}

// resolveRowWriteSchema validates that the resource exposes a source table and
// a usable schema, then resolves primary key metadata.
func (c *MariaDBConnector) resolveRowWriteSchema(resource *interfaces.Resource) (*rowWriteSchema, error) {
	if resource == nil || strings.TrimSpace(resource.SourceIdentifier) == "" {
		return nil, interfaces.NewRowWriteError(interfaces.RowWriteInvalidResource, "", nil)
	}
	if len(resource.SchemaDefinition) == 0 {
		return nil, interfaces.NewRowWriteError(interfaces.RowWriteInvalidResource, "", nil)
	}

	schema := &rowWriteSchema{
		properties: make(map[string]*interfaces.Property, len(resource.SchemaDefinition)),
	}
	for _, property := range resource.SchemaDefinition {
		if property == nil {
			continue
		}
		if _, duplicated := schema.properties[property.Name]; !duplicated {
			schema.properties[property.Name] = property
		}
	}
	if len(schema.properties) == 0 {
		return nil, interfaces.NewRowWriteError(interfaces.RowWriteInvalidResource, "", nil)
	}

	primaryNames, ok := interfaces.ResolvePrimaryKeyFields(resource)
	if !ok {
		return nil, interfaces.NewRowWriteError(interfaces.RowWritePrimaryKeyUnavailable, "", nil)
	}
	for _, name := range primaryNames {
		property := schema.property(name)
		if property == nil {
			// Primary key metadata that no longer matches the schema cannot drive
			// a WHERE clause; reject instead of writing by a partial identity.
			return nil, interfaces.NewRowWriteError(interfaces.RowWritePrimaryKeyUnavailable, name, nil)
		}
		schema.primary = append(schema.primary, property)
	}
	if len(schema.primary) == 0 {
		return nil, interfaces.NewRowWriteError(interfaces.RowWritePrimaryKeyUnavailable, "", nil)
	}
	return schema, nil
}

// property resolves a logical field name, accepting the original source column
// name as an alias for callers that hold discovered metadata.
func (s *rowWriteSchema) property(name string) *interfaces.Property {
	name = strings.TrimSpace(name)
	if property, ok := s.properties[name]; ok {
		return property
	}
	for _, property := range s.properties {
		if mariadbOriginalName(property) == name {
			return property
		}
	}
	return nil
}

func (s *rowWriteSchema) isPrimary(property *interfaces.Property) bool {
	for _, primary := range s.primary {
		if primary == property {
			return true
		}
	}
	return false
}

// buildIdentity validates that identity covers every primary key and resolves
// the bound values in primary key order.
func (s *rowWriteSchema) buildIdentity(identity map[string]any) ([]sq.Sqlizer, error) {
	if len(identity) == 0 {
		return nil, interfaces.NewRowWriteError(interfaces.RowWriteIdentityIncomplete, "", nil)
	}
	for name := range identity {
		property := s.property(name)
		if property == nil {
			return nil, interfaces.NewRowWriteError(interfaces.RowWriteUnknownField, name, nil)
		}
		if !s.isPrimary(property) {
			return nil, interfaces.NewRowWriteError(interfaces.RowWriteIdentityNonKey, property.Name, nil)
		}
	}

	conditions := make([]sq.Sqlizer, 0, len(s.primary))
	for _, primary := range s.primary {
		value, exists := identity[primary.Name]
		if !exists {
			value, exists = identity[mariadbOriginalName(primary)]
		}
		if !exists || value == nil {
			return nil, interfaces.NewRowWriteError(interfaces.RowWriteIdentityIncomplete, primary.Name, nil)
		}
		normalized, err := normalizeRowValue(primary, value)
		if err != nil {
			return nil, err
		}
		conditions = append(conditions, sq.Eq{mariadbQuoteIdent(mariadbOriginalName(primary)): normalized})
	}
	return conditions, nil
}

// UpdateRow updates one row identified by the complete primary key.
func (c *MariaDBConnector) UpdateRow(ctx context.Context, resource *interfaces.Resource,
	identity map[string]any, patch map[string]any) (int64, error) {
	schema, err := c.resolveRowWriteSchema(resource)
	if err != nil {
		return 0, err
	}
	if len(patch) == 0 {
		return 0, interfaces.NewRowWriteError(interfaces.RowWriteEmptyPatch, "", nil)
	}

	conditions, err := schema.buildIdentity(identity)
	if err != nil {
		return 0, err
	}

	names := make([]string, 0, len(patch))
	for name := range patch {
		names = append(names, name)
	}
	sort.Strings(names)

	builder := sq.Update(resource.SourceIdentifier)
	for _, name := range names {
		property := schema.property(name)
		if property == nil {
			return 0, interfaces.NewRowWriteError(interfaces.RowWriteUnknownField, name, nil)
		}
		if schema.isPrimary(property) {
			return 0, interfaces.NewRowWriteError(interfaces.RowWriteImmutableField, property.Name, nil)
		}
		value, err := normalizeRowValue(property, patch[name])
		if err != nil {
			return 0, err
		}
		builder = builder.Set(mariadbQuoteIdent(mariadbOriginalName(property)), value)
	}
	for _, condition := range conditions {
		builder = builder.Where(condition)
	}

	return c.executeRowWrite(ctx, builder, resource.SourceIdentifier, "update")
}

// InsertRow inserts one row and returns the primary key values when the input
// or the driver-generated identifier provides them.
func (c *MariaDBConnector) InsertRow(ctx context.Context, resource *interfaces.Resource,
	values map[string]any) (map[string]any, error) {
	schema, err := c.resolveRowWriteSchema(resource)
	if err != nil {
		return nil, err
	}

	if len(values) == 0 {
		return nil, interfaces.NewRowWriteError(interfaces.RowWriteEmptyValues, "", nil)
	}

	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)

	columns := make([]string, 0, len(names))
	bound := make([]any, 0, len(names))
	inserted := make(map[string]any, len(names))
	for _, name := range names {
		property := schema.property(name)
		if property == nil {
			return nil, interfaces.NewRowWriteError(interfaces.RowWriteUnknownField, name, nil)
		}
		value, err := normalizeRowValue(property, values[name])
		if err != nil {
			return nil, err
		}
		columns = append(columns, mariadbQuoteIdent(mariadbOriginalName(property)))
		bound = append(bound, value)
		inserted[property.Name] = value
	}

	query, args, err := sq.Insert(resource.SourceIdentifier).
		Columns(columns...).
		Values(bound...).
		ToSql()
	if err != nil {
		return nil, fmt.Errorf("build insert row SQL: %w", err)
	}
	result, err := c.db.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("insert row into %s: %w", resource.SourceIdentifier,
			sourceForbiddenError("write", err))
	}

	identity := make(map[string]any, len(schema.primary))
	complete := true
	for _, primary := range schema.primary {
		value, exists := inserted[primary.Name]
		if !exists || value == nil {
			complete = false
			break
		}
		identity[primary.Name] = value
	}
	if complete {
		return identity, nil
	}

	// A single generated key (typically AUTO_INCREMENT) can be reported by the
	// driver. Composite keys must be supplied by the caller.
	if len(schema.primary) == 1 {
		if generated, lastErr := result.LastInsertId(); lastErr == nil && generated > 0 {
			identity[schema.primary[0].Name] = generated
			return identity, nil
		}
	}
	return map[string]any{}, nil
}

// DeleteRow deletes one row identified by the complete primary key.
func (c *MariaDBConnector) DeleteRow(ctx context.Context, resource *interfaces.Resource,
	identity map[string]any) (int64, error) {
	schema, err := c.resolveRowWriteSchema(resource)
	if err != nil {
		return 0, err
	}
	conditions, err := schema.buildIdentity(identity)
	if err != nil {
		return 0, err
	}

	builder := sq.Delete(resource.SourceIdentifier)
	for _, condition := range conditions {
		builder = builder.Where(condition)
	}
	return c.executeRowWrite(ctx, builder, resource.SourceIdentifier, "delete")
}

// executeRowWrite runs one single-row statement and returns the affected count.
func (c *MariaDBConnector) executeRowWrite(ctx context.Context, builder sq.Sqlizer,
	sourceIdentifier, operation string) (int64, error) {
	query, args, err := builder.ToSql()
	if err != nil {
		return 0, fmt.Errorf("build %s row SQL: %w", operation, err)
	}
	result, err := c.db.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("%s row in %s: %w", operation, sourceIdentifier,
			sourceForbiddenError("write", err))
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("%s row in %s: read affected rows: %w", operation, sourceIdentifier, err)
	}
	return affected, nil
}

// normalizeRowValue converts a decoded JSON value to a driver-bound value for
// the declared field type. nil is preserved so the database can apply defaults
// or reject a NOT NULL column.
func normalizeRowValue(property *interfaces.Property, value any) (any, error) {
	if value == nil {
		return nil, nil
	}

	invalid := func(reason string, cause error) error {
		return interfaces.NewRowWriteError(interfaces.RowWriteInvalidValue, property.Name,
			fmt.Errorf("%s: %w", reason, cause))
	}

	switch property.Type {
	case interfaces.DataType_Integer, interfaces.DataType_UnsignedInteger, interfaces.DataType_LargeInteger:
		integer, ok := common.NumberAsInt64(value)
		if !ok {
			return nil, invalid("integer value expected", fmt.Errorf("got %T", value))
		}
		if property.Type == interfaces.DataType_UnsignedInteger && integer < 0 {
			return nil, invalid("unsigned integer value expected", fmt.Errorf("got %d", integer))
		}
		return integer, nil

	case interfaces.DataType_Float:
		number, ok := common.NumberAsFloat64(value)
		if !ok {
			return nil, invalid("float value expected", fmt.Errorf("got %T", value))
		}
		return number, nil

	case interfaces.DataType_Decimal:
		text, err := decimalText(value)
		if err != nil {
			return nil, invalid("decimal value expected", err)
		}
		return text, nil

	case interfaces.DataType_String, interfaces.DataType_Text:
		switch text := value.(type) {
		case string:
			return text, nil
		case []byte:
			return string(text), nil
		default:
			return nil, invalid("string value expected", fmt.Errorf("got %T", value))
		}

	case interfaces.DataType_Boolean:
		switch boolean := value.(type) {
		case bool:
			return boolean, nil
		case json.Number:
			if integer, err := boolean.Int64(); err == nil && (integer == 0 || integer == 1) {
				return integer == 1, nil
			}
		}
		return nil, invalid("boolean value expected", fmt.Errorf("got %T", value))

	case interfaces.DataType_Date, interfaces.DataType_Datetime, interfaces.DataType_Time:
		parsed, err := filter_condition.ParseTemporalValue(property.Type, value, common.ServerTimeZone())
		if err != nil {
			return nil, invalid("invalid temporal value", err)
		}
		return parsed, nil

	case interfaces.DataType_Timestamp:
		// TIMESTAMP shares the datetime input contract; the session time zone is
		// configured by the connector DSN.
		parsed, err := filter_condition.ParseTemporalValue(interfaces.DataType_Datetime, value, common.ServerTimeZone())
		if err != nil {
			return nil, invalid("invalid timestamp value", err)
		}
		return parsed, nil

	case interfaces.DataType_Json:
		switch raw := value.(type) {
		case string:
			return raw, nil
		case []byte:
			return string(raw), nil
		default:
			encoded, err := json.Marshal(value)
			if err != nil {
				return nil, invalid("JSON value cannot be encoded", err)
			}
			return string(encoded), nil
		}

	case interfaces.DataType_Binary:
		switch raw := value.(type) {
		case []byte:
			return raw, nil
		case string:
			return []byte(raw), nil
		default:
			return nil, invalid("binary value expected", fmt.Errorf("got %T", value))
		}
	}

	return nil, interfaces.NewRowWriteError(interfaces.RowWriteInvalidValue, property.Name,
		fmt.Errorf("field type %q cannot be written", property.Type))
}

// decimalText preserves precision by sending exact numeric text to the driver.
func decimalText(value any) (string, error) {
	switch number := value.(type) {
	case json.Number:
		return number.String(), nil
	case string:
		text := strings.TrimSpace(number)
		if _, err := strconv.ParseFloat(text, 64); err != nil {
			return "", err
		}
		return text, nil
	case float64:
		return strconv.FormatFloat(number, 'f', -1, 64), nil
	case float32:
		return strconv.FormatFloat(float64(number), 'f', -1, 64), nil
	case int:
		return strconv.FormatInt(int64(number), 10), nil
	case int8:
		return strconv.FormatInt(int64(number), 10), nil
	case int16:
		return strconv.FormatInt(int64(number), 10), nil
	case int32:
		return strconv.FormatInt(int64(number), 10), nil
	case int64:
		return strconv.FormatInt(number, 10), nil
	case uint:
		return strconv.FormatUint(uint64(number), 10), nil
	case uint8:
		return strconv.FormatUint(uint64(number), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(number), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(number), 10), nil
	case uint64:
		return strconv.FormatUint(number, 10), nil
	default:
		return "", fmt.Errorf("got %T", value)
	}
}
