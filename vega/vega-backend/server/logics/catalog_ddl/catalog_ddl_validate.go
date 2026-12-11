// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package catalog_ddl

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

const (
	// ddlIdentifierMaxLength keeps every identifier valid for both MariaDB (64)
	// and PostgreSQL (63).
	ddlIdentifierMaxLength = 63
	// ddlMaxColumns bounds one CREATE TABLE payload.
	ddlMaxColumns = 500
	// ddlDefaultStringLength is the VARCHAR length used when callers omit one.
	ddlDefaultStringLength = 255
	// ddlDefaultDecimalPrecision is the DECIMAL precision used when callers omit one.
	ddlDefaultDecimalPrecision = 10
	// ddlMaxDecimalPrecision matches MySQL's limit; PostgreSQL accepts it too.
	ddlMaxDecimalPrecision = 65
	// ddlMaxStringLength is the largest VARCHAR length accepted.
	ddlMaxStringLength = 65535
	// ddlMaxCommentLength bounds table, column and default text.
	ddlMaxCommentLength = 1024
)

var ddlIdentifierPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// ddlTypeWhitelist is the closed set of unified types accepted by DDL. Types
// outside this set have no safe cross-connector mapping.
var ddlTypeWhitelist = map[string]struct{}{
	interfaces.DataType_Integer:         {},
	interfaces.DataType_UnsignedInteger: {},
	interfaces.DataType_LargeInteger:    {},
	interfaces.DataType_Float:           {},
	interfaces.DataType_Decimal:         {},
	interfaces.DataType_String:          {},
	interfaces.DataType_Text:            {},
	interfaces.DataType_Date:            {},
	interfaces.DataType_Time:            {},
	interfaces.DataType_Datetime:        {},
	interfaces.DataType_Timestamp:       {},
	interfaces.DataType_Boolean:         {},
	interfaces.DataType_Binary:          {},
	interfaces.DataType_Json:            {},
}

var (
	ddlIntegerLiteralPattern = regexp.MustCompile(`^[+-]?[0-9]+$`)
	ddlDecimalLiteralPattern = regexp.MustCompile(`^[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)$`)
)

// validateDDLName normalizes and validates one identifier. The object and field
// names are used only in caller-safe details.
func validateDDLName(reason interfaces.CatalogDDLErrorReason, object, field, value string) (string, error) {
	trimmed := strings.TrimSpace(value)
	invalid := func(detail string) error {
		return interfaces.NewCatalogDDLError(reason, object, field, detail, nil)
	}
	if trimmed == "" {
		return "", invalid("must not be empty")
	}
	if len(trimmed) > ddlIdentifierMaxLength {
		return "", invalid(fmt.Sprintf("must be at most %d bytes", ddlIdentifierMaxLength))
	}
	if !ddlIdentifierPattern.MatchString(trimmed) {
		return "", invalid("must start with a letter or underscore and contain only letters, digits, and underscores")
	}
	return trimmed, nil
}

func validateDDLNamespaceName(value string) (string, error) {
	return validateDDLName(interfaces.CatalogDDLInvalidNamespace, "namespace", "namespace", value)
}

func validateDDLTableName(value string) (string, error) {
	return validateDDLName(interfaces.CatalogDDLInvalidTable, "table", "name", value)
}

func validateDDLColumnName(table, value string) (string, error) {
	return validateDDLName(interfaces.CatalogDDLInvalidColumn, table, "name", value)
}

// buildDDLTableDefinition validates a create-table request and converts it to
// the connector-facing definition.
func buildDDLTableDefinition(request *interfaces.CatalogDDLTableCreateRequest) (*interfaces.DDLTableDefinition, error) {
	if request == nil {
		return nil, interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidTable, "", "",
			"request body is required", nil)
	}
	namespace, err := validateDDLNamespaceName(request.Namespace)
	if err != nil {
		return nil, err
	}
	name, err := validateDDLTableName(request.Name)
	if err != nil {
		return nil, err
	}
	if len(request.Columns) == 0 {
		return nil, interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidTable, name, "columns",
			"at least one column is required", nil)
	}
	if len(request.Columns) > ddlMaxColumns {
		return nil, interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidTable, name, "columns",
			fmt.Sprintf("at most %d columns are allowed", ddlMaxColumns), nil)
	}

	columns := make([]*interfaces.DDLColumnDefinition, 0, len(request.Columns))
	seen := make(map[string]struct{}, len(request.Columns))
	autoIncrementColumns := 0
	for _, requested := range request.Columns {
		column, err := buildDDLColumnDefinition(requested, name, true)
		if err != nil {
			return nil, err
		}
		key := strings.ToLower(column.Name)
		if _, duplicated := seen[key]; duplicated {
			return nil, interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, name,
				column.Name, "duplicate column name", nil)
		}
		seen[key] = struct{}{}
		if column.AutoIncrement {
			autoIncrementColumns++
		}
		columns = append(columns, column)
	}
	if autoIncrementColumns > 1 {
		return nil, interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidTable, name, "columns",
			"at most one auto_increment column is allowed", nil)
	}
	comment, err := validateDDLComment(interfaces.CatalogDDLInvalidTable, name, "comment", request.Comment)
	if err != nil {
		return nil, err
	}

	return &interfaces.DDLTableDefinition{
		Namespace: namespace,
		Name:      name,
		Comment:   comment,
		Columns:   columns,
	}, nil
}

// buildDDLColumnDefinition validates one column request. allowKey is false when
// appending a column to an existing table, where key and identity changes are
// out of scope.
func buildDDLColumnDefinition(request *interfaces.CatalogDDLColumnRequest, table string,
	allowKey bool,
) (*interfaces.DDLColumnDefinition, error) {
	if request == nil {
		return nil, interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, table, "",
			"column is required", nil)
	}
	name, err := validateDDLColumnName(table, request.Name)
	if err != nil {
		return nil, err
	}

	columnType := strings.ToLower(strings.TrimSpace(request.Type))
	if _, ok := ddlTypeWhitelist[columnType]; !ok {
		return nil, interfaces.NewCatalogDDLError(interfaces.CatalogDDLUnsupportedType, table,
			name, fmt.Sprintf("type %q is not supported", request.Type), nil)
	}

	length, precision, scale, err := validateDDLTypeParameters(table, name, columnType, request)
	if err != nil {
		return nil, err
	}

	nullable := true
	if request.Nullable != nil {
		nullable = *request.Nullable
	}
	if request.PrimaryKey {
		nullable = false
	}
	if request.AutoIncrement {
		if !allowKey {
			return nil, interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, table, name,
				"auto_increment is not supported when adding a column", nil)
		}
		if !isDDLIntegerType(columnType) {
			return nil, interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, table, name,
				"auto_increment requires an integer type", nil)
		}
		if !request.PrimaryKey {
			return nil, interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, table, name,
				"auto_increment requires primary_key", nil)
		}
		if request.DefaultValue != nil {
			return nil, interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, table, name,
				"auto_increment cannot also declare a default value", nil)
		}
	}
	if !allowKey && request.PrimaryKey {
		return nil, interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, table, name,
			"primary_key is not supported when adding a column", nil)
	}

	defaultValue, err := validateDDLDefaultValue(table, name, columnType, request.DefaultValue, nullable)
	if err != nil {
		return nil, err
	}
	comment, err := validateDDLComment(interfaces.CatalogDDLInvalidColumn, table, name, request.Comment)
	if err != nil {
		return nil, err
	}

	return &interfaces.DDLColumnDefinition{
		Name:          name,
		Type:          columnType,
		Length:        length,
		Precision:     precision,
		Scale:         scale,
		Nullable:      nullable,
		PrimaryKey:    request.PrimaryKey,
		AutoIncrement: request.AutoIncrement,
		DefaultValue:  defaultValue,
		Comment:       comment,
	}, nil
}

// validateDDLTypeParameters applies per-type length/precision/scale rules and
// returns the normalized values.
func validateDDLTypeParameters(table, column, columnType string,
	request *interfaces.CatalogDDLColumnRequest,
) (length, precision, scale int, err error) {
	invalid := func(detail string) error {
		return interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, table, column, detail, nil)
	}
	switch columnType {
	case interfaces.DataType_String, interfaces.DataType_Binary:
		if request.Precision != 0 || request.Scale != 0 {
			return 0, 0, 0, invalid("precision and scale are only supported for decimal")
		}
		length = request.Length
		if length == 0 {
			length = ddlDefaultStringLength
		}
		if length < 1 || length > ddlMaxStringLength {
			return 0, 0, 0, invalid(fmt.Sprintf("length must be between 1 and %d", ddlMaxStringLength))
		}
		return length, 0, 0, nil

	case interfaces.DataType_Decimal:
		if request.Length != 0 {
			return 0, 0, 0, invalid("length is only supported for string and binary")
		}
		precision = request.Precision
		if precision == 0 {
			precision = ddlDefaultDecimalPrecision
		}
		scale = request.Scale
		if precision < 1 || precision > ddlMaxDecimalPrecision {
			return 0, 0, 0, invalid(fmt.Sprintf("precision must be between 1 and %d", ddlMaxDecimalPrecision))
		}
		if scale < 0 || scale > precision {
			return 0, 0, 0, invalid("scale must be between 0 and precision")
		}
		return 0, precision, scale, nil

	default:
		if request.Length != 0 || request.Precision != 0 || request.Scale != 0 {
			return 0, 0, 0, invalid("length, precision and scale are not supported for this type")
		}
		return 0, 0, 0, nil
	}
}

// validateDDLDefaultValue accepts only type-compatible literals or the closed
// temporal expression whitelist. Rendering and escaping happen in the
// connector, so this check is about semantics rather than SQL construction.
func validateDDLDefaultValue(table, column, columnType string, requested *string,
	nullable bool,
) (*string, error) {
	if requested == nil {
		return nil, nil
	}
	invalid := func(detail string) error {
		return interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, table, column, detail, nil)
	}
	value := strings.TrimSpace(*requested)
	if len(value) > ddlMaxCommentLength {
		return nil, invalid(fmt.Sprintf("default value must be at most %d bytes", ddlMaxCommentLength))
	}
	if strings.EqualFold(value, "NULL") {
		if !nullable {
			return nil, invalid("a NOT NULL column cannot default to NULL")
		}
		return &value, nil
	}
	if interfaces.IsDDLTemporalDefaultExpression(value) {
		if !interfaces.DataType_IsDate(columnType) {
			return nil, invalid("temporal default expressions require a date or time type")
		}
		return &value, nil
	}

	switch columnType {
	case interfaces.DataType_Integer, interfaces.DataType_UnsignedInteger,
		interfaces.DataType_LargeInteger:
		if !ddlIntegerLiteralPattern.MatchString(value) {
			return nil, invalid("integer default value expected")
		}
		if columnType == interfaces.DataType_UnsignedInteger && strings.HasPrefix(value, "-") {
			return nil, invalid("unsigned integer default value must not be negative")
		}
	case interfaces.DataType_Float:
		if _, err := strconv.ParseFloat(value, 64); err != nil {
			return nil, invalid("float default value expected")
		}
	case interfaces.DataType_Decimal:
		if !ddlDecimalLiteralPattern.MatchString(value) {
			return nil, invalid("decimal default value expected")
		}
	case interfaces.DataType_Boolean:
		switch strings.ToLower(value) {
		case "true", "false", "1", "0":
		default:
			return nil, invalid("boolean default value must be true, false, 1 or 0")
		}
	}
	return &value, nil
}

func validateDDLComment(reason interfaces.CatalogDDLErrorReason, object, field, value string) (string, error) {
	trimmed := strings.TrimSpace(value)
	if len(trimmed) > ddlMaxCommentLength {
		return "", interfaces.NewCatalogDDLError(reason, object, field,
			fmt.Sprintf("comment must be at most %d bytes", ddlMaxCommentLength), nil)
	}
	return trimmed, nil
}

func isDDLIntegerType(columnType string) bool {
	return columnType == interfaces.DataType_Integer ||
		columnType == interfaces.DataType_UnsignedInteger ||
		columnType == interfaces.DataType_LargeInteger
}

// validateDDLNamespaceRequest validates a namespace creation request.
func validateDDLNamespaceRequest(request *interfaces.CatalogDDLNamespaceCreateRequest) (string, error) {
	if request == nil {
		return "", interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidNamespace, "", "",
			"request body is required", nil)
	}
	return validateDDLNamespaceName(request.Namespace)
}

// confirmDDLTarget requires the destructive request to echo the exact target
// name. The object and field clarify which name is wrong.
func confirmDDLTarget(kind, object, confirmName, expected string) error {
	if strings.TrimSpace(confirmName) != expected {
		return interfaces.NewCatalogDDLError(interfaces.CatalogDDLConfirmMismatch, object, "confirm_name",
			fmt.Sprintf("confirm_name must exactly match the %s name %q", kind, expected), nil)
	}
	return nil
}
