// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package mariadb

import (
	"context"
	"fmt"
	"strings"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

// MariaDBConnector implements the optional structured DDL capability.
var _ interfaces.TableDDLConnector = (*MariaDBConnector)(nil)

// CreateNamespace creates a database. Namespace DDL is rejected when the
// catalog is scoped to configured databases: creating an unlisted database
// would silently fall outside the catalog's declared discovery scope.
func (c *MariaDBConnector) CreateNamespace(ctx context.Context, namespace string, ifNotExists bool) error {
	if err := c.checkNamespaceDDLTarget(namespace); err != nil {
		return err
	}
	statement := "CREATE DATABASE "
	if ifNotExists {
		statement += "IF NOT EXISTS "
	}
	statement += mariadbQuoteIdent(namespace) + " DEFAULT CHARACTER SET utf8mb4"
	return c.execDDL(ctx, "create namespace", statement)
}

// DropNamespace drops a database and everything inside it.
func (c *MariaDBConnector) DropNamespace(ctx context.Context, namespace string) error {
	if err := c.checkNamespaceDDLTarget(namespace); err != nil {
		return err
	}
	return c.execDDL(ctx, "drop namespace", "DROP DATABASE "+mariadbQuoteIdent(namespace))
}

// CreateTable creates one table from a validated definition.
func (c *MariaDBConnector) CreateTable(ctx context.Context, table *interfaces.DDLTableDefinition,
	ifNotExists bool,
) error {
	if table == nil {
		return interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidTable, "", "",
			"table definition is required", nil)
	}
	if err := c.checkTableDDLTarget(table.Namespace); err != nil {
		return err
	}

	fragments := make([]string, 0, len(table.Columns)+1)
	primaryKeys := make([]string, 0, len(table.Columns))
	var autoIncrementColumn string
	for _, column := range table.Columns {
		fragment, err := mariadbDDLColumnFragment(column)
		if err != nil {
			return err
		}
		fragments = append(fragments, fragment)
		if column.PrimaryKey {
			primaryKeys = append(primaryKeys, mariadbQuoteIdent(column.Name))
		}
		if column.AutoIncrement {
			autoIncrementColumn = column.Name
		}
	}
	if len(primaryKeys) > 0 {
		// MySQL requires an AUTO_INCREMENT column to lead some index; the
		// primary key is the only index this code creates.
		if autoIncrementColumn != "" {
			primaryKeys = mariadbDDLPutFirst(primaryKeys, mariadbQuoteIdent(autoIncrementColumn))
		}
		fragments = append(fragments, "PRIMARY KEY ("+strings.Join(primaryKeys, ", ")+")")
	}

	statement := "CREATE TABLE "
	if ifNotExists {
		statement += "IF NOT EXISTS "
	}
	statement += mariadbQuoteIdent(table.Namespace) + "." + mariadbQuoteIdent(table.Name)
	// MariaDB still defaults to latin1 in many releases; pin utf8mb4 so Chinese
	// comments and string defaults survive regardless of server defaults.
	statement += " (\n  " + strings.Join(fragments, ",\n  ") + "\n) DEFAULT CHARSET=utf8mb4"
	if table.Comment != "" {
		statement += " COMMENT=" + mariadbQuoteLiteral(table.Comment)
	}
	return c.execDDL(ctx, "create table", statement)
}

// DropTable drops one table in the given database.
func (c *MariaDBConnector) DropTable(ctx context.Context, namespace, table string) error {
	if err := c.checkTableDDLTarget(namespace); err != nil {
		return err
	}
	return c.execDDL(ctx, "drop table",
		"DROP TABLE "+mariadbQuoteIdent(namespace)+"."+mariadbQuoteIdent(table))
}

// AddColumn appends one column to an existing table.
func (c *MariaDBConnector) AddColumn(ctx context.Context, namespace, table string,
	column *interfaces.DDLColumnDefinition,
) error {
	if err := c.checkTableDDLTarget(namespace); err != nil {
		return err
	}
	if column == nil {
		return interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, table, "",
			"column definition is required", nil)
	}
	fragment, err := mariadbDDLColumnFragment(column)
	if err != nil {
		return err
	}
	return c.execDDL(ctx, "add column", "ALTER TABLE "+
		mariadbQuoteIdent(namespace)+"."+mariadbQuoteIdent(table)+" ADD COLUMN "+fragment)
}

// checkNamespaceDDLTarget rejects system databases and any namespace DDL while
// the connector has an explicit database scope.
func (c *MariaDBConnector) checkNamespaceDDLTarget(namespace string) error {
	if err := c.checkSystemNamespace(namespace); err != nil {
		return err
	}
	if c.config != nil && len(c.config.Databases) > 0 {
		return interfaces.NewCatalogDDLError(interfaces.CatalogDDLTargetNotAllowed, "namespace", "namespace",
			"namespace changes are disabled while the catalog is scoped to configured databases; adjust the database scope first", nil)
	}
	return nil
}

// checkTableDDLTarget rejects system databases and namespaces outside the
// configured database scope.
func (c *MariaDBConnector) checkTableDDLTarget(namespace string) error {
	if err := c.checkSystemNamespace(namespace); err != nil {
		return err
	}
	if c.config == nil || len(c.config.Databases) == 0 {
		return nil
	}
	for _, database := range c.config.Databases {
		if database == namespace {
			return nil
		}
	}
	return interfaces.NewCatalogDDLError(interfaces.CatalogDDLTargetNotAllowed, "namespace", "namespace",
		fmt.Sprintf("namespace %q is outside the configured database scope", namespace), nil)
}

func (c *MariaDBConnector) checkSystemNamespace(namespace string) error {
	for _, system := range SYSTEM_DBS {
		if strings.EqualFold(system, namespace) {
			return interfaces.NewCatalogDDLError(interfaces.CatalogDDLTargetNotAllowed, "namespace", "namespace",
				fmt.Sprintf("system database %q cannot be modified", namespace), nil)
		}
	}
	return nil
}

// execDDL runs one already-rendered statement. Only identifiers and literals
// built by this file reach it; no caller text is executed directly.
func (c *MariaDBConnector) execDDL(ctx context.Context, operation, statement string) error {
	if c.db == nil || !c.connected {
		return fmt.Errorf("connector %s is not connected", c.GetType())
	}
	if _, err := c.db.ExecContext(ctx, statement); err != nil {
		return sourceForbiddenError(operation, err)
	}
	return nil
}

// mariadbDDLColumnFragment renders one column definition.
func mariadbDDLColumnFragment(column *interfaces.DDLColumnDefinition) (string, error) {
	if column == nil {
		return "", interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, "", "",
			"column definition is required", nil)
	}
	columnType, err := mariadbDDLType(column)
	if err != nil {
		return "", err
	}

	fragment := mariadbQuoteIdent(column.Name) + " " + columnType
	if !column.Nullable {
		fragment += " NOT NULL"
	}
	if column.DefaultValue != nil {
		if column.Type == interfaces.DataType_Text || column.Type == interfaces.DataType_Json {
			return "", interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, "", column.Name,
				fmt.Sprintf("default values are not supported for %s columns on MariaDB", column.Type), nil)
		}
		literal, err := mariadbDDLDefaultLiteral(column)
		if err != nil {
			return "", err
		}
		fragment += " DEFAULT " + literal
	}
	if column.AutoIncrement {
		fragment += " AUTO_INCREMENT"
	}
	if column.Comment != "" {
		fragment += " COMMENT " + mariadbQuoteLiteral(column.Comment)
	}
	return fragment, nil
}

// mariadbDDLType maps one unified type to MariaDB/MySQL syntax.
func mariadbDDLType(column *interfaces.DDLColumnDefinition) (string, error) {
	switch column.Type {
	case interfaces.DataType_Integer:
		return "INT", nil
	case interfaces.DataType_UnsignedInteger:
		return "INT UNSIGNED", nil
	case interfaces.DataType_LargeInteger:
		return "BIGINT", nil
	case interfaces.DataType_Float:
		return "DOUBLE", nil
	case interfaces.DataType_Decimal:
		return fmt.Sprintf("DECIMAL(%d,%d)", column.Precision, column.Scale), nil
	case interfaces.DataType_String:
		return fmt.Sprintf("VARCHAR(%d)", column.Length), nil
	case interfaces.DataType_Text:
		return "TEXT", nil
	case interfaces.DataType_Date:
		return "DATE", nil
	case interfaces.DataType_Time:
		return "TIME", nil
	case interfaces.DataType_Datetime:
		return "DATETIME", nil
	case interfaces.DataType_Timestamp:
		return "TIMESTAMP", nil
	case interfaces.DataType_Boolean:
		return "TINYINT(1)", nil
	case interfaces.DataType_Binary:
		return fmt.Sprintf("VARBINARY(%d)", column.Length), nil
	case interfaces.DataType_Json:
		return "JSON", nil
	default:
		return "", interfaces.NewCatalogDDLError(interfaces.CatalogDDLUnsupportedType, "", column.Name,
			fmt.Sprintf("type %q cannot be mapped to MariaDB", column.Type), nil)
	}
}

// mariadbDDLDefaultLiteral renders a validated default value. Numeric literals
// stay bare; everything else is a single-quoted literal with embedded quotes
// doubled, so the value can never leave its literal context.
func mariadbDDLDefaultLiteral(column *interfaces.DDLColumnDefinition) (string, error) {
	value := strings.TrimSpace(*column.DefaultValue)
	if strings.EqualFold(value, "NULL") {
		return "NULL", nil
	}
	if interfaces.IsDDLTemporalDefaultExpression(value) {
		expression, ok := mariadbDDLTemporalDefault(column.Type, value)
		if !ok {
			return "", interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, "", column.Name,
				fmt.Sprintf("default expression %q is not valid for type %s on MariaDB", value, column.Type), nil)
		}
		return expression, nil
	}

	switch column.Type {
	case interfaces.DataType_Integer, interfaces.DataType_UnsignedInteger,
		interfaces.DataType_LargeInteger, interfaces.DataType_Float,
		interfaces.DataType_Decimal:
		return value, nil
	case interfaces.DataType_Boolean:
		if value == "1" || strings.EqualFold(value, "true") {
			return "1", nil
		}
		return "0", nil
	default:
		return mariadbQuoteLiteral(value), nil
	}
}

// mariadbDDLTemporalDefault canonicalizes an accepted expression for the
// column type; MySQL only accepts the type-specific keyword as a bare default.
func mariadbDDLTemporalDefault(columnType, value string) (string, bool) {
	normalized := strings.ToUpper(strings.TrimSpace(value))
	switch columnType {
	case interfaces.DataType_Date:
		if normalized == "CURRENT_DATE" || normalized == "CURRENT_DATE()" {
			return "CURRENT_DATE", true
		}
	case interfaces.DataType_Time:
		if normalized == "CURRENT_TIME" || normalized == "CURRENT_TIME()" {
			return "CURRENT_TIME", true
		}
	case interfaces.DataType_Datetime, interfaces.DataType_Timestamp:
		switch normalized {
		case "CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP()", "NOW()", "LOCALTIMESTAMP", "LOCALTIMESTAMP()":
			return "CURRENT_TIMESTAMP", true
		}
	}
	return "", false
}

// mariadbQuoteLiteral renders a single-quoted SQL string literal with every
// embedded single quote doubled.
func mariadbQuoteLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

// mariadbDDLPutFirst moves one key to the front, preserving the rest.
func mariadbDDLPutFirst(values []string, first string) []string {
	reordered := make([]string, 0, len(values))
	reordered = append(reordered, first)
	for _, value := range values {
		if value != first {
			reordered = append(reordered, value)
		}
	}
	return reordered
}
