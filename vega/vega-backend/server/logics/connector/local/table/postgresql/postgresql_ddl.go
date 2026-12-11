// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package postgresql

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/lib/pq"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

// PostgresqlConnector implements the optional structured DDL capability.
var _ interfaces.TableDDLConnector = (*PostgresqlConnector)(nil)

// pgSourcePrivilegeCodes are SQLSTATE values that mean the configured account
// was refused rather than the server failing.
var pgSourcePrivilegeCodes = map[string]struct{}{
	"42501": {}, // insufficient_privilege
	"28000": {}, // invalid_authorization_specification
	"28P01": {}, // invalid_password
}

// pgSourceForbiddenError converts a driver refusal into a typed error without
// repeating the driver message, which may quote the account or statement.
func pgSourceForbiddenError(operation string, err error) error {
	var pgErr *pq.Error
	if !errors.As(err, &pgErr) {
		return err
	}
	if _, denied := pgSourcePrivilegeCodes[string(pgErr.Code)]; !denied {
		return err
	}
	return interfaces.NewSourceForbiddenError(
		fmt.Sprintf("%s privilege denied (source error %s)", operation, pgErr.Code), err)
}

// CreateNamespace creates a schema. Namespace DDL is rejected when the catalog
// is scoped to configured schemas. PostgreSQL CREATE DATABASE needs a new
// connection to the created database, so it stays out of scope for now.
func (c *PostgresqlConnector) CreateNamespace(ctx context.Context, namespace string, ifNotExists bool) error {
	if err := c.checkNamespaceDDLTarget(namespace); err != nil {
		return err
	}
	statement := "CREATE SCHEMA "
	if ifNotExists {
		statement += "IF NOT EXISTS "
	}
	statement += pgQuoteIdent(namespace)
	return c.execDDL(ctx, "create namespace", statement)
}

// DropNamespace drops a schema and every object inside it.
func (c *PostgresqlConnector) DropNamespace(ctx context.Context, namespace string) error {
	if err := c.checkNamespaceDDLTarget(namespace); err != nil {
		return err
	}
	return c.execDDL(ctx, "drop namespace",
		"DROP SCHEMA "+pgQuoteIdent(namespace)+" CASCADE")
}

// CreateTable creates one table and applies table and column comments in the
// same transaction; PostgreSQL has no inline comment syntax.
func (c *PostgresqlConnector) CreateTable(ctx context.Context, table *interfaces.DDLTableDefinition,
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
	for _, column := range table.Columns {
		fragment, err := pgDDLColumnFragment(column)
		if err != nil {
			return err
		}
		fragments = append(fragments, fragment)
		if column.PrimaryKey {
			primaryKeys = append(primaryKeys, pgQuoteIdent(column.Name))
		}
	}
	if len(primaryKeys) > 0 {
		fragments = append(fragments, "PRIMARY KEY ("+strings.Join(primaryKeys, ", ")+")")
	}

	qualified := pgQuoteIdent(table.Namespace) + "." + pgQuoteIdent(table.Name)
	statement := "CREATE TABLE "
	if ifNotExists {
		statement += "IF NOT EXISTS "
	}
	statement += qualified + " (\n  " + strings.Join(fragments, ",\n  ") + "\n)"

	statements := []string{statement}
	if table.Comment != "" {
		statements = append(statements,
			"COMMENT ON TABLE "+qualified+" IS "+pgQuoteLiteral(table.Comment))
	}
	for _, column := range table.Columns {
		if column.Comment != "" {
			statements = append(statements, "COMMENT ON COLUMN "+qualified+"."+
				pgQuoteIdent(column.Name)+" IS "+pgQuoteLiteral(column.Comment))
		}
	}
	return c.execDDLTransaction(ctx, "create table", statements...)
}

// DropTable drops one table in the given schema.
func (c *PostgresqlConnector) DropTable(ctx context.Context, namespace, table string) error {
	if err := c.checkTableDDLTarget(namespace); err != nil {
		return err
	}
	return c.execDDL(ctx, "drop table",
		"DROP TABLE "+pgQuoteIdent(namespace)+"."+pgQuoteIdent(table))
}

// AddColumn appends one column and applies its comment in one transaction.
func (c *PostgresqlConnector) AddColumn(ctx context.Context, namespace, table string,
	column *interfaces.DDLColumnDefinition,
) error {
	if err := c.checkTableDDLTarget(namespace); err != nil {
		return err
	}
	if column == nil {
		return interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, table, "",
			"column definition is required", nil)
	}
	fragment, err := pgDDLColumnFragment(column)
	if err != nil {
		return err
	}
	qualified := pgQuoteIdent(namespace) + "." + pgQuoteIdent(table)
	statements := []string{"ALTER TABLE " + qualified + " ADD COLUMN " + fragment}
	if column.Comment != "" {
		statements = append(statements, "COMMENT ON COLUMN "+qualified+"."+
			pgQuoteIdent(column.Name)+" IS "+pgQuoteLiteral(column.Comment))
	}
	return c.execDDLTransaction(ctx, "add column", statements...)
}

// checkNamespaceDDLTarget rejects system schemas and any namespace DDL while
// the connector has an explicit schema scope.
func (c *PostgresqlConnector) checkNamespaceDDLTarget(namespace string) error {
	if err := checkPGSystemSchema(namespace); err != nil {
		return err
	}
	if c.config != nil && len(c.config.Schemas) > 0 {
		return interfaces.NewCatalogDDLError(interfaces.CatalogDDLTargetNotAllowed, "namespace", "namespace",
			"namespace changes are disabled while the catalog is scoped to configured schemas; adjust the schema scope first", nil)
	}
	return nil
}

// checkTableDDLTarget rejects system schemas and schemas outside the
// configured scope.
func (c *PostgresqlConnector) checkTableDDLTarget(namespace string) error {
	if err := checkPGSystemSchema(namespace); err != nil {
		return err
	}
	if c.config == nil || len(c.config.Schemas) == 0 {
		return nil
	}
	for _, schema := range c.config.Schemas {
		if schema == namespace {
			return nil
		}
	}
	return interfaces.NewCatalogDDLError(interfaces.CatalogDDLTargetNotAllowed, "namespace", "namespace",
		fmt.Sprintf("schema %q is outside the configured schema scope", namespace), nil)
}

func checkPGSystemSchema(namespace string) error {
	if SYSTEM_SCHEMAS_MAP[strings.ToLower(namespace)] {
		return interfaces.NewCatalogDDLError(interfaces.CatalogDDLTargetNotAllowed, "namespace", "namespace",
			fmt.Sprintf("system schema %q cannot be modified", namespace), nil)
	}
	return nil
}

// execDDL runs one statement that PostgreSQL refuses inside a transaction
// block (CREATE/DROP DATABASE, CREATE/DROP SCHEMA).
func (c *PostgresqlConnector) execDDL(ctx context.Context, operation, statement string) error {
	if c.db == nil || !c.connected {
		return fmt.Errorf("connector %s is not connected", c.GetType())
	}
	if _, err := c.db.ExecContext(ctx, statement); err != nil {
		return pgSourceForbiddenError(operation, err)
	}
	return nil
}

// execDDLTransaction runs related DDL atomically so a failed comment never
// leaves a half-configured table behind.
func (c *PostgresqlConnector) execDDLTransaction(ctx context.Context, operation string,
	statements ...string,
) error {
	if c.db == nil || !c.connected {
		return fmt.Errorf("connector %s is not connected", c.GetType())
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return pgSourceForbiddenError(operation, err)
	}
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			_ = tx.Rollback()
			return pgSourceForbiddenError(operation, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return pgSourceForbiddenError(operation, err)
	}
	return nil
}

// pgDDLColumnFragment renders one column definition.
func pgDDLColumnFragment(column *interfaces.DDLColumnDefinition) (string, error) {
	if column == nil {
		return "", interfaces.NewCatalogDDLError(interfaces.CatalogDDLInvalidColumn, "", "",
			"column definition is required", nil)
	}
	columnType, err := pgDDLType(column)
	if err != nil {
		return "", err
	}

	fragment := pgQuoteIdent(column.Name) + " " + columnType
	if column.AutoIncrement {
		fragment += " GENERATED BY DEFAULT AS IDENTITY"
	} else if !column.Nullable {
		fragment += " NOT NULL"
	}
	if column.DefaultValue != nil {
		literal, err := pgDDLDefaultLiteral(column)
		if err != nil {
			return "", err
		}
		fragment += " DEFAULT " + literal
	}
	return fragment, nil
}

// pgDDLType maps one unified type to PostgreSQL syntax.
func pgDDLType(column *interfaces.DDLColumnDefinition) (string, error) {
	switch column.Type {
	case interfaces.DataType_Integer:
		return "INTEGER", nil
	case interfaces.DataType_UnsignedInteger:
		// PostgreSQL has no unsigned integer; enforce the lower bound explicitly.
		return "BIGINT CHECK (" + pgQuoteIdent(column.Name) + " >= 0)", nil
	case interfaces.DataType_LargeInteger:
		return "BIGINT", nil
	case interfaces.DataType_Float:
		return "DOUBLE PRECISION", nil
	case interfaces.DataType_Decimal:
		return fmt.Sprintf("NUMERIC(%d,%d)", column.Precision, column.Scale), nil
	case interfaces.DataType_String:
		return fmt.Sprintf("VARCHAR(%d)", column.Length), nil
	case interfaces.DataType_Text:
		return "TEXT", nil
	case interfaces.DataType_Date:
		return "DATE", nil
	case interfaces.DataType_Time:
		return "TIME", nil
	case interfaces.DataType_Datetime:
		return "TIMESTAMP", nil
	case interfaces.DataType_Timestamp:
		return "TIMESTAMPTZ", nil
	case interfaces.DataType_Boolean:
		return "BOOLEAN", nil
	case interfaces.DataType_Binary:
		return "BYTEA", nil
	case interfaces.DataType_Json:
		return "JSONB", nil
	default:
		return "", interfaces.NewCatalogDDLError(interfaces.CatalogDDLUnsupportedType, "", column.Name,
			fmt.Sprintf("type %q cannot be mapped to PostgreSQL", column.Type), nil)
	}
}

// pgDDLDefaultLiteral renders a validated default value. Numeric literals stay
// bare; booleans normalize to TRUE/FALSE; everything else is a single-quoted
// literal with embedded quotes doubled.
func pgDDLDefaultLiteral(column *interfaces.DDLColumnDefinition) (string, error) {
	value := strings.TrimSpace(*column.DefaultValue)
	if strings.EqualFold(value, "NULL") {
		return "NULL", nil
	}
	if interfaces.IsDDLTemporalDefaultExpression(value) {
		return strings.ToUpper(value), nil
	}

	switch column.Type {
	case interfaces.DataType_Integer, interfaces.DataType_UnsignedInteger,
		interfaces.DataType_LargeInteger, interfaces.DataType_Float,
		interfaces.DataType_Decimal:
		return value, nil
	case interfaces.DataType_Boolean:
		if value == "1" || strings.EqualFold(value, "true") {
			return "TRUE", nil
		}
		return "FALSE", nil
	default:
		return pgQuoteLiteral(value), nil
	}
}

// pgQuoteLiteral renders a single-quoted SQL string literal with every
// embedded single quote doubled.
func pgQuoteLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}
