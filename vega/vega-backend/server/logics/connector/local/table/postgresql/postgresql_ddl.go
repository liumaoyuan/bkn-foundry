// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package postgresql

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/lib/pq"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

// postgresqlColumnTypes maps VEGA field types to PostgreSQL column types used
// for tables created through the resource API.
var postgresqlColumnTypes = map[string]string{
	interfaces.DataType_String:          "VARCHAR(255)",
	interfaces.DataType_Text:            "TEXT",
	interfaces.DataType_Integer:         "BIGINT",
	interfaces.DataType_LargeInteger:    "BIGINT",
	interfaces.DataType_UnsignedInteger: "BIGINT",
	interfaces.DataType_Float:           "DOUBLE PRECISION",
	interfaces.DataType_Decimal:         "NUMERIC(38,10)",
	interfaces.DataType_Date:            "DATE",
	interfaces.DataType_Time:            "TIME",
	interfaces.DataType_Datetime:        "TIMESTAMP(6)",
	interfaces.DataType_Timestamp:       "TIMESTAMP(6)",
	interfaces.DataType_Ip:              "INET",
	interfaces.DataType_Boolean:         "BOOLEAN",
	interfaces.DataType_Binary:          "BYTEA",
	interfaces.DataType_Json:            "JSONB",
}

// CreateTable creates a physical table from the resource schema definition.
func (c *PostgresqlConnector) CreateTable(ctx context.Context, schema, table string,
	properties []*interfaces.Property, primaryKeys []string) error {
	return c.CreateObjectTable(ctx, schema, table, properties, primaryKeys, "")
}

func (c *PostgresqlConnector) CreateObjectTable(ctx context.Context, schema, table string,
	properties []*interfaces.Property, primaryKeys []string, comment string) error {
	if strings.TrimSpace(schema) == "" || strings.TrimSpace(table) == "" {
		return errors.New("schema and table are required")
	}
	if c.db == nil {
		return errors.New("postgresql connector is not connected")
	}

	columns := make([]string, 0, len(properties))
	seen := make(map[string]struct{}, len(properties))
	byName := make(map[string]*interfaces.Property, len(properties))
	for _, property := range properties {
		if property == nil {
			return errors.New("schema field cannot be null")
		}
		name := property.OriginalName
		if name == "" {
			name = property.Name
		}
		if name == "" {
			return errors.New("schema field name is required")
		}
		if _, duplicate := seen[name]; duplicate {
			return fmt.Errorf("duplicate schema field %q", name)
		}
		seen[name] = struct{}{}
		byName[property.Name] = property
		byName[name] = property

		columnType, supported := postgresqlColumnTypes[property.Type]
		if !supported {
			return interfaces.NewUnsupportedOperationError("create table",
				fmt.Errorf("field %q type %q is not supported", property.Name, property.Type))
		}
		columns = append(columns, fmt.Sprintf("%s %s", pgQuoteIdent(name), columnType))
	}
	if len(columns) == 0 {
		return errors.New("at least one schema field is required")
	}

	if len(primaryKeys) > 0 {
		keyColumns := make([]string, 0, len(primaryKeys))
		for _, key := range primaryKeys {
			property := byName[key]
			if property == nil {
				return fmt.Errorf("primary key field %q is not in the schema", key)
			}
			if property.Type == interfaces.DataType_Json {
				return interfaces.NewUnsupportedOperationError("create table",
					fmt.Errorf("field %q type %q cannot be a primary key", property.Name, property.Type))
			}
			name := property.OriginalName
			if name == "" {
				name = property.Name
			}
			keyColumns = append(keyColumns, pgQuoteIdent(name))
		}
		columns = append(columns, "PRIMARY KEY ("+strings.Join(keyColumns, ", ")+")")
	}

	identifier := pgQuoteIdent(schema) + "." + pgQuoteIdent(table)
	statement := fmt.Sprintf("CREATE TABLE %s (%s)", identifier, strings.Join(columns, ", "))
	if comment != "" {
		return c.annotatedDDL(ctx, statement, identifier, comment, properties)
	}
	if _, err := c.db.ExecContext(ctx, statement); err != nil {
		return postgresqlSourceForbiddenError("create table", err)
	}
	return nil
}

func (c *PostgresqlConnector) annotatedDDL(ctx context.Context, statement, identifier, comment string, fields []*interfaces.Property) error {
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, statement); err != nil {
		var cause *pq.Error
		if comment != "" && errors.As(err, &cause) && cause.Code == "42P07" {
			return interfaces.ErrTableExists
		}
		return postgresqlSourceForbiddenError("object table DDL", err)
	}
	if comment != "" {
		if _, err = tx.ExecContext(ctx, "COMMENT ON TABLE "+identifier+" IS "+pq.QuoteLiteral(comment)); err != nil {
			return postgresqlSourceForbiddenError("table comment", err)
		}
	}
	for _, field := range fields {
		name := field.OriginalName
		if name == "" {
			name = field.Name
		}
		query := "COMMENT ON COLUMN " + identifier + "." + pgQuoteIdent(name) + " IS " + pq.QuoteLiteral(interfaces.ObjectColumnComment(field))
		if _, err = tx.ExecContext(ctx, query); err != nil {
			return postgresqlSourceForbiddenError("column comment", err)
		}
	}
	return tx.Commit()
}

// DropTable removes a table created as part of a failed resource creation.
func (c *PostgresqlConnector) DropTable(ctx context.Context, schema, table string) error {
	if strings.TrimSpace(schema) == "" || strings.TrimSpace(table) == "" {
		return errors.New("schema and table are required")
	}
	if c.db == nil {
		return errors.New("postgresql connector is not connected")
	}
	identifier := pgQuoteIdent(schema) + "." + pgQuoteIdent(table)
	if _, err := c.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+identifier); err != nil {
		return postgresqlSourceForbiddenError("drop table", err)
	}
	return nil
}

// postgresqlSourceForbiddenError turns an insufficient_privilege refusal into
// a typed error without exposing driver text.
func postgresqlSourceForbiddenError(operation string, err error) error {
	var driverErr *pq.Error
	if errors.As(err, &driverErr) && driverErr.Code == "42501" {
		return interfaces.NewSourceForbiddenError(
			fmt.Sprintf("%s privilege denied (source error 42501)", operation), err)
	}
	return err
}

// AddObjectColumns rejects type drift instead of silently accepting a name collision.
func (c *PostgresqlConnector) AddObjectColumns(ctx context.Context, schema, table string, fields []*interfaces.Property) error {
	if c.db == nil || schema == "" || table == "" {
		return errors.New("invalid table connection")
	}
	rows, err := c.db.QueryContext(ctx, `SELECT a.attname,pg_catalog.format_type(a.atttypid,a.atttypmod),a.attnotnull OR a.atthasdef
 FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class t ON a.attrelid=t.oid
 JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
 WHERE n.nspname=$1 AND t.relname=$2 AND a.attnum>0 AND NOT a.attisdropped`, schema, table)
	if err != nil {
		return err
	}
	defer rows.Close()
	existing := map[string]string{}
	for rows.Next() {
		var name, typ string
		var constrained bool
		if err := rows.Scan(&name, &typ, &constrained); err != nil {
			return err
		}
		if constrained {
			typ = "incompatible"
		}
		typ = strings.TrimSuffix(strings.ToUpper(typ), " WITHOUT TIME ZONE")
		existing[name] = strings.ReplaceAll(typ, "CHARACTER VARYING", "VARCHAR")
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(existing) == 0 {
		return errors.New("physical table not found")
	}
	var clauses []string
	var additions []*interfaces.Property
	for _, field := range fields {
		typ, ok := postgresqlColumnTypes[field.Type]
		if !ok || field.Name == "" || len(field.Name) > 63 || strings.ContainsRune(field.Name, 0) {
			return errors.New("unsupported new column")
		}
		if actual, found := existing[field.Name]; found {
			if actual != typ {
				return fmt.Errorf("incompatible existing column %q", field.Name)
			}
			continue
		}
		clauses = append(clauses, "ADD COLUMN "+pgQuoteIdent(field.Name)+" "+typ+" NULL")
		additions = append(additions, field)
	}
	if len(clauses) == 0 {
		return nil
	}
	identifier := pgQuoteIdent(schema) + "." + pgQuoteIdent(table)
	return c.annotatedDDL(ctx, "ALTER TABLE "+identifier+" "+strings.Join(clauses, ", "), identifier, "", additions)
}
