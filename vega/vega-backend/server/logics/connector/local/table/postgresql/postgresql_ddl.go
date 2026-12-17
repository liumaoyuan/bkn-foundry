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
	if _, err := c.db.ExecContext(ctx, statement); err != nil {
		return postgresqlSourceForbiddenError("create table", err)
	}
	return nil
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
