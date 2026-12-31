// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package mariadb

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

// mariadbColumnTypes maps VEGA field types to MariaDB/MySQL column types used
// for tables created through the resource API.
var mariadbColumnTypes = map[string]string{
	interfaces.DataType_String:          "VARCHAR(255)",
	interfaces.DataType_Text:            "LONGTEXT",
	interfaces.DataType_Integer:         "BIGINT",
	interfaces.DataType_LargeInteger:    "BIGINT",
	interfaces.DataType_UnsignedInteger: "BIGINT UNSIGNED",
	interfaces.DataType_Float:           "DOUBLE",
	interfaces.DataType_Decimal:         "DECIMAL(38,10)",
	interfaces.DataType_Date:            "DATE",
	interfaces.DataType_Time:            "TIME",
	interfaces.DataType_Datetime:        "DATETIME(6)",
	interfaces.DataType_Timestamp:       "TIMESTAMP(6)",
	interfaces.DataType_Ip:              "VARCHAR(45)",
	interfaces.DataType_Boolean:         "BOOLEAN",
	interfaces.DataType_Binary:          "LONGBLOB",
	interfaces.DataType_Json:            "JSON",
}

// CreateTable creates a physical table from the resource schema definition.
func (c *MariaDBConnector) CreateTable(ctx context.Context, schema, table string,
	properties []*interfaces.Property, primaryKeys []string) error {
	return c.CreateObjectTable(ctx, schema, table, properties, primaryKeys, "")
}

// DDL comments cannot use value placeholders. Doubling both characters
// keeps quotes delimited even when NO_BACKSLASH_ESCAPES is enabled.
func mariaComment(text string) string {
	return " COMMENT '" + strings.NewReplacer("\\", "\\\\", "'", "''").Replace(text) + "'"
}

func (c *MariaDBConnector) CreateObjectTable(ctx context.Context, schema, table string,
	properties []*interfaces.Property, primaryKeys []string, comment string) error {
	if strings.TrimSpace(schema) == "" || strings.TrimSpace(table) == "" {
		return errors.New("schema and table are required")
	}
	if c.db == nil {
		return errors.New("mariadb connector is not connected")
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

		columnType, supported := mariadbColumnTypes[property.Type]
		if !supported {
			return interfaces.NewUnsupportedOperationError("create table",
				fmt.Errorf("field %q type %q is not supported", property.Name, property.Type))
		}
		if property.ManagedClock {
			columnType += " NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"
		}
		if comment != "" {
			columnType += mariaComment(interfaces.ObjectColumnComment(property))
		}
		columns = append(columns, fmt.Sprintf("%s %s", mariadbQuoteIdent(name), columnType))
	}
	if len(columns) == 0 {
		return errors.New("at least one schema field is required")
	}

	keyColumns := make([]string, 0, len(primaryKeys))
	for _, key := range primaryKeys {
		property := byName[key]
		if property == nil {
			return fmt.Errorf("primary key field %q is not in the schema", key)
		}
		columnType := mariadbColumnTypes[property.Type]
		if columnType == "LONGTEXT" || columnType == "LONGBLOB" || columnType == "JSON" {
			// MariaDB cannot use these types as a primary key without a prefix
			// length; keep row identity metadata and skip the native constraint.
			keyColumns = nil
			break
		}
		name := property.OriginalName
		if name == "" {
			name = property.Name
		}
		keyColumns = append(keyColumns, mariadbQuoteIdent(name))
	}
	if len(primaryKeys) > 0 && len(keyColumns) == len(primaryKeys) {
		columns = append(columns, "PRIMARY KEY ("+strings.Join(keyColumns, ", ")+")")
	}

	identifier := mariadbQuoteIdent(schema) + "." + mariadbQuoteIdent(table)
	statement := fmt.Sprintf("CREATE TABLE %s (%s)", identifier, strings.Join(columns, ", "))
	if comment != "" {
		statement += mariaComment(comment)
	}
	if _, err := c.db.ExecContext(ctx, statement); err != nil {
		var cause *mysql.MySQLError
		if errors.As(err, &cause) && cause.Number == 1050 {
			return interfaces.ErrTableExists
		}
		return sourceForbiddenError("create table", err)
	}
	return nil
}

// DropTable removes a table created as part of a failed resource creation.
func (c *MariaDBConnector) DropTable(ctx context.Context, schema, table string) error {
	if strings.TrimSpace(schema) == "" || strings.TrimSpace(table) == "" {
		return errors.New("schema and table are required")
	}
	if c.db == nil {
		return errors.New("mariadb connector is not connected")
	}
	identifier := mariadbQuoteIdent(schema) + "." + mariadbQuoteIdent(table)
	if _, err := c.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+identifier); err != nil {
		return sourceForbiddenError("drop table", err)
	}
	return nil
}

// AddObjectColumns uses one ALTER statement. A column left behind after
// a metadata commit failure may only be reused with the same native shape.
func (c *MariaDBConnector) AddObjectColumns(ctx context.Context, schema, table string, fields []*interfaces.Property) error {
	if c.db == nil || schema == "" || table == "" {
		return errors.New("invalid table connection")
	}
	rows, err := c.db.QueryContext(ctx, `SELECT COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE,EXTRA,COALESCE(COLUMN_DEFAULT,'NULL') FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=?`, schema, table)
	if err != nil {
		return err
	}
	defer rows.Close()
	existing := map[string]string{}
	for rows.Next() {
		var name, typ, nullable, extra, defaultValue string
		if err := rows.Scan(&name, &typ, &nullable, &extra, &defaultValue); err != nil {
			return err
		}
		if nullable != "YES" || extra != "" || defaultValue != "NULL" {
			typ = "incompatible"
		}
		existing[name] = strings.ToUpper(typ)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(existing) == 0 {
		return errors.New("physical table not found")
	}
	var clauses []string
	for _, field := range fields {
		typ, ok := mariadbColumnTypes[field.Type]
		if !ok || field.Name == "" || len([]rune(field.Name)) > 64 || strings.ContainsRune(field.Name, 0) {
			return errors.New("unsupported new column")
		}
		if actual, found := existing[field.Name]; found {
			actual = strings.ReplaceAll(actual, "BIGINT(20)", "BIGINT")
			if actual == "TINYINT(1)" {
				actual = "BOOLEAN"
			}
			if actual != typ {
				return fmt.Errorf("incompatible existing column %q", field.Name)
			}
			continue
		}
		clauses = append(clauses, "ADD COLUMN "+mariadbQuoteIdent(field.Name)+" "+typ+" NULL"+mariaComment(interfaces.ObjectColumnComment(field)))
	}
	if len(clauses) == 0 {
		return nil
	}
	statement := "ALTER TABLE " + mariadbQuoteIdent(schema) + "." + mariadbQuoteIdent(table) + " " + strings.Join(clauses, ", ")
	if _, err = c.db.ExecContext(ctx, statement); err != nil {
		return sourceForbiddenError("add columns", err)
	}
	return nil
}
