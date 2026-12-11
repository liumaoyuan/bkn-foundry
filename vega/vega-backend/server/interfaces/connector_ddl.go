// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package interfaces

import (
	"context"
	"strings"
)

// TableDDLConnector defines optional namespace and table DDL capability for
// relational sources. Methods accept only validated, structured definitions;
// they never execute caller-provided SQL. A connector that does not implement
// this interface is metadata/query only, and callers must reject DDL instead of
// degrading silently.
type TableDDLConnector interface {
	Connector

	// CreateNamespace creates one namespace: a database for MariaDB/MySQL and a
	// schema for PostgreSQL. Implementations must reject system namespaces and
	// names outside the configured discovery scope.
	CreateNamespace(ctx context.Context, namespace string, ifNotExists bool) error
	// DropNamespace drops one namespace and every object inside it.
	DropNamespace(ctx context.Context, namespace string) error
	// CreateTable creates one table in namespace from validated column definitions.
	CreateTable(ctx context.Context, table *DDLTableDefinition, ifNotExists bool) error
	// DropTable drops one table in namespace.
	DropTable(ctx context.Context, namespace, table string) error
	// AddColumn appends one nullable or default-backed column to an existing table.
	AddColumn(ctx context.Context, namespace, table string, column *DDLColumnDefinition) error
}

// DDLTableDefinition is a validated table creation request passed to a
// TableDDLConnector. Names are raw (unquoted) identifiers; every definition has
// already passed the service's identifier, type and key-consistency checks.
type DDLTableDefinition struct {
	Namespace string
	Name      string
	Comment   string
	Columns   []*DDLColumnDefinition
}

// DDLColumnDefinition is a validated column definition. Type uses the VEGA
// unified type system; each connector maps the whitelist to its native type.
type DDLColumnDefinition struct {
	Name          string
	Type          string
	Length        int
	Precision     int
	Scale         int
	Nullable      bool
	PrimaryKey    bool
	AutoIncrement bool
	DefaultValue  *string
	Comment       string
}

// ddlTemporalDefaultExpressions is the closed set of server-side default
// expressions accepted for date/time columns. Everything else is rendered as a
// quoted literal, so caller input can never become executable SQL.
var ddlTemporalDefaultExpressions = map[string]struct{}{
	"CURRENT_TIMESTAMP":   {},
	"CURRENT_TIMESTAMP()": {},
	"CURRENT_DATE":        {},
	"CURRENT_DATE()":      {},
	"CURRENT_TIME":        {},
	"CURRENT_TIME()":      {},
	"NOW()":               {},
	"LOCALTIMESTAMP":      {},
	"LOCALTIMESTAMP()":    {},
}

// IsDDLTemporalDefaultExpression reports whether value is a supported
// server-side default expression for temporal columns.
func IsDDLTemporalDefaultExpression(value string) bool {
	_, ok := ddlTemporalDefaultExpressions[strings.ToUpper(strings.TrimSpace(value))]
	return ok
}
