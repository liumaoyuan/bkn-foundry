// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package interfaces

// CatalogDDLObjectType identifies the object a DDL result refers to.
const (
	CatalogDDLObjectNamespace string = "namespace"
	CatalogDDLObjectTable     string = "table"
)

// CatalogDDLNamespaceCreateRequest creates one namespace. For MariaDB/MySQL a
// namespace is a database; for PostgreSQL it is a schema.
type CatalogDDLNamespaceCreateRequest struct {
	Namespace   string `json:"namespace"`
	IfNotExists bool   `json:"if_not_exists,omitempty"`
}

// CatalogDDLNamespaceDropRequest drops one namespace. ConfirmName must exactly
// match Namespace so an accidental destructive request cannot succeed.
type CatalogDDLNamespaceDropRequest struct {
	Namespace   string `json:"namespace"`
	ConfirmName string `json:"confirm_name"`
}

// CatalogDDLColumnRequest declares one column. Nullable defaults to true.
type CatalogDDLColumnRequest struct {
	Name          string  `json:"name"`
	Type          string  `json:"type"`
	Length        int     `json:"length,omitempty"`
	Precision     int     `json:"precision,omitempty"`
	Scale         int     `json:"scale,omitempty"`
	Nullable      *bool   `json:"nullable,omitempty"`
	PrimaryKey    bool    `json:"primary_key,omitempty"`
	AutoIncrement bool    `json:"auto_increment,omitempty"`
	DefaultValue  *string `json:"default_value,omitempty"`
	Comment       string  `json:"comment,omitempty"`
}

// CatalogDDLTableCreateRequest creates one table from an explicit column list.
type CatalogDDLTableCreateRequest struct {
	Namespace   string                     `json:"namespace"`
	Name        string                     `json:"name"`
	Comment     string                     `json:"comment,omitempty"`
	IfNotExists bool                       `json:"if_not_exists,omitempty"`
	Columns     []*CatalogDDLColumnRequest `json:"columns"`
}

// CatalogDDLTableDropRequest drops one table. ConfirmName must exactly match
// Name.
type CatalogDDLTableDropRequest struct {
	Namespace   string `json:"namespace"`
	Name        string `json:"name"`
	ConfirmName string `json:"confirm_name"`
}

// CatalogDDLColumnAddRequest appends one column to an existing table.
type CatalogDDLColumnAddRequest struct {
	Namespace string                   `json:"namespace"`
	Table     string                   `json:"table"`
	Column    *CatalogDDLColumnRequest `json:"column"`
}

// CatalogDDLResult reports a completed DDL operation. DiscoverTaskID is the
// metadata synchronization task queued after a successful change; Warning is
// set when the DDL succeeded but the task could not be created.
type CatalogDDLResult struct {
	CatalogID      string `json:"catalog_id"`
	ObjectType     string `json:"object_type"`
	Namespace      string `json:"namespace,omitempty"`
	Table          string `json:"table,omitempty"`
	Column         string `json:"column,omitempty"`
	DiscoverTaskID string `json:"discover_task_id,omitempty"`
	Warning        string `json:"warning,omitempty"`
}
