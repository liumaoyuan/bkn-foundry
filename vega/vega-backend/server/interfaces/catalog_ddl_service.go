// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package interfaces

import "context"

// CatalogDDLService defines structured DDL business logic for physical
// catalogs. It never accepts arbitrary SQL.
//
//go:generate mockgen -source ../interfaces/catalog_ddl_service.go -destination ../interfaces/mock/mock_catalog_ddl_service.go
type CatalogDDLService interface {
	// CreateNamespace creates a database (MariaDB/MySQL) or schema (PostgreSQL).
	CreateNamespace(ctx context.Context, catalogID string,
		request *CatalogDDLNamespaceCreateRequest) (*CatalogDDLResult, error)
	// DropNamespace drops a database or schema after exact-name confirmation.
	DropNamespace(ctx context.Context, catalogID string,
		request *CatalogDDLNamespaceDropRequest) (*CatalogDDLResult, error)
	// CreateTable creates a table from validated column definitions.
	CreateTable(ctx context.Context, catalogID string,
		request *CatalogDDLTableCreateRequest) (*CatalogDDLResult, error)
	// DropTable drops a table after exact-name confirmation.
	DropTable(ctx context.Context, catalogID string,
		request *CatalogDDLTableDropRequest) (*CatalogDDLResult, error)
	// AddColumn appends one column to an existing table.
	AddColumn(ctx context.Context, catalogID string,
		request *CatalogDDLColumnAddRequest) (*CatalogDDLResult, error)
}
