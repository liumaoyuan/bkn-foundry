// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package interfaces

import "context"

//go:generate mockgen -source ../interfaces/vega_backend_service.go -destination ../interfaces/mock/mock_vega_backend_service.go

// VegaBackendService defines the business-facing operations provided by vega-backend.
type VegaBackendService interface {
	GetCatalogByID(ctx context.Context, id string) (*Catalog, error)
	CreateCatalog(ctx context.Context, req *CatalogRequest) (*Catalog, error)
	GetResourceByID(ctx context.Context, id string) (*VegaResource, error)
	GetResourcesByIDs(ctx context.Context, ids []string) ([]*VegaResource, error)
	GetResourcesByIDsAs(ctx context.Context, account AccountInfo, ids []string) ([]*VegaResource, error)
	GetResourceSchema(ctx context.Context, id, operation string) (*VegaResource, error)
	CreateResource(ctx context.Context, req *VegaResource) error
	DeleteResource(ctx context.Context, id string) error
	QueryResourceData(ctx context.Context, resourceID string, params *ResourceDataQueryParams) (*DatasetQueryResponse, error)
	WriteDatasetDocument(ctx context.Context, datasetID, docID string, document map[string]any) error
	// PatchDatasetDocument applies a partial update to one dataset document without creating it.
	PatchDatasetDocument(ctx context.Context, datasetID, docID string, patch map[string]any) error
	DeleteDatasetDocumentByID(ctx context.Context, datasetID string, docID string) error
	DeleteDatasetDocumentsByQuery(ctx context.Context, datasetID string, filterCondition map[string]any) error
	CreateTableRow(ctx context.Context, resourceID string, req *TableRowCreateRequest) (*TableRowWriteResult, error)
	UpdateTableRow(ctx context.Context, resourceID string, req *TableRowUpdateRequest) (*TableRowWriteResult, error)
	DeleteTableRow(ctx context.Context, resourceID string, req *TableRowDeleteRequest) (*TableRowWriteResult, error)
}

// ObjectResourceSyncer is available to interactive mutations, never proxy identities.
type ObjectResourceSyncer interface {
	SyncObjectResource(context.Context, string, *ObjectResourceChange) (int, error)
}
