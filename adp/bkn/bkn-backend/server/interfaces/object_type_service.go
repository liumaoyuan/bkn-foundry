// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package interfaces

import (
	"context"
	"database/sql"
)

//go:generate mockgen -source ../interfaces/object_type_service.go -destination ../interfaces/mock/mock_object_type_service.go
type ObjectTypeService interface {
	GetInstanceEditorSchema(ctx context.Context, knID, branch, otID string) (*InstanceEditorSchema, error)
	CheckObjectTypeExistByID(ctx context.Context, knID string, branch string, otID string) (string, bool, error)
	CheckObjectTypeExistByName(ctx context.Context, knID string, branch string, otName string) (string, bool, error)
	CreateObjectTypes(ctx context.Context, tx *sql.Tx, objectTypes []*ObjectType, mode string, needCreateConceptGroupRelation bool, strictMode bool) ([]string, error)
	ListObjectTypes(ctx context.Context, tx *sql.Tx, query ObjectTypesQueryParams) ([]*ObjectType, int, error)
	ListObjectTypeSummaries(ctx context.Context, tx *sql.Tx, query ObjectTypesQueryParams) ([]*ObjectType, int, error)
	GetObjectTypesByIDs(ctx context.Context, tx *sql.Tx, knID string, branch string, otIDs []string) ([]*ObjectType, error)
	// FilterObjectTypesForRead applies the caller's property-level visibility to public object metadata.
	FilterObjectTypesForRead(ctx context.Context, knID string, objectTypes []*ObjectType) ([]*ObjectType, error)
	UpdateObjectType(ctx context.Context, tx *sql.Tx, objectType *ObjectType, strictMode bool) error
	// UpdateDataProperties persists data properties after request validation.
	UpdateDataProperties(ctx context.Context, objectType *ObjectType, dataProperties []*DataProperty) error
	DeleteObjectTypesByIDs(ctx context.Context, tx *sql.Tx, knID string, branch string, otIDs []string) error

	GetObjectTypeByID(ctx context.Context, tx *sql.Tx, knID string, branch string, otID string) (*ObjectType, error)
	GetAllObjectTypesByKnID(ctx context.Context, knID string, branch string) (map[string]*ObjectType, error)
	GetObjectTypeIDsByKnID(ctx context.Context, knID string, branch string) ([]string, error)
	DeleteObjectTypesByKnID(ctx context.Context, tx *sql.Tx, knID string, branch string) error
	GetObjectTypeSampleData(ctx context.Context, knID string, branch string, otID string, query ObjectTypeSampleDataQueryParams) (*ObjectTypeSampleData, error)

	// UpdateObjectInstanceProperties writes property values back into one object instance of the
	// object type. It requires modify permission on the object type; the dataset write itself is
	// authorized separately by vega-backend.
	UpdateObjectInstanceProperties(ctx context.Context, knID string, branch string, otID string,
		request *ObjectInstancePropertyUpdateRequest) (*ObjectInstancePropertyUpdateResult, error)

	// CreateObjectInstance creates one object instance in the object type's dataset. It requires
	// modify permission on the object type and refuses a primary key that already exists instead of
	// overwriting the existing instance.
	CreateObjectInstance(ctx context.Context, knID string, branch string, otID string,
		request *ObjectInstanceCreateRequest) (*ObjectInstanceCreateResult, error)

	// DeleteObjectInstance physically deletes one object instance selected by its complete primary
	// key. It requires modify permission on the object type; the store write itself is authorized
	// separately by vega-backend.
	DeleteObjectInstance(ctx context.Context, knID string, branch string, otID string,
		request *ObjectInstanceDeleteRequest) (*ObjectInstanceDeleteResult, error)

	SearchObjectTypes(ctx context.Context, query *ConceptsQuery) (ObjectTypes, error)

	// Get basic object-type information without translation-dependent resources.
	GetObjectTypesMapByIDs(ctx context.Context, knID string, branch string, otIDs []string, needPropMap bool) (map[string]*ObjectType, error)

	// Write object types to the index.
	InsertDatasetData(ctx context.Context, objectTypes []*ObjectType) error

	// ValidateObjectTypes validates dependency existence only and does not persist data.
	// When batch is nil, behavior matches history (DB existence only). For full-KN / concept-group preflight, pass an index from batchindex.CollectKNFromPayload / batchindex.CollectFromConceptGroups.
	ValidateObjectTypes(ctx context.Context, knID string, branch string, objectTypes []*ObjectType, strictMode bool, batch *BatchIDIndex, mode string) error
}
