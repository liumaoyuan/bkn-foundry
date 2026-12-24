// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	bmock "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
)

type recordingKNProxyMutationPublisher struct {
	calls   int
	changes *interfaces.KN
	merge   string
}

func (p *recordingKNProxyMutationPublisher) PublishKNChildMutation(
	_ context.Context, changes *interfaces.KN, merge string,
	_ func(context.Context, *sql.Tx) error,
) error {
	p.calls++
	p.changes = changes
	p.merge = merge
	return nil
}

func (p *recordingKNProxyMutationPublisher) PublishKNCapabilityMutation(
	_ context.Context, _, _ string, _ []string,
	mutate func(context.Context, *sql.Tx) (*interfaces.KNCapabilityMutationResult, error),
) (*interfaces.KNCapabilityMutationResult, error) {
	return mutate(context.Background(), nil)
}

func unboundManualInstanceObjectType() *interfaces.ObjectType {
	return &interfaces.ObjectType{
		ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
			OTID:        "battle_group",
			OTName:      "战队",
			PrimaryKeys: []string{"id"},
			DataProperties: []*interfaces.DataProperty{
				{Name: "id", DisplayName: "编号", Type: "string"},
				{Name: "name", DisplayName: "名称", Type: "string"},
				{Name: "ship_count", DisplayName: "舰艇数", Type: "integer"},
			},
		},
		KNID:   "tw_navy",
		Branch: interfaces.MAIN_BRANCH,
	}
}

func expectManualInstanceObjectLoad(
	ota *bmock.MockObjectTypeAccess,
	ps *bmock.MockPermissionService,
	objectType *interfaces.ObjectType,
) {
	ota.EXPECT().CheckObjectTypeExistByID(gomock.Any(), "tw_navy", interfaces.MAIN_BRANCH, "battle_group").
		Return(objectType.OTName, true, nil)
	ps.EXPECT().CheckPermission(gomock.Any(),
		interfaces.KNChildPermissionResource(interfaces.RESOURCE_TYPE_OBJECT_TYPE, "tw_navy", "battle_group"),
		[]string{interfaces.OPERATION_TYPE_MODIFY}).Return(nil)
	ota.EXPECT().GetObjectTypeByID(gomock.Any(), nil, "tw_navy", interfaces.MAIN_BRANCH, "battle_group").
		Return(objectType, nil)
}

func expectManualInstanceCatalog(t *testing.T, vbs *bmock.MockVegaBackendService, create bool) {
	if !create {
		vbs.EXPECT().GetCatalogByID(gomock.Any(), interfaces.BKN_INSTANCE_CATALOG_ID).
			Return(&interfaces.Catalog{ID: interfaces.BKN_INSTANCE_CATALOG_ID, Enabled: true}, nil)
		return
	}
	vbs.EXPECT().GetCatalogByID(gomock.Any(), interfaces.BKN_INSTANCE_CATALOG_ID).Return(nil, nil)
	vbs.EXPECT().CreateCatalog(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *interfaces.CatalogRequest) (*interfaces.Catalog, error) {
			if request.ID != interfaces.BKN_INSTANCE_CATALOG_ID || request.Builtin || !request.Enabled {
				t.Fatalf("unexpected manual instance catalog: %#v", request)
			}
			return &interfaces.Catalog{ID: request.ID, Enabled: request.Enabled}, nil
		})
}

func TestGetInstanceEditorSchemaBootstrapsManualInstanceStorage(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ota := bmock.NewMockObjectTypeAccess(ctrl)
	ps := bmock.NewMockPermissionService(ctrl)
	vbs := bmock.NewMockVegaBackendService(ctrl)
	publisher := &recordingKNProxyMutationPublisher{}
	service := &objectTypeService{ota: ota, ps: ps, vbs: vbs, knp: publisher}
	objectType := unboundManualInstanceObjectType()
	expectManualInstanceObjectLoad(ota, ps, objectType)
	expectManualInstanceCatalog(t, vbs, true)

	resourceID := manualInstanceResourceID("tw_navy", interfaces.MAIN_BRANCH, objectType)
	vbs.EXPECT().GetResourceByID(gomock.Any(), resourceID).Return(nil, nil)
	vbs.EXPECT().CreateResource(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *interfaces.VegaResource) error {
			if request.ID != resourceID || request.CatalogID != interfaces.BKN_INSTANCE_CATALOG_ID ||
				request.Builtin {
				t.Fatalf("unexpected manual resource identity: %#v", request)
			}
			if request.Category != resourceCategoryDataset || request.IndexConfig == nil ||
				request.IndexConfig.DefaultFulltextAnalyzer != "standard" ||
				len(request.IndexConfig.PrimaryKeyFields) != 0 {
				t.Fatalf("unexpected manual resource index: %#v", request)
			}
			names := make([]string, 0, len(request.SchemaDefinition))
			for _, property := range request.SchemaDefinition {
				names = append(names, property.Name+":"+property.Type)
			}
			if strings.Join(names, ",") != "id:string,name:string,ship_count:integer" {
				t.Fatalf("unexpected manual resource schema: %v", names)
			}
			if len(request.SchemaDefinition[0].Features) == 0 ||
				request.SchemaDefinition[0].Features[0].FeatureType != interfaces.FieldFeatureType_Keyword {
				t.Fatalf("primary key should be filterable: %#v", request.SchemaDefinition[0])
			}
			return nil
		})
	vbs.EXPECT().GetResourceByID(gomock.Any(), resourceID).Return(&interfaces.VegaResource{
		ID:       resourceID,
		Name:     "实例存储 · 战队",
		Category: resourceCategoryDataset,
	}, nil)

	schema, err := service.GetInstanceEditorSchema(ctx, "tw_navy", interfaces.MAIN_BRANCH, "battle_group")
	if err != nil {
		t.Fatalf("GetInstanceEditorSchema() error = %v", err)
	}
	if !schema.CanCreate || len(schema.PrimaryKeys) != 1 || schema.PrimaryKeys[0] != "id" {
		t.Fatalf("unexpected schema = %#v", schema)
	}
	if objectType.DataSource == nil || objectType.DataSource.ID != resourceID ||
		objectType.DataSource.Type != interfaces.DATA_SOURCE_TYPE_RESOURCE {
		t.Fatalf("object type was not bound: %#v", objectType.DataSource)
	}
	if publisher.calls != 1 || publisher.changes == nil || len(publisher.changes.ObjectTypes) != 1 ||
		publisher.changes.ObjectTypes[0].DataSource.ID != resourceID ||
		publisher.merge != interfaces.ImportMode_Overwrite {
		t.Fatalf("binding was not published: calls=%d changes=%#v", publisher.calls, publisher.changes)
	}
}

func TestManualInstanceStorageReusesDeterministicResource(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ota := bmock.NewMockObjectTypeAccess(ctrl)
	ps := bmock.NewMockPermissionService(ctrl)
	vbs := bmock.NewMockVegaBackendService(ctrl)
	publisher := &recordingKNProxyMutationPublisher{}
	service := &objectTypeService{ota: ota, ps: ps, vbs: vbs, knp: publisher}
	objectType := unboundManualInstanceObjectType()
	expectManualInstanceObjectLoad(ota, ps, objectType)
	expectManualInstanceCatalog(t, vbs, false)

	resourceID := manualInstanceResourceID("tw_navy", interfaces.MAIN_BRANCH, objectType)
	resource := &interfaces.VegaResource{
		ID:       resourceID,
		Name:     "已有实例存储",
		Category: resourceCategoryDataset,
	}
	vbs.EXPECT().GetResourceByID(gomock.Any(), resourceID).Return(resource, nil).Times(2)

	_, err := service.GetInstanceEditorSchema(ctx, "tw_navy", interfaces.MAIN_BRANCH, "battle_group")
	if err != nil {
		t.Fatalf("GetInstanceEditorSchema() error = %v", err)
	}
	if publisher.calls != 1 || objectType.DataSource == nil || objectType.DataSource.ID != resourceID {
		t.Fatalf("existing storage was not reused: calls=%d source=%#v", publisher.calls, objectType.DataSource)
	}
}

func TestCreateObjectInstanceBootstrapsManualStorageBeforeWrite(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ota := bmock.NewMockObjectTypeAccess(ctrl)
	ps := bmock.NewMockPermissionService(ctrl)
	vbs := bmock.NewMockVegaBackendService(ctrl)
	publisher := &recordingKNProxyMutationPublisher{}
	service := &objectTypeService{ota: ota, ps: ps, vbs: vbs, knp: publisher}
	objectType := unboundManualInstanceObjectType()
	expectManualInstanceObjectLoad(ota, ps, objectType)
	expectManualInstanceCatalog(t, vbs, false)

	resourceID := manualInstanceResourceID("tw_navy", interfaces.MAIN_BRANCH, objectType)
	vbs.EXPECT().GetResourceByID(gomock.Any(), resourceID).Return(nil, nil)
	vbs.EXPECT().CreateResource(gomock.Any(), gomock.Any()).Return(nil)
	vbs.EXPECT().GetResourceByID(gomock.Any(), resourceID).Return(&interfaces.VegaResource{
		ID:       resourceID,
		Name:     "实例存储 · 战队",
		Category: resourceCategoryDataset,
	}, nil)
	vbs.EXPECT().QueryResourceData(gomock.Any(), resourceID, gomock.Any()).
		Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{}}, nil)
	vbs.EXPECT().WriteDatasetDocument(gomock.Any(), resourceID, gomock.Any(),
		map[string]any{"id": "BG-1", "name": "第一战队", "ship_count": int64(3)}).Return(nil)

	result, err := service.CreateObjectInstance(ctx, "tw_navy", interfaces.MAIN_BRANCH, "battle_group",
		&interfaces.ObjectInstanceCreateRequest{
			Properties: map[string]any{
				"id":         "BG-1",
				"name":       "第一战队",
				"ship_count": json.Number("3"),
			},
		})
	if err != nil {
		t.Fatalf("CreateObjectInstance() error = %v", err)
	}
	if result.InstanceID == "" || result.PrimaryKeyValues["id"] != "BG-1" ||
		result.Properties["ship_count"] != int64(3) {
		t.Fatalf("unexpected create result: %#v", result)
	}
	if publisher.calls != 1 {
		t.Fatalf("expected storage binding publication, got %d calls", publisher.calls)
	}
}
