// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	. "github.com/smartystreets/goconvey/convey"
	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	bmock "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
)

func instanceTestObjectType() *interfaces.ObjectType {
	return &interfaces.ObjectType{
		ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
			OTID:   "ot1",
			OTName: "订单",
			DataSource: &interfaces.ResourceInfo{
				ID:   "dataset1",
				Type: interfaces.DATA_SOURCE_TYPE_RESOURCE,
			},
			PrimaryKeys: []string{"order_id"},
			DataProperties: []*interfaces.DataProperty{
				{Name: "order_id", Type: "integer", MappedField: &interfaces.Field{Name: "order_id"}},
				{Name: "status", Type: "string", MappedField: &interfaces.Field{Name: "order_status"}},
				{Name: "amount", Type: "float"},
			},
		},
	}
}

func Test_objectTypeService_UpdateObjectInstanceProperties(t *testing.T) {
	Convey("Test UpdateObjectInstanceProperties\n", t, func() {
		ctx := context.Background()
		mockCtrl := gomock.NewController(t)
		defer mockCtrl.Finish()

		ota := bmock.NewMockObjectTypeAccess(mockCtrl)
		ps := bmock.NewMockPermissionService(mockCtrl)
		vbs := bmock.NewMockVegaBackendService(mockCtrl)
		service := &objectTypeService{
			appSetting: &common.AppSetting{},
			ota:        ota,
			ps:         ps,
			vbs:        vbs,
		}

		expectPermission := func() {
			ota.EXPECT().CheckObjectTypeExistByID(gomock.Any(), "kn1", interfaces.MAIN_BRANCH, "ot1").
				Return("订单", true, nil)
			ps.EXPECT().CheckPermission(gomock.Any(),
				interfaces.KNChildPermissionResource(interfaces.RESOURCE_TYPE_OBJECT_TYPE, "kn1", "ot1"),
				[]string{interfaces.OPERATION_TYPE_MODIFY}).Return(nil)
			ota.EXPECT().GetObjectTypeByID(gomock.Any(), gomock.Any(), "kn1", interfaces.MAIN_BRANCH, "ot1").
				Return(instanceTestObjectType(), nil)
			expectDatasetCapability(vbs)
		}

		Convey("Writes only the requested property into the mapped dataset field\n", func() {
			expectPermission()
			vbs.EXPECT().QueryResourceData(gomock.Any(), "dataset1", gomock.Any()).
				DoAndReturn(func(_ context.Context, _ string, params *interfaces.ResourceDataQueryParams) (*interfaces.DatasetQueryResponse, error) {
					So(params.Paging, ShouldResemble, interfaces.ResourceDataPagingRequest{Mode: "single", Limit: 2})
					So(params.FilterCondition, ShouldResemble, map[string]any{
						"field":      "order_id",
						"operation":  "==",
						"value":      int64(1001),
						"value_from": "const",
					})
					So(params.OutputFields, ShouldContain, "order_status")
					return &interfaces.DatasetQueryResponse{
						Entries: []map[string]any{{
							"_id":          "doc-1",
							"order_id":     json.Number("1001"),
							"order_status": "open",
						}},
						TotalCount: 1,
					}, nil
				})
			vbs.EXPECT().PatchDatasetDocument(gomock.Any(), "dataset1", "doc-1", map[string]any{
				"order_status": "closed",
			}).Return(nil)

			result, err := service.UpdateObjectInstanceProperties(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstancePropertyUpdateRequest{
					PrimaryKeyValues: map[string]any{"order_id": json.Number("1001")},
					Properties:       map[string]any{"status": "closed"},
				})

			So(err, ShouldBeNil)
			So(result.InstanceID, ShouldEqual, "doc-1")
			So(result.UpdatedProperties, ShouldResemble, map[string]any{"status": "closed"})
			So(result.PreviousValues, ShouldResemble, map[string]any{"status": "open"})
		})

		Convey("Combines composite primary keys with AND and keeps large integers exact\n", func() {
			objectType := instanceTestObjectType()
			objectType.PrimaryKeys = []string{"order_id", "region"}
			objectType.DataProperties = append(objectType.DataProperties,
				&interfaces.DataProperty{Name: "region", Type: "string", MappedField: &interfaces.Field{Name: "region_code"}})
			ota.EXPECT().CheckObjectTypeExistByID(gomock.Any(), "kn1", interfaces.MAIN_BRANCH, "ot1").Return("订单", true, nil)
			ps.EXPECT().CheckPermission(gomock.Any(), gomock.Any(), []string{interfaces.OPERATION_TYPE_MODIFY}).Return(nil)
			ota.EXPECT().GetObjectTypeByID(gomock.Any(), gomock.Any(), "kn1", interfaces.MAIN_BRANCH, "ot1").Return(objectType, nil)
			expectDatasetCapability(vbs)

			vbs.EXPECT().QueryResourceData(gomock.Any(), "dataset1", gomock.Any()).
				DoAndReturn(func(_ context.Context, _ string, params *interfaces.ResourceDataQueryParams) (*interfaces.DatasetQueryResponse, error) {
					subConditions, ok := params.FilterCondition["sub_conditions"].([]map[string]any)
					So(ok, ShouldBeTrue)
					So(params.FilterCondition["operation"], ShouldEqual, "and")
					So(subConditions, ShouldResemble, []map[string]any{
						{"field": "order_id", "operation": "==", "value": int64(9007199254740993), "value_from": "const"},
						{"field": "region_code", "operation": "==", "value": "north", "value_from": "const"},
					})
					return &interfaces.DatasetQueryResponse{
						Entries: []map[string]any{{"_id": "doc-1", "order_status": "open"}},
					}, nil
				})
			vbs.EXPECT().PatchDatasetDocument(gomock.Any(), "dataset1", "doc-1", map[string]any{"order_status": "closed"}).Return(nil)

			_, err := service.UpdateObjectInstanceProperties(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstancePropertyUpdateRequest{
					PrimaryKeyValues: map[string]any{
						"order_id": json.Number("9007199254740993"),
						"region":   "north",
					},
					Properties: map[string]any{"status": "closed"},
				})
			So(err, ShouldBeNil)
		})

		Convey("Returns 404 when no instance matches the primary key\n", func() {
			expectPermission()
			vbs.EXPECT().QueryResourceData(gomock.Any(), "dataset1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{}}, nil)

			_, err := service.UpdateObjectInstanceProperties(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstancePropertyUpdateRequest{
					PrimaryKeyValues: map[string]any{"order_id": json.Number("1")},
					Properties:       map[string]any{"status": "closed"},
				})

			So(err, ShouldNotBeNil)
			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusNotFound)
			So(err.(*rest.HTTPError).BaseError.ErrorCode, ShouldEqual, berrors.BknBackend_ObjectType_InstanceNotFound)
		})

		Convey("Returns 409 when the primary key matches more than one instance\n", func() {
			expectPermission()
			vbs.EXPECT().QueryResourceData(gomock.Any(), "dataset1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{
					{"_id": "doc-1", "order_status": "open"},
					{"_id": "doc-2", "order_status": "open"},
				}}, nil)

			_, err := service.UpdateObjectInstanceProperties(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstancePropertyUpdateRequest{
					PrimaryKeyValues: map[string]any{"order_id": json.Number("1")},
					Properties:       map[string]any{"status": "closed"},
				})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusConflict)
			So(err.(*rest.HTTPError).BaseError.ErrorCode, ShouldEqual, berrors.BknBackend_ObjectType_InstanceConflict)
		})

		Convey("Returns 409 without writing when the stored value differs from the expected one\n", func() {
			expectPermission()
			vbs.EXPECT().QueryResourceData(gomock.Any(), "dataset1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{{
					"_id":          "doc-1",
					"order_status": "closed",
				}}}, nil)

			_, err := service.UpdateObjectInstanceProperties(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstancePropertyUpdateRequest{
					PrimaryKeyValues:      map[string]any{"order_id": json.Number("1")},
					Properties:            map[string]any{"status": "cancelled"},
					ExpectedCurrentValues: map[string]any{"status": "open"},
				})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusConflict)
			So(err.(*rest.HTTPError).BaseError.ErrorCode, ShouldEqual, berrors.BknBackend_ObjectType_InstanceConflict)
		})

		Convey("Writes when the stored value equals the expected one\n", func() {
			expectPermission()
			vbs.EXPECT().QueryResourceData(gomock.Any(), "dataset1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{{
					"_id":          "doc-1",
					"order_status": "open",
				}}}, nil)
			vbs.EXPECT().PatchDatasetDocument(gomock.Any(), "dataset1", "doc-1", map[string]any{"order_status": "closed"}).Return(nil)

			_, err := service.UpdateObjectInstanceProperties(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstancePropertyUpdateRequest{
					PrimaryKeyValues:      map[string]any{"order_id": json.Number("1")},
					Properties:            map[string]any{"status": "closed"},
					ExpectedCurrentValues: map[string]any{"status": "open"},
				})
			So(err, ShouldBeNil)
		})

		Convey("Rejects a property that is not a data property\n", func() {
			expectPermission()

			_, err := service.UpdateObjectInstanceProperties(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstancePropertyUpdateRequest{
					PrimaryKeyValues: map[string]any{"order_id": json.Number("1")},
					Properties:       map[string]any{"missing": "x"},
				})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusBadRequest)
		})

		Convey("Rejects updating a primary-key property\n", func() {
			expectPermission()

			_, err := service.UpdateObjectInstanceProperties(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstancePropertyUpdateRequest{
					PrimaryKeyValues: map[string]any{"order_id": json.Number("1")},
					Properties:       map[string]any{"order_id": json.Number("2")},
				})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusBadRequest)
		})

		Convey("Rejects a missing primary-key value\n", func() {
			expectPermission()

			_, err := service.UpdateObjectInstanceProperties(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstancePropertyUpdateRequest{
					PrimaryKeyValues: map[string]any{},
					Properties:       map[string]any{"status": "closed"},
				})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusBadRequest)
		})

		Convey("Rejects an instance whose row has no document id\n", func() {
			expectPermission()
			vbs.EXPECT().QueryResourceData(gomock.Any(), "dataset1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{{
					"order_status": "open",
				}}}, nil)

			_, err := service.UpdateObjectInstanceProperties(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstancePropertyUpdateRequest{
					PrimaryKeyValues: map[string]any{"order_id": json.Number("1")},
					Properties:       map[string]any{"status": "closed"},
				})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusBadRequest)
		})

		Convey("Surfaces a refused dataset write as 403\n", func() {
			expectPermission()
			vbs.EXPECT().QueryResourceData(gomock.Any(), "dataset1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{{
					"_id":          "doc-1",
					"order_status": "open",
				}}}, nil)
			vbs.EXPECT().PatchDatasetDocument(gomock.Any(), "dataset1", "doc-1", gomock.Any()).
				Return(&interfaces.VegaStatusError{
					Operation:  "PatchDatasetDocument",
					HTTPStatus: http.StatusForbidden,
					Cause:      "write privilege denied (source error 1142)",
				})

			_, err := service.UpdateObjectInstanceProperties(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstancePropertyUpdateRequest{
					PrimaryKeyValues: map[string]any{"order_id": json.Number("1")},
					Properties:       map[string]any{"status": "closed"},
				})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusForbidden)
			So(err.(*rest.HTTPError).BaseError.ErrorDetails, ShouldEqual, "write privilege denied (source error 1142)")
		})
	})
}
