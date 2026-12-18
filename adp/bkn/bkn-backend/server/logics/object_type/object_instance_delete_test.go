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

func Test_objectTypeService_DeleteObjectInstance(t *testing.T) {
	Convey("Test DeleteObjectInstance\n", t, func() {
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

		expectPermission := func(objectType *interfaces.ObjectType) {
			ota.EXPECT().CheckObjectTypeExistByID(gomock.Any(), "kn1", interfaces.MAIN_BRANCH, "ot1").
				Return(objectType.OTName, true, nil)
			ps.EXPECT().CheckPermission(gomock.Any(),
				interfaces.KNChildPermissionResource(interfaces.RESOURCE_TYPE_OBJECT_TYPE, "kn1", "ot1"),
				[]string{interfaces.OPERATION_TYPE_MODIFY}).Return(nil)
			ota.EXPECT().GetObjectTypeByID(gomock.Any(), gomock.Any(), "kn1", interfaces.MAIN_BRANCH, "ot1").
				Return(objectType, nil)
		}

		Convey("Deletes a table row addressed by the complete primary key\n", func() {
			expectPermission(instanceTableObjectType())
			expectTableCapability(vbs)
			vbs.EXPECT().QueryResourceData(gomock.Any(), "table1", gomock.Any()).
				DoAndReturn(func(_ context.Context, _ string, params *interfaces.ResourceDataQueryParams) (*interfaces.DatasetQueryResponse, error) {
					So(params.OutputFields, ShouldResemble, []string{"ID", "kind"})
					So(params.FilterCondition, ShouldResemble, map[string]any{
						"field":      "ID",
						"operation":  "==",
						"value":      int64(7),
						"value_from": "const",
					})
					return &interfaces.DatasetQueryResponse{
						Entries: []map[string]any{{"ID": json.Number("7")}},
					}, nil
				})
			vbs.EXPECT().DeleteTableRow(gomock.Any(), "table1", &interfaces.TableRowDeleteRequest{
				Identity: map[string]any{"ID": int64(7)},
				Expected: map[string]any{},
			}).Return(&interfaces.TableRowWriteResult{AffectedRows: 1}, nil)

			result, err := service.DeleteObjectInstance(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstanceDeleteRequest{
					PrimaryKeyValues: map[string]any{"ship_id": json.Number("7")},
				})

			So(err, ShouldBeNil)
			So(result.InstanceID, ShouldBeEmpty)
			So(result.PrimaryKeyValues, ShouldResemble, map[string]any{"ship_id": json.Number("7")})
		})

		Convey("Deletes a dataset document by its document id\n", func() {
			expectPermission(instanceTestObjectType())
			expectDatasetCapability(vbs)
			vbs.EXPECT().QueryResourceData(gomock.Any(), "dataset1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{
					Entries: []map[string]any{{"_id": "doc-1", "order_id": json.Number("1")}},
				}, nil)
			vbs.EXPECT().DeleteDatasetDocumentByID(gomock.Any(), "dataset1", "doc-1").Return(nil)

			result, err := service.DeleteObjectInstance(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstanceDeleteRequest{
					PrimaryKeyValues: map[string]any{"order_id": json.Number("1")},
				})

			So(err, ShouldBeNil)
			So(result.InstanceID, ShouldEqual, "doc-1")
		})

		Convey("Passes the expected values through to the table write\n", func() {
			expectPermission(instanceTableObjectType())
			expectTableCapability(vbs)
			vbs.EXPECT().QueryResourceData(gomock.Any(), "table1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{
					Entries: []map[string]any{{"ID": json.Number("7"), "kind": "ship"}},
				}, nil)
			vbs.EXPECT().DeleteTableRow(gomock.Any(), "table1", &interfaces.TableRowDeleteRequest{
				Identity: map[string]any{"ID": int64(7)},
				Expected: map[string]any{"kind": "ship"},
			}).Return(&interfaces.TableRowWriteResult{AffectedRows: 1}, nil)

			_, err := service.DeleteObjectInstance(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstanceDeleteRequest{
					PrimaryKeyValues:      map[string]any{"ship_id": json.Number("7")},
					ExpectedCurrentValues: map[string]any{"kind": "ship"},
				})

			So(err, ShouldBeNil)
		})

		Convey("Returns 409 without deleting when the expected value differs\n", func() {
			expectPermission(instanceTableObjectType())
			expectTableCapability(vbs)
			vbs.EXPECT().QueryResourceData(gomock.Any(), "table1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{
					Entries: []map[string]any{{"ID": json.Number("7"), "kind": "test"}},
				}, nil)

			_, err := service.DeleteObjectInstance(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstanceDeleteRequest{
					PrimaryKeyValues:      map[string]any{"ship_id": json.Number("7")},
					ExpectedCurrentValues: map[string]any{"kind": "ship"},
				})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusConflict)
			So(err.(*rest.HTTPError).BaseError.ErrorCode, ShouldEqual, berrors.BknBackend_ObjectType_InstanceConflict)
		})

		Convey("Returns 404 when no instance matches the primary key\n", func() {
			expectPermission(instanceTableObjectType())
			expectTableCapability(vbs)
			vbs.EXPECT().QueryResourceData(gomock.Any(), "table1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{}}, nil)

			_, err := service.DeleteObjectInstance(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstanceDeleteRequest{
					PrimaryKeyValues: map[string]any{"ship_id": json.Number("7")},
				})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusNotFound)
			So(err.(*rest.HTTPError).BaseError.ErrorCode, ShouldEqual, berrors.BknBackend_ObjectType_InstanceNotFound)
		})

		Convey("Returns 409 when the primary key matches more than one row\n", func() {
			expectPermission(instanceTableObjectType())
			expectTableCapability(vbs)
			vbs.EXPECT().QueryResourceData(gomock.Any(), "table1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{
					{"ID": json.Number("7")},
					{"ID": json.Number("7")},
				}}, nil)

			_, err := service.DeleteObjectInstance(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstanceDeleteRequest{
					PrimaryKeyValues: map[string]any{"ship_id": json.Number("7")},
				})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusConflict)
			So(err.(*rest.HTTPError).BaseError.ErrorCode, ShouldEqual, berrors.BknBackend_ObjectType_InstanceConflict)
		})

		Convey("Rejects a missing primary-key value before any read\n", func() {
			expectPermission(instanceTableObjectType())
			expectTableCapability(vbs)

			_, err := service.DeleteObjectInstance(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstanceDeleteRequest{PrimaryKeyValues: map[string]any{}})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusBadRequest)
			So(err.(*rest.HTTPError).BaseError.ErrorCode, ShouldEqual, berrors.BknBackend_ObjectType_InvalidParameter)
		})

		Convey("Maps a refused table delete to 403\n", func() {
			expectPermission(instanceTableObjectType())
			expectTableCapability(vbs)
			vbs.EXPECT().QueryResourceData(gomock.Any(), "table1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{
					Entries: []map[string]any{{"ID": json.Number("7")}},
				}, nil)
			vbs.EXPECT().DeleteTableRow(gomock.Any(), "table1", gomock.Any()).
				Return(nil, &interfaces.VegaStatusError{
					Operation:  "DeleteTableRow",
					HTTPStatus: http.StatusForbidden,
				})

			_, err := service.DeleteObjectInstance(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstanceDeleteRequest{
					PrimaryKeyValues: map[string]any{"ship_id": json.Number("7")},
				})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusForbidden)
		})
	})
}
