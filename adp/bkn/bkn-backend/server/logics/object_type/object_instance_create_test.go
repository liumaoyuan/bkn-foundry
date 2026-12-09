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

func instanceTableObjectType() *interfaces.ObjectType {
	return &interfaces.ObjectType{
		ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
			OTID:   "ot1",
			OTName: "舰船",
			DataSource: &interfaces.ResourceInfo{
				ID:   "table1",
				Type: interfaces.DATA_SOURCE_TYPE_RESOURCE,
			},
			PrimaryKeys: []string{"ship_id"},
			DataProperties: []*interfaces.DataProperty{
				{Name: "ship_id", Type: "integer", MappedField: &interfaces.Field{Name: "ID"}},
				{Name: "kind", Type: "string", MappedField: &interfaces.Field{Name: "kind"}},
			},
		},
	}
}

// expectTableCapability makes capability derivation resolve a table resource whose
// source primary key is the ID column.
func expectTableCapability(vbs *bmock.MockVegaBackendService) {
	vbs.EXPECT().GetResourceByID(gomock.Any(), "table1").Return(&interfaces.VegaResource{
		ID:       "table1",
		Category: resourceCategoryTable,
		SourceMetadata: map[string]any{
			"primary_keys": []any{"ID"},
		},
	}, nil)
}

func Test_objectTypeService_CreateObjectInstance(t *testing.T) {
	Convey("Test CreateObjectInstance\n", t, func() {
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
				Return("舰船", true, nil)
			ps.EXPECT().CheckPermission(gomock.Any(),
				interfaces.KNChildPermissionResource(interfaces.RESOURCE_TYPE_OBJECT_TYPE, "kn1", "ot1"),
				[]string{interfaces.OPERATION_TYPE_MODIFY}).Return(nil)
			ota.EXPECT().GetObjectTypeByID(gomock.Any(), gomock.Any(), "kn1", interfaces.MAIN_BRANCH, "ot1").
				Return(instanceTableObjectType(), nil)
			expectTableCapability(vbs)
		}

		Convey("Inserts a row into the table and echoes the normalized values\n", func() {
			expectPermission()
			vbs.EXPECT().QueryResourceData(gomock.Any(), "table1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{}}, nil)
			vbs.EXPECT().CreateTableRow(gomock.Any(), "table1", &interfaces.TableRowCreateRequest{
				Values: map[string]any{"ID": int64(7), "kind": "ship"},
			}).Return(&interfaces.TableRowWriteResult{AffectedRows: 1}, nil)

			result, err := service.CreateObjectInstance(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstanceCreateRequest{
					Properties: map[string]any{
						"ship_id": json.Number("7"),
						"kind":    "ship",
					},
				})

			So(err, ShouldBeNil)
			So(result.InstanceID, ShouldBeEmpty)
			So(result.PrimaryKeyValues, ShouldResemble, map[string]any{"ship_id": int64(7)})
			So(result.Properties, ShouldResemble, map[string]any{"ship_id": int64(7), "kind": "ship"})
		})

		Convey("Returns 409 without inserting when the primary key already exists\n", func() {
			expectPermission()
			vbs.EXPECT().QueryResourceData(gomock.Any(), "table1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{{"ID": json.Number("7")}}}, nil)

			_, err := service.CreateObjectInstance(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstanceCreateRequest{
					Properties: map[string]any{"ship_id": json.Number("7")},
				})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusConflict)
			So(err.(*rest.HTTPError).BaseError.ErrorCode, ShouldEqual, berrors.BknBackend_ObjectType_InstanceConflict)
		})

		Convey("Maps a refused table insert to 400\n", func() {
			expectPermission()
			vbs.EXPECT().QueryResourceData(gomock.Any(), "table1", gomock.Any()).
				Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{}}, nil)
			vbs.EXPECT().CreateTableRow(gomock.Any(), "table1", gomock.Any()).
				Return(nil, &interfaces.VegaStatusError{
					Operation:  "CreateTableRow",
					HTTPStatus: http.StatusBadRequest,
				})

			_, err := service.CreateObjectInstance(ctx, "kn1", interfaces.MAIN_BRANCH, "ot1",
				&interfaces.ObjectInstanceCreateRequest{
					Properties: map[string]any{"ship_id": json.Number("7")},
				})

			So(err.(*rest.HTTPError).HTTPCode, ShouldEqual, http.StatusBadRequest)
			So(err.(*rest.HTTPError).BaseError.ErrorCode, ShouldEqual, berrors.BknBackend_ObjectType_InvalidParameter)
		})
	})
}
