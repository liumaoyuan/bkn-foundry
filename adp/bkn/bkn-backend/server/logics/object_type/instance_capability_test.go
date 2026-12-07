// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"net/http"
	"testing"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	. "github.com/smartystreets/goconvey/convey"
	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	bmock "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
)

func instanceCapabilityTestObjectType() *interfaces.ObjectType {
	return &interfaces.ObjectType{
		ObjectTypeWithKeyField: interfaces.ObjectTypeWithKeyField{
			OTID:   "ot1",
			OTName: "舰船",
			DataSource: &interfaces.ResourceInfo{
				ID:   "res1",
				Type: interfaces.DATA_SOURCE_TYPE_RESOURCE,
			},
			PrimaryKeys: []string{"ship_id"},
			DataProperties: []*interfaces.DataProperty{
				{Name: "ship_id", Type: "integer", MappedField: &interfaces.Field{Name: "id"}},
				{Name: "kind", Type: "string", MappedField: &interfaces.Field{Name: "kind"}},
				{Name: "name", Type: "string"},
			},
		},
	}
}

// expectDatasetCapability makes capability derivation resolve the dataset resource behind
// instanceTestObjectType.
func expectDatasetCapability(vbs *bmock.MockVegaBackendService) {
	vbs.EXPECT().GetResourceByID(gomock.Any(), "dataset1").Return(&interfaces.VegaResource{
		ID:       "dataset1",
		Category: resourceCategoryDataset,
	}, nil)
}

func Test_objectTypeService_instanceCapability(t *testing.T) {
	Convey("Test instanceCapability\n", t, func() {
		ctx := context.Background()
		mockCtrl := gomock.NewController(t)
		defer mockCtrl.Finish()

		vbs := bmock.NewMockVegaBackendService(mockCtrl)
		service := &objectTypeService{
			appSetting: &common.AppSetting{},
			vbs:        vbs,
		}

		Convey("Derives identity and writable fields from a dataset resource\n", func() {
			vbs.EXPECT().GetResourceByID(gomock.Any(), "res1").Return(&interfaces.VegaResource{
				ID:       "res1",
				Category: resourceCategoryDataset,
			}, nil)

			capability, err := service.instanceCapability(ctx, "kn1", interfaces.MAIN_BRANCH,
				instanceCapabilityTestObjectType())

			So(err, ShouldBeNil)
			So(capability.ResourceCategory, ShouldEqual, resourceCategoryDataset)
			So(capability.CanCreate, ShouldBeTrue)
			So(capability.CanUpdate, ShouldBeTrue)
			So(capability.CanDelete, ShouldBeTrue)
			So(capability.IdentityFields, ShouldResemble, []string{"ship_id"})
			So(capability.IdentitySourceFields, ShouldResemble, []string{"id"})
			So(capability.WritableFields, ShouldResemble, map[string]string{"kind": "kind", "name": "name"})
			So(capability.FieldTypes, ShouldResemble, map[string]string{
				"ship_id": "integer", "kind": "string", "name": "string",
			})
			So(capability.PrimaryKeyFields, ShouldBeEmpty)
		})

		Convey("Requires primary-key metadata for a table resource\n", func() {
			vbs.EXPECT().GetResourceByID(gomock.Any(), "res1").Return(&interfaces.VegaResource{
				ID:       "res1",
				Category: resourceCategoryTable,
				SourceMetadata: map[string]any{
					"primary_keys": []any{"ID"},
				},
			}, nil)

			capability, err := service.instanceCapability(ctx, "kn1", interfaces.MAIN_BRANCH,
				instanceCapabilityTestObjectType())

			So(err, ShouldBeNil)
			So(capability.ResourceCategory, ShouldEqual, resourceCategoryTable)
			So(capability.PrimaryKeyFields, ShouldResemble, []string{"ID"})
			So(capability.CanCreate, ShouldBeTrue)
		})

		Convey("Rejects a table resource without primary-key metadata before any write\n", func() {
			vbs.EXPECT().GetResourceByID(gomock.Any(), "res1").Return(&interfaces.VegaResource{
				ID:       "res1",
				Category: resourceCategoryTable,
			}, nil).Times(2) // A rejected capability is not cached.

			for attempt := 0; attempt < 2; attempt++ {
				_, err := service.instanceCapability(ctx, "kn1", interfaces.MAIN_BRANCH,
					instanceCapabilityTestObjectType())
				So(err, ShouldNotBeNil)
				httpErr, ok := err.(*rest.HTTPError)
				So(ok, ShouldBeTrue)
				So(httpErr.HTTPCode, ShouldEqual, http.StatusBadRequest)
			}
		})

		Convey("Rejects a resource category the instance engine cannot write\n", func() {
			vbs.EXPECT().GetResourceByID(gomock.Any(), "res1").Return(&interfaces.VegaResource{
				ID:       "res1",
				Category: "index",
			}, nil)

			_, err := service.instanceCapability(ctx, "kn1", interfaces.MAIN_BRANCH,
				instanceCapabilityTestObjectType())

			So(err, ShouldNotBeNil)
			httpErr, ok := err.(*rest.HTTPError)
			So(ok, ShouldBeTrue)
			So(httpErr.HTTPCode, ShouldEqual, http.StatusBadRequest)
		})

		Convey("Caches per knowledge network, branch and object type, and invalidation rebuilds\n", func() {
			vbs.EXPECT().GetResourceByID(gomock.Any(), "res1").Return(&interfaces.VegaResource{
				ID:       "res1",
				Category: resourceCategoryDataset,
			}, nil).Times(2)

			first, err := service.instanceCapability(ctx, "kn1", interfaces.MAIN_BRANCH,
				instanceCapabilityTestObjectType())
			So(err, ShouldBeNil)
			second, err := service.instanceCapability(ctx, "kn1", interfaces.MAIN_BRANCH,
				instanceCapabilityTestObjectType())
			So(err, ShouldBeNil)
			So(second, ShouldEqual, first) // Served from cache, no second resource call.

			service.InvalidateInstanceCapability("kn1", interfaces.MAIN_BRANCH, "ot1")
			_, err = service.instanceCapability(ctx, "kn1", interfaces.MAIN_BRANCH,
				instanceCapabilityTestObjectType())
			So(err, ShouldBeNil)
		})
	})
}
