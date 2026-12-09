// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"errors"
	"net/http"
	"testing"

	. "github.com/smartystreets/goconvey/convey"
	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	bmock "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
)

func instanceStoreTestCapability(category string) *InstanceCapability {
	return &InstanceCapability{
		ObjectTypeID:         "ot1",
		DataSource:           &interfaces.ResourceInfo{ID: "res1", Type: interfaces.DATA_SOURCE_TYPE_RESOURCE},
		ResourceCategory:     category,
		IdentityFields:       []string{"ship_id"},
		IdentitySourceFields: []string{"id"},
	}
}

func Test_instanceStoreFor(t *testing.T) {
	Convey("Test instanceStoreFor\n", t, func() {
		vbs := bmock.NewMockVegaBackendService(gomock.NewController(t))

		Convey("Selects the adapter by resource category\n", func() {
			store, err := instanceStoreFor(context.Background(), vbs,
				instanceStoreTestCapability(resourceCategoryDataset))
			So(err, ShouldBeNil)
			So(store, ShouldHaveSameTypeAs, datasetInstanceStore{})

			store, err = instanceStoreFor(context.Background(), vbs,
				instanceStoreTestCapability(resourceCategoryTable))
			So(err, ShouldBeNil)
			So(store, ShouldHaveSameTypeAs, tableInstanceStore{})
		})

		Convey("Rejects an unknown category\n", func() {
			_, err := instanceStoreFor(context.Background(), vbs,
				instanceStoreTestCapability("index"))
			So(err, ShouldNotBeNil)
		})
	})
}

func Test_datasetInstanceStore(t *testing.T) {
	Convey("Test datasetInstanceStore\n", t, func() {
		ctx := context.Background()
		mockCtrl := gomock.NewController(t)
		defer mockCtrl.Finish()
		vbs := bmock.NewMockVegaBackendService(mockCtrl)
		capability := instanceStoreTestCapability(resourceCategoryDataset)
		store := datasetInstanceStore{vbs: vbs}

		Convey("Creates a document with a generated ID and returns it\n", func() {
			var writtenID string
			vbs.EXPECT().WriteDatasetDocument(gomock.Any(), "res1", gomock.Any(), map[string]any{"id": int64(7)}).
				DoAndReturn(func(_ context.Context, _, docID string, _ map[string]any) error {
					writtenID = docID
					return nil
				})

			docID, err := store.Create(ctx, capability, map[string]any{"id": int64(7)})

			So(err, ShouldBeNil)
			So(docID, ShouldNotBeEmpty)
			So(docID, ShouldEqual, writtenID)
		})

		Convey("Patches the document the caller pre-read\n", func() {
			vbs.EXPECT().PatchDatasetDocument(gomock.Any(), "res1", "doc-1",
				map[string]any{"kind": "test"}).Return(nil)

			instanceID, err := store.Update(ctx, capability, "doc-1",
				map[string]any{"id": int64(7)}, map[string]any{"kind": "test"}, nil)

			So(err, ShouldBeNil)
			So(instanceID, ShouldEqual, "doc-1")
		})

		Convey("Refuses to write without a document ID\n", func() {
			_, err := store.Update(ctx, capability, "", nil, map[string]any{"kind": "test"}, nil)
			So(errors.Is(err, errInstanceDocumentIDUnavailable), ShouldBeTrue)

			err = store.Delete(ctx, capability, "", nil, nil)
			So(errors.Is(err, errInstanceDocumentIDUnavailable), ShouldBeTrue)
		})
	})
}

func Test_tableInstanceStore(t *testing.T) {
	Convey("Test tableInstanceStore\n", t, func() {
		ctx := context.Background()
		mockCtrl := gomock.NewController(t)
		defer mockCtrl.Finish()
		vbs := bmock.NewMockVegaBackendService(mockCtrl)
		capability := instanceStoreTestCapability(resourceCategoryTable)
		store := tableInstanceStore{vbs: vbs}

		Convey("Creates a row and reports no document ID\n", func() {
			vbs.EXPECT().CreateTableRow(gomock.Any(), "res1", &interfaces.TableRowCreateRequest{
				Values: map[string]any{"id": int64(7), "kind": "ship"},
			}).Return(&interfaces.TableRowWriteResult{AffectedRows: 1}, nil)

			docID, err := store.Create(ctx, capability,
				map[string]any{"id": int64(7), "kind": "ship"})

			So(err, ShouldBeNil)
			So(docID, ShouldBeEmpty)
		})

		Convey("Updates by identity with expected values\n", func() {
			vbs.EXPECT().UpdateTableRow(gomock.Any(), "res1", &interfaces.TableRowUpdateRequest{
				Identity: map[string]any{"id": int64(7)},
				Patch:    map[string]any{"kind": "test"},
				Expected: map[string]any{"kind": "ship"},
			}).Return(&interfaces.TableRowWriteResult{AffectedRows: 1}, nil)

			_, err := store.Update(ctx, capability, "",
				map[string]any{"id": int64(7)}, map[string]any{"kind": "test"},
				map[string]any{"kind": "ship"})

			So(err, ShouldBeNil)
		})

		Convey("Deletes by identity\n", func() {
			vbs.EXPECT().DeleteTableRow(gomock.Any(), "res1", &interfaces.TableRowDeleteRequest{
				Identity: map[string]any{"id": int64(7)},
			}).Return(&interfaces.TableRowWriteResult{AffectedRows: 1}, nil)

			So(store.Delete(ctx, capability, "", map[string]any{"id": int64(7)}, nil), ShouldBeNil)
		})

		Convey("Propagates the vega status so the caller can map 404 and 409\n", func() {
			vbs.EXPECT().DeleteTableRow(gomock.Any(), "res1", gomock.Any()).
				Return(nil, &interfaces.VegaStatusError{Operation: "DeleteTableRow", HTTPStatus: http.StatusNotFound})

			err := store.Delete(ctx, capability, "", map[string]any{"id": int64(7)}, nil)

			So(interfaces.IsVegaForbidden(err), ShouldBeFalse)
			var statusErr *interfaces.VegaStatusError
			So(errors.As(err, &statusErr), ShouldBeTrue)
			So(statusErr.HTTPStatus, ShouldEqual, http.StatusNotFound)
		})
	})
}
