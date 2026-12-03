// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package driveradapters

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	. "github.com/smartystreets/goconvey/convey"
	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func Test_ObjectTypeRestHandler_UpdateObjectInstancePropertiesByIn(t *testing.T) {
	Convey("Test ObjectTypeHandler UpdateObjectInstancePropertiesByIn\n", t, func() {
		test := setGinMode()
		defer test()
		_, mockCtrl, engine, ots, _, _, kns := newObjectTypeTestHandler(t)
		defer mockCtrl.Finish()

		knID := "kn1"
		otID := "ot1"
		path := "/api/bkn-backend/in/v1/knowledge-networks/" + knID + "/object-types/" + otID + "/instances"
		body := []byte(`{"primary_key_values":{"order_id":9007199254740993},"properties":{"status":"closed"}}`)

		Convey("Returns the write result and falls back to the branch query parameter\n", func() {
			kns.EXPECT().CheckKNExistByID(gomock.Any(), knID, "dev").Return(knID, true, nil)
			ots.EXPECT().UpdateObjectInstanceProperties(gomock.Any(), knID, "dev", otID, gomock.Any()).
				DoAndReturn(func(_ context.Context, _ string, _ string, _ string,
					request *interfaces.ObjectInstancePropertyUpdateRequest) (*interfaces.ObjectInstancePropertyUpdateResult, error) {
					// The handler must decode numbers with UseNumber so large primary keys stay exact.
					So(request.PrimaryKeyValues["order_id"], ShouldResemble, json.Number("9007199254740993"))
					So(request.Properties, ShouldResemble, map[string]any{"status": "closed"})
					return &interfaces.ObjectInstancePropertyUpdateResult{
						InstanceID:        "doc-1",
						PrimaryKeyValues:  request.PrimaryKeyValues,
						UpdatedProperties: request.Properties,
					}, nil
				})

			req := httptest.NewRequest(http.MethodPatch, path+"?branch=dev", bytes.NewReader(body))
			req.Header.Set(interfaces.CONTENT_TYPE_NAME, interfaces.CONTENT_TYPE_JSON)
			req.Header.Set(interfaces.HTTP_HEADER_ACCOUNT_ID, "user1")
			w := httptest.NewRecorder()
			engine.ServeHTTP(w, req)

			So(w.Result().StatusCode, ShouldEqual, http.StatusOK)
			var result interfaces.ObjectInstancePropertyUpdateResult
			So(json.Unmarshal(w.Body.Bytes(), &result), ShouldBeNil)
			So(result.InstanceID, ShouldEqual, "doc-1")
		})

		Convey("Defaults the branch to main when neither body nor query names one\n", func() {
			kns.EXPECT().CheckKNExistByID(gomock.Any(), knID, interfaces.MAIN_BRANCH).Return(knID, true, nil)
			ots.EXPECT().UpdateObjectInstanceProperties(gomock.Any(), knID, interfaces.MAIN_BRANCH, otID, gomock.Any()).
				Return(&interfaces.ObjectInstancePropertyUpdateResult{InstanceID: "doc-1"}, nil)

			req := httptest.NewRequest(http.MethodPatch, path, bytes.NewReader(body))
			req.Header.Set(interfaces.CONTENT_TYPE_NAME, interfaces.CONTENT_TYPE_JSON)
			req.Header.Set(interfaces.HTTP_HEADER_ACCOUNT_ID, "user1")
			w := httptest.NewRecorder()
			engine.ServeHTTP(w, req)

			So(w.Result().StatusCode, ShouldEqual, http.StatusOK)
		})

		Convey("Rejects a body that is not JSON\n", func() {
			req := httptest.NewRequest(http.MethodPatch, path, bytes.NewReader([]byte(`not-json`)))
			req.Header.Set(interfaces.CONTENT_TYPE_NAME, interfaces.CONTENT_TYPE_JSON)
			req.Header.Set(interfaces.HTTP_HEADER_ACCOUNT_ID, "user1")
			w := httptest.NewRecorder()
			engine.ServeHTTP(w, req)

			So(w.Result().StatusCode, ShouldEqual, http.StatusBadRequest)
		})

		Convey("Returns 404 when the knowledge network does not exist\n", func() {
			kns.EXPECT().CheckKNExistByID(gomock.Any(), knID, interfaces.MAIN_BRANCH).Return("", false, nil)

			req := httptest.NewRequest(http.MethodPatch, path, bytes.NewReader(body))
			req.Header.Set(interfaces.CONTENT_TYPE_NAME, interfaces.CONTENT_TYPE_JSON)
			req.Header.Set(interfaces.HTTP_HEADER_ACCOUNT_ID, "user1")
			w := httptest.NewRecorder()
			engine.ServeHTTP(w, req)

			So(w.Result().StatusCode, ShouldEqual, http.StatusNotFound)
		})
	})
}
