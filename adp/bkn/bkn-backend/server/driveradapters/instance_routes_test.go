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
	"strings"
	"testing"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	mocks "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
	"github.com/openbkn-ai/bkn-foundry/comm-go/hydra"
	"go.uber.org/mock/gomock"
)

func TestInstanceRoutes(t *testing.T) {
	defer setGinMode()()
	h, ctrl, engine, ots, _, _, kns := newObjectTypeTestHandler(t)
	defer ctrl.Finish()
	h.as.(*mocks.MockAuthService).EXPECT().VerifyToken(gomock.Any(), gomock.Any()).Return(hydra.Visitor{ID: "owner", Type: "user"}, nil).Times(3)
	kns.EXPECT().CheckKNExistByID(gomock.Any(), "kn", "dev").Return("kn", true, nil).Times(4)
	path := "/api/bkn-backend/v1/knowledge-networks/kn/object-types/device/instances"
	call := func(method, url, body string, status int) string {
		t.Helper()
		req := httptest.NewRequest(method, url+"?branch=dev", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Account-ID", "other")
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("%s: %d %s", url, w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	ots.EXPECT().GetInstanceEditorSchema(gomock.Any(), "kn", "dev", "device").Return(&interfaces.InstanceEditorSchema{ObjectTypeID: "device"}, nil)
	call("GET", path+"/schema", "", 200)
	ots.EXPECT().DeleteObjectInstance(gomock.Any(), "kn", "dev", "device", gomock.Any()).Return(&interfaces.ObjectInstanceDeleteResult{}, nil)
	call("DELETE", path, `{"primary_key_values":{"id":1}}`, 200)
	ots.EXPECT().CreateObjectInstance(gomock.Any(), "kn", "dev", "device", gomock.Any()).DoAndReturn(func(ctx context.Context, _, _, _ string, req *interfaces.ObjectInstanceCreateRequest) (*interfaces.ObjectInstanceCreateResult, error) {
		if ctx.Value(interfaces.ACCOUNT_INFO_KEY).(interfaces.AccountInfo).ID != "owner" || req.Properties["id"] != json.Number("9007199254740993") {
			t.Fatal("lost account or numeric precision")
		}
		return &interfaces.ObjectInstanceCreateResult{PrimaryKeyValues: req.Properties}, nil
	})
	response := call(http.MethodPost, path+"/batch-create", `{"items":[{},{"properties":{"id":9007199254740993}}]}`, 200)
	if !strings.Contains(response, `"succeeded":1`) || !strings.Contains(response, `"failed":1`) || !strings.Contains(response, "9007199254740993") {
		t.Fatal(response)
	}
	inner := strings.Replace(path, "/v1/", "/in/v1/", 1)
	ots.EXPECT().UpdateObjectInstanceProperties(gomock.Any(), "kn", "dev", "device", gomock.Any()).Return(&interfaces.ObjectInstancePropertyUpdateResult{}, nil)
	call("POST", inner+"/batch-update", `{"items":[{"primary_key_values":{"id":1},"properties":{"x":"a"}}]}`, 200)
	for _, body := range []string{`{"items":[]}`, `{"items":[{}]} {}`, `{"items":[{"resource_id":"bad"}]}`, `{"items":[` + strings.Repeat("{},", 200) + "{}]}"} {
		call("POST", inner+"/batch-delete", body, 400)
	}
}
