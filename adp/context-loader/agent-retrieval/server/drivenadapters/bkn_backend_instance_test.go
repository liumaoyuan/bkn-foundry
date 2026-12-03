// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package drivenadapters

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/bytedance/sonic"
	"go.uber.org/mock/gomock"

	infraErr "github.com/openbkn-ai/bkn-foundry/adp/context-loader/agent-retrieval/server/infra/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/context-loader/agent-retrieval/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/context-loader/agent-retrieval/server/mocks"
)

// The MCP tool names the values property_values; bkn-backend names the same
// field properties. A rename on one side alone would silently write nothing.
func TestUpdateObjectInstancePropertySendsAPartialPatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLogger := mocks.NewMockLogger(ctrl)
	mockHTTPClient := mocks.NewMockHTTPClient(ctrl)
	mockLogger.EXPECT().WithContext(gomock.Any()).Return(mockLogger).AnyTimes()

	mockHTTPClient.EXPECT().
		PatchNoUnmarshal(gomock.Any(),
			"http://bkn/in/v1/knowledge-networks/kn-1/object-types/ot-1/instances?branch=dev",
			gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, _ map[string]string, body any) (int, []byte, error) {
			raw, err := sonic.Marshal(body)
			if err != nil {
				t.Fatalf("marshal request: %v", err)
			}
			var sent map[string]any
			if err := sonic.Unmarshal(raw, &sent); err != nil {
				t.Fatalf("unmarshal request: %v", err)
			}
			properties, ok := sent["properties"].(map[string]any)
			if !ok || properties["risk_level"] != "high" {
				t.Fatalf("properties = %#v, want the write under the bkn-backend name", sent["properties"])
			}
			if _, leaked := sent["property_values"]; leaked {
				t.Fatalf("request carries the MCP-side name: %s", raw)
			}
			return http.StatusOK, []byte(`{"instance_id":"doc-1","updated_properties":{"risk_level":"high"}}`), nil
		})

	client := &bknBackendAccess{logger: mockLogger, baseURL: "http://bkn", httpClient: mockHTTPClient}
	resp, err := client.UpdateObjectInstanceProperty(context.Background(),
		&interfaces.UpdateObjectInstancePropertyReq{
			KnID:             "kn-1",
			OtID:             "ot-1",
			Branch:           "dev",
			PrimaryKeyValues: map[string]any{"order_id": "o-1"},
			PropertyValues:   map[string]any{"risk_level": "high"},
		})
	if err != nil {
		t.Fatalf("UpdateObjectInstanceProperty() error = %v", err)
	}
	if resp.InstanceID != "doc-1" || resp.UpdatedProperties["risk_level"] != "high" {
		t.Fatalf("response = %+v", resp)
	}
}

// A conflict is the expected-value guard firing, not a gateway failure: the
// caller must see 409 and bkn-backend's own code so the model can retry with
// the current value instead of reporting a broken tool.
func TestUpdateObjectInstancePropertyPassesConflictThrough(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLogger := mocks.NewMockLogger(ctrl)
	mockHTTPClient := mocks.NewMockHTTPClient(ctrl)
	mockLogger.EXPECT().WithContext(gomock.Any()).Return(mockLogger).AnyTimes()
	mockLogger.EXPECT().Errorf(gomock.Any(), gomock.Any()).AnyTimes()
	mockHTTPClient.EXPECT().
		PatchNoUnmarshal(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(http.StatusConflict, []byte(`{"error_code":"BknBackend.ObjectType.InstanceConflict",`+
			`"description":"expected value mismatch","solution":"read the instance again"}`), nil)

	client := &bknBackendAccess{logger: mockLogger, baseURL: "http://bkn", httpClient: mockHTTPClient}
	_, err := client.UpdateObjectInstanceProperty(context.Background(),
		&interfaces.UpdateObjectInstancePropertyReq{
			KnID:                  "kn-1",
			OtID:                  "ot-1",
			PrimaryKeyValues:      map[string]any{"order_id": "o-1"},
			PropertyValues:        map[string]any{"risk_level": "high"},
			ExpectedCurrentValues: map[string]any{"risk_level": "low"},
		})

	var httpErr *infraErr.HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("error = %T %v, want *HTTPError", err, err)
	}
	if httpErr.HTTPCode != http.StatusConflict || httpErr.Code != "BknBackend.ObjectType.InstanceConflict" {
		t.Fatalf("error = %d %s, want 409 with bkn-backend's code", httpErr.HTTPCode, httpErr.Code)
	}
}
